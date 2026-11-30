const { expect } = require('chai');
const sinon = require('sinon');
const proxyquire = require('proxyquire').noPreserveCache();

describe('utils', () => {
    const now = Date.parse('2026-11-30T10:00:00.123Z');
    const nowSeconds = Math.floor(now / 1000);

    let originalTtlDays;
    let clock;
    let utils;

    function createPayload(overrides = {}) {
        return {
            requestId: 'request-1',
            notificationSentAt: '2026-11-28T08:00:00Z',
            prepareRequestDate: '2026-11-29T09:00:00Z',
            priority: 3,
            productType: 'AR',
            senderPaId: 'sender-1',
            province: 'RM',
            cap: '00100',
            attempt: 0,
            iun: 'iun-1',
            unifiedDeliveryDriver: 'driver-1',
            tenderId: 'tender-1',
            recipientId: 'recipient-1',
            deliveryDate: '2026-11-30',
            communicationType: 'LEGAL',
            senderPriority: 60,
            virtualNotificationSentAt: '2026-11-27T07:00:00Z',
            oldSk: 'old-sort-key',
            delayed: true,
            skipSenderLimit: true,
            ttl: nowSeconds + 30 * 86400,
            ...overrides
        };
    }

    function loadUtils() {
        return proxyquire('../app/lib/utils', {});
    }

    beforeEach(() => {
        originalTtlDays = process.env.DELAYER_PAPER_DELIVERY_TTLDAYS;
        delete process.env.DELAYER_PAPER_DELIVERY_TTLDAYS;

        clock = sinon.useFakeTimers({ now, toFake: ['Date'] });
        utils = loadUtils();
    });

    afterEach(() => {
        clock.restore();

        if (originalTtlDays === undefined) {
            delete process.env.DELAYER_PAPER_DELIVERY_TTLDAYS;
        } else {
            process.env.DELAYER_PAPER_DELIVERY_TTLDAYS = originalTtlDays;
        }
    });

    describe('buildPaperDeliveryRecord', () => {
        it('maps all supported fields and builds phase-two keys', () => {
            const payload = createPayload();

            const result = utils.buildPaperDeliveryRecord(
                payload,
                payload.deliveryDate
            );

            expect(result).to.deep.equal({
                pk: '2026-11-30~SENT_TO_PREPARE_PHASE_2',
                sk: '2026-11-28T08:00:00Z~request-1',
                requestId: payload.requestId,
                createdAt: '2026-11-30T10:00:00.123Z',
                notificationSentAt: payload.notificationSentAt,
                prepareRequestDate: payload.prepareRequestDate,
                priority: payload.priority,
                productType: payload.productType,
                senderPaId: payload.senderPaId,
                province: payload.province,
                cap: payload.cap,
                attempt: payload.attempt,
                iun: payload.iun,
                unifiedDeliveryDriver: payload.unifiedDeliveryDriver,
                tenderId: payload.tenderId,
                recipientId: payload.recipientId,
                workflowStep: 'SENT_TO_PREPARE_PHASE_2',
                deliveryDate: payload.deliveryDate,
                communicationType: payload.communicationType,
                senderPriority: payload.senderPriority,
                virtualNotificationSentAt: payload.virtualNotificationSentAt,
                oldSk: payload.oldSk,
                delayed: payload.delayed,
                skipSenderLimit: payload.skipSenderLimit,
                ttl: payload.ttl
            });
        });

        it('creates a new record without modifying the source', () => {
            const payload = createPayload();
            const original = { ...payload };

            const result = utils.buildPaperDeliveryRecord(
                payload,
                payload.deliveryDate
            );

            expect(result).not.to.equal(payload);
            expect(payload).to.deep.equal(original);
        });

        it('replaces source keys, workflow step and creation timestamp', () => {
            const payload = createPayload({
                pk: 'source-pk',
                sk: 'source-sk',
                workflowStep: 'EVALUATE_PRINT_CAPACITY',
                createdAt: '2025-01-01T00:00:00Z'
            });

            const result = utils.buildPaperDeliveryRecord(
                payload,
                payload.deliveryDate
            );

            expect(result.pk).to.equal('2026-11-30~SENT_TO_PREPARE_PHASE_2');
            expect(result.sk).to.equal('2026-11-28T08:00:00Z~request-1');
            expect(result.workflowStep).to.equal('SENT_TO_PREPARE_PHASE_2');
            expect(result.createdAt).to.equal('2026-11-30T10:00:00.123Z');
        });

        it('uses prepareRequestDate for RS shipments', () => {
            const payload = createPayload({ productType: 'RS', attempt: 0 });

            const result = utils.buildPaperDeliveryRecord(
                payload,
                payload.deliveryDate
            );

            expect(result.sk).to.equal(
                `${payload.prepareRequestDate}~${payload.requestId}`
            );
        });

        for (const attempt of [1, '1']) {
            it(`uses prepareRequestDate for attempt ${JSON.stringify(attempt)}`, () => {
                const payload = createPayload({ attempt });

                const result = utils.buildPaperDeliveryRecord(
                    payload,
                    payload.deliveryDate
                );

                expect(result.sk).to.equal(
                    `${payload.prepareRequestDate}~${payload.requestId}`
                );
            });
        }

        for (const attempt of [0, '0', 2, null, undefined]) {
            it(`uses notificationSentAt for non-RS attempt ${JSON.stringify(attempt)}`, () => {
                const payload = createPayload({ attempt });

                const result = utils.buildPaperDeliveryRecord(
                    payload,
                    payload.deliveryDate
                );

                expect(result.sk).to.equal(
                    `${payload.notificationSentAt}~${payload.requestId}`
                );
            });
        }

        for (const flag of [true, false]) {
            it(`preserves delayed and skipSenderLimit when ${flag}`, () => {
                const payload = createPayload({
                    delayed: flag,
                    skipSenderLimit: flag
                });

                const result = utils.buildPaperDeliveryRecord(
                    payload,
                    payload.deliveryDate
                );

                expect(result.delayed).to.equal(flag);
                expect(result.skipSenderLimit).to.equal(flag);
            });
        }

        describe('ttl', () => {
            it('preserves the existing expiration', () => {
                const payload = createPayload();

                const result = utils.buildPaperDeliveryRecord(
                    payload,
                    payload.deliveryDate
                );

                expect(result.ttl).to.equal(payload.ttl);
            });

            it('does not renew an already expired positive ttl', () => {
                const payload = createPayload({ ttl: nowSeconds - 86400 });

                const result = utils.buildPaperDeliveryRecord(
                    payload,
                    payload.deliveryDate
                );

                expect(result.ttl).to.equal(payload.ttl);
            });

            it('assigns the default duration when ttl is absent', () => {
                const payload = createPayload();
                delete payload.ttl;

                const result = utils.buildPaperDeliveryRecord(
                    payload,
                    payload.deliveryDate
                );

                expect(result.ttl).to.equal(nowSeconds + 1825 * 86400);
            });

            for (const ttl of [undefined, null, 0, -1]) {
                it(`assigns the default duration when ttl is ${ttl}`, () => {
                    const payload = createPayload({ ttl });

                    const result = utils.buildPaperDeliveryRecord(
                        payload,
                        payload.deliveryDate
                    );

                    expect(result.ttl).to.equal(nowSeconds + 1825 * 86400);
                    expect(Number.isInteger(result.ttl)).to.equal(true);
                });
            }

            it('uses the configured duration for legacy records', () => {
                process.env.DELAYER_PAPER_DELIVERY_TTLDAYS = '60';
                const configuredUtils = loadUtils();
                const payload = createPayload({ ttl: undefined });

                const result = configuredUtils.buildPaperDeliveryRecord(
                    payload,
                    payload.deliveryDate
                );

                expect(result.ttl).to.equal(nowSeconds + 60 * 86400);
            });

            it('preserves existing ttl regardless of configured duration', () => {
                process.env.DELAYER_PAPER_DELIVERY_TTLDAYS = '60';
                const configuredUtils = loadUtils();
                const payload = createPayload();

                const result = configuredUtils.buildPaperDeliveryRecord(
                    payload,
                    payload.deliveryDate
                );

                expect(result.ttl).to.equal(payload.ttl);
            });
        });
    });

    describe('chunkArray', () => {
        it('splits items into chunks and retains remaining items', () => {
            expect(utils.chunkArray([1, 2, 3, 4, 5], 2))
                .to.deep.equal([[1, 2], [3, 4], [5]]);
        });

        it('splits an exact multiple without an empty trailing chunk', () => {
            expect(utils.chunkArray([1, 2, 3, 4], 2))
                .to.deep.equal([[1, 2], [3, 4]]);
        });

        it('returns an empty array for an empty input', () => {
            expect(utils.chunkArray([], 2)).to.deep.equal([]);
        });

        it('creates one chunk when size equals the array length', () => {
            expect(utils.chunkArray([1, 2, 3], 3))
                .to.deep.equal([[1, 2, 3]]);
        });

        it('creates one chunk when size exceeds the array length', () => {
            expect(utils.chunkArray([1, 2], 10))
                .to.deep.equal([[1, 2]]);
        });

        it('creates individual chunks when size is one', () => {
            expect(utils.chunkArray([1, 2, 3], 1))
                .to.deep.equal([[1], [2], [3]]);
        });

        it('does not modify the source array', () => {
            const input = [1, 2, 3];

            const result = utils.chunkArray(input, 2);

            expect(input).to.deep.equal([1, 2, 3]);

            result[0].push(99);

            expect(input).to.deep.equal([1, 2, 3]);
        });

        it('preserves object references', () => {
            const first = { id: 1 };
            const second = { id: 2 };

            const result = utils.chunkArray([first, second], 1);

            expect(result[0][0]).to.equal(first);
            expect(result[1][0]).to.equal(second);
        });
    });
});