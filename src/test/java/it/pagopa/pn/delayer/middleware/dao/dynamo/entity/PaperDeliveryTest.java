package it.pagopa.pn.delayer.middleware.dao.dynamo.entity;

import it.pagopa.pn.delayer.model.WorkflowStepEnum;
import org.junit.jupiter.api.Test;
import software.amazon.awssdk.enhanced.dynamodb.TableSchema;

import java.time.Duration;
import java.time.Instant;
import java.time.LocalDate;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

class PaperDeliveryTest {

    private static final int TTL_DAYS = 1825;
    private static final LocalDate DELIVERY_WEEK = LocalDate.parse("2026-11-30");

    @Test
    void copy_preservesExistingTtl() {
        long existingTtl = Instant.parse("2030-01-01T00:00:00Z").getEpochSecond();
        PaperDelivery source = sourceDelivery(existingTtl);

        PaperDelivery copy = copyOf(source);

        assertEquals(existingTtl, copy.getTtl());
    }

    @Test
    void copyCalculatesTtlWhenSourceTtlIsNull() {
        assertLegacyTtlIsCalculated(null);
    }

    @Test
    void copyCalculatesTtlWhenSourceTtlIsZero() {
        assertLegacyTtlIsCalculated(0L);
    }

    @Test
    void newDeliveryHasNoTtl() {
        assertNull(new PaperDelivery().getTtl());
    }

    @Test
    void dynamoMappingOmitsNullTtl() {
        var attributes = TableSchema.fromBean(PaperDelivery.class)
                .itemToMap(new PaperDelivery(), true);

        assertFalse(attributes.containsKey(PaperDelivery.COL_TTL));
    }

    @Test
    void copyCalculatesTtlWhenSourceTtlIsNegative() {
        assertLegacyTtlIsCalculated(-1L);
    }

    private void assertLegacyTtlIsCalculated(Long sourceTtl) {
        PaperDelivery source = sourceDelivery(sourceTtl);
        long secondsToAdd = Duration.ofDays(TTL_DAYS).getSeconds();
        long beforeCopy = Instant.now().getEpochSecond();

        PaperDelivery copy = copyOf(source);

        long afterCopy = Instant.now().getEpochSecond();
        assertNotNull(copy.getTtl());
        assertTrue(copy.getTtl() >= beforeCopy + secondsToAdd);
        assertTrue(copy.getTtl() <= afterCopy + secondsToAdd);
    }

    private PaperDelivery copyOf(PaperDelivery source) {
        return new PaperDelivery(
                source,
                WorkflowStepEnum.EVALUATE_SENDER_LIMIT,
                DELIVERY_WEEK,
                TTL_DAYS
        );
    }

    private PaperDelivery sourceDelivery(Long ttl) {
        PaperDelivery delivery = new PaperDelivery();
        delivery.setProductType("AR");
        delivery.setAttempt(0);
        delivery.setProvince("RM");
        delivery.setRequestId("request-1");
        delivery.setNotificationSentAt("2026-11-30T10:00:00Z");
        delivery.setPrepareRequestDate("2026-11-30T10:00:00Z");
        delivery.setSenderPaId("pa-1");
        delivery.setTtl(ttl);
        return delivery;
    }
}