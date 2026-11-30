package it.pagopa.pn.delayer.utils;

import it.pagopa.pn.delayer.config.PnDelayerConfigs;
import it.pagopa.pn.delayer.middleware.dao.dynamo.entity.PaperDelivery;
import it.pagopa.pn.delayer.model.PaperChannelDeliveryDriver;
import it.pagopa.pn.delayer.model.SenderLimitData;
import it.pagopa.pn.delayer.model.SenderLimitJobProcessObjects;
import it.pagopa.pn.delayer.model.WorkflowStepEnum;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.junit.jupiter.MockitoExtension;
import reactor.util.function.Tuples;

import java.time.Instant;
import java.time.LocalDate;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static it.pagopa.pn.delayer.model.WorkflowStepEnum.EVALUATE_SENDER_LIMIT;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

@ExtendWith(MockitoExtension.class)
class PnDelayerUtilsTest {


    private PnDelayerUtils pnDelayerUtils;

    @BeforeEach
    void setUp() {
        PnDelayerConfigs pnDelayerConfigs = new PnDelayerConfigs();
        pnDelayerConfigs.setDeliveryDateDayOfWeek(1);
        pnDelayerConfigs.setPaperDeliveryTtlDays(1825);
        pnDelayerUtils = new PnDelayerUtils(pnDelayerConfigs, new PrintCapacityUtils(pnDelayerConfigs));
    }

    @Test
    void testCalculateDeliveryWeek() {
        Instant startExecutionBatch = Instant.parse("2023-10-02T00:00:00Z"); // Monday
        LocalDate expectedDeliveryWeek = LocalDate.parse("2023-10-02");
        LocalDate actualDeliveryWeek = pnDelayerUtils.calculateDeliveryWeek(startExecutionBatch);
        assertEquals(expectedDeliveryWeek, actualDeliveryWeek);
    }

    @Test
    void testGroupByCap() {
        List<PaperDelivery> paperDeliveries = new ArrayList<>();

        paperDeliveries.add(createPaperDelivery("AR","00178", "RM", "paId1", 1, 2));
        paperDeliveries.add(createPaperDelivery("AR","00178", "RM", "paId1", 1, 2));
        paperDeliveries.add(createPaperDelivery("890","00178", "RM", "paId1", 1, 2));
        paperDeliveries.add(createPaperDelivery("890","00179", "RM", "paId1", 1, 2));

        Map<String, List<PaperDelivery>> grouped = pnDelayerUtils.groupByCap(paperDeliveries);
        assertEquals(2, grouped.size());
        assertEquals(3, grouped.get("00178").size());
        assertEquals(1, grouped.get("00179").size());
    }


    @Test
    void groupByPaIdProductTypeProvince() {
        List<PaperDelivery> paperDeliveries = new ArrayList<>();

        paperDeliveries.add(createPaperDelivery("AR","00178", "RM", "paId1", 0, 2));
        paperDeliveries.add(createPaperDelivery("AR","00178", "RM", "paId1", 0, 2));
        paperDeliveries.add(createPaperDelivery("890","00178", "NA", "paId1", 0, 2));
        paperDeliveries.add(createPaperDelivery("890","00179", "RM", "paId1", 0, 2));
        paperDeliveries.add(createPaperDelivery("890","00179", "RM", "paId2", 0, 2));


        Map<String, List<PaperDelivery>> grouped = pnDelayerUtils.classifyAndGroupForSenderLimit(paperDeliveries, new SenderLimitJobProcessObjects());
        assertEquals(4, grouped.size());
        assertEquals(2, grouped.get("paId1~AR~RM").size());
        assertEquals(1, grouped.get("paId1~890~RM").size());
        assertEquals(1, grouped.get("paId2~890~RM").size());
        assertEquals(1, grouped.get("paId1~890~NA").size());
    }


    @Test
    void groupByGeoKeyAndProduct() {
        List<PaperChannelDeliveryDriver> paperDeliveries = new ArrayList<>();

        paperDeliveries.add(createPaperChannelDeliveryDriver("00178","AR", "driver1"));
        paperDeliveries.add(createPaperChannelDeliveryDriver("00178", "890", "driver2"));
        paperDeliveries.add(createPaperChannelDeliveryDriver("00179","890", "driver2"));


        Map<String, String> grouped = pnDelayerUtils.groupByGeoKeyAndProduct(paperDeliveries);
        assertEquals(3, grouped.size());
        assertEquals("driver1", grouped.get("00178~AR"));
        assertEquals("driver2", grouped.get("00178~890"));
        assertEquals("driver2", grouped.get("00179~890"));
    }

    @Test
    void groupByCapAndProductType() {
        List<PaperDelivery> paperDeliveries = new ArrayList<>();

        paperDeliveries.add(createPaperDelivery("AR","00178", "RM", "paId1", 1, 2));
        paperDeliveries.add(createPaperDelivery("AR","00178", "RM", "paId1", 1, 2));
        paperDeliveries.add(createPaperDelivery("890","00178", "NA", "paId1", 1, 2));
        paperDeliveries.add(createPaperDelivery("890","00179", "RM", "paId1", 1, 2));
        paperDeliveries.add(createPaperDelivery("890","00179", "RM", "paId2", 1, 2));

        Map<String, List<PaperDelivery>> grouped = pnDelayerUtils.groupByCapAndProductType(paperDeliveries);
        assertEquals(3, grouped.size());
        assertEquals(2, grouped.get("00178~AR").size());
        assertEquals(1, grouped.get("00178~890").size());
        assertEquals(2, grouped.get("00179~890").size());
    }

    @Test
    void classifyAndGroupForSenderLimit_splitsAndGroupsDeliveriesInSinglePass() {
        PaperDelivery missingPaId = createPaperDelivery("AR", "00178", "RM", null, 0, 1);
        PaperDelivery informal = createPaperDelivery("RS", "00179", "RM", "paId1", 0, 1);
        informal.setCommunicationType("INFORMAL");
        PaperDelivery rs = createPaperDelivery("RS", "00180", "RM", "paId2", 0, 1);
        PaperDelivery secondAttempt = createPaperDelivery("AR", "00181", "RM", "paId3", 1, 2);
        PaperDelivery groupedAr1 = createPaperDelivery("AR", "00182", "RM", "paId4", 0, 3);
        PaperDelivery groupedAr2 = createPaperDelivery("AR", "00183", "RM", "paId4", 0, 3);
        PaperDelivery grouped890 = createPaperDelivery("890", "00184", "NA", "paId5", 0, 3);
        List<PaperDelivery> items = List.of(missingPaId, informal, rs, secondAttempt, groupedAr1, groupedAr2, grouped890);
        SenderLimitJobProcessObjects senderLimitJobProcessObjects = new SenderLimitJobProcessObjects();

        Map<String, List<PaperDelivery>> grouped = pnDelayerUtils.classifyAndGroupForSenderLimit(items, senderLimitJobProcessObjects);

        assertEquals(List.of(missingPaId, informal), senderLimitJobProcessObjects.getSendToResidualCapacityStep());
        assertEquals(List.of(rs, secondAttempt), senderLimitJobProcessObjects.getSendToDriverCapacityStep());
        assertEquals(2, grouped.size());
        assertEquals(List.of(groupedAr1, groupedAr2), grouped.get("paId4~AR~RM"));
        assertEquals(List.of(grouped890), grouped.get("paId5~890~NA"));
    }

    @Test
    void mapItemForResidualCapacityStep() {
        List<PaperDelivery> paperDeliveries = new ArrayList<>();
        paperDeliveries.add(createPaperDelivery("AR","00178", "RM", "paId1", 1, 2));
        paperDeliveries.add(createPaperDelivery("AR","00179", "RM", "paId2", 1, 2));
        paperDeliveries.get(0).setTtl(1893456000L);
        paperDeliveries.get(1).setTtl(1924992000L);
        SenderLimitJobProcessObjects senderLimitJobProcessObjects = new SenderLimitJobProcessObjects();
        senderLimitJobProcessObjects.setSendToResidualCapacityStep(paperDeliveries);

        LocalDate deliveryWeek = LocalDate.parse("2023-10-02");
        long beforeMapping = Instant.now().getEpochSecond();
        List<PaperDelivery> result = pnDelayerUtils.mapItemForResidualCapacityStep(senderLimitJobProcessObjects, deliveryWeek);
        long afterMapping = Instant.now().getEpochSecond();

        assertEquals(2, result.size());
        assertTrue(result.stream().allMatch(delivery -> delivery.getPk().equalsIgnoreCase("2023-10-02~" + WorkflowStepEnum.EVALUATE_RESIDUAL_CAPACITY.name())
        && delivery.getSk().equalsIgnoreCase(String.join("~", delivery.getUnifiedDeliveryDriver(), delivery.getProvince(), String.valueOf(delivery.getPriority()),  "2023-10-01T12:00:00Z", delivery.getRequestId()))));
        assertEquals(2, result.size());
        assertTrue(result.stream().allMatch(delivery ->
                delivery.getPk().equalsIgnoreCase(
                        "2023-10-02~" + WorkflowStepEnum.EVALUATE_RESIDUAL_CAPACITY.name()
                )
                        && delivery.getSk().equalsIgnoreCase(String.join(
                        "~",
                        delivery.getUnifiedDeliveryDriver(),
                        delivery.getProvince(),
                        String.valueOf(delivery.getPriority()),
                        "2023-10-01T12:00:00Z",
                        delivery.getRequestId()
                ))
        ));

        long ttlSeconds = java.time.Duration.ofDays(1825).getSeconds();

        for (PaperDelivery delivery : result) {
            Assertions.assertNotNull(delivery.getTtl());
            assertTrue(delivery.getTtl() >= beforeMapping + ttlSeconds);
            assertTrue(delivery.getTtl() <= afterMapping + ttlSeconds);
        }
    }

    @Test
    void mapItemForEvaluateDriverCapacityStep() {
        List<PaperDelivery> paperDeliveries = new ArrayList<>();
        paperDeliveries.add(createPaperDelivery("AR","00178", "RM", "paId1", 1,2));
        paperDeliveries.add(createPaperDelivery("AR","00179", "RM", "paId2", 1, 2));
        paperDeliveries.get(0).setTtl(1893456000L);
        paperDeliveries.get(1).setTtl(1924992000L);

        LocalDate deliveryWeek = LocalDate.parse("2023-10-02");
        SenderLimitJobProcessObjects senderLimitJobProcessObjects = new SenderLimitJobProcessObjects();
        senderLimitJobProcessObjects.setSendToDriverCapacityStep(paperDeliveries);
        long beforeMapping = Instant.now().getEpochSecond();
        List<PaperDelivery> result = pnDelayerUtils.mapItemForEvaluateDriverCapacityStep(senderLimitJobProcessObjects, deliveryWeek);
        long afterMapping = Instant.now().getEpochSecond();
        assertEquals(2, result.size());
        assertTrue(result.stream().allMatch(delivery -> delivery.getPk().equalsIgnoreCase("2023-10-02~" + WorkflowStepEnum.EVALUATE_DRIVER_CAPACITY.name())
                && delivery.getSk().equalsIgnoreCase(String.join("~", delivery.getUnifiedDeliveryDriver(), delivery.getProvince(), String.valueOf(delivery.getPriority()),  "2023-10-01T12:00:00Z", delivery.getRequestId()))));

        assertEquals(2, result.size());
        assertTrue(result.stream().allMatch(delivery ->
                delivery.getPk().equalsIgnoreCase(
                        "2023-10-02~" + WorkflowStepEnum.EVALUATE_DRIVER_CAPACITY.name()
                )
                        && delivery.getSk().equalsIgnoreCase(String.join(
                        "~",
                        delivery.getUnifiedDeliveryDriver(),
                        delivery.getProvince(),
                        String.valueOf(delivery.getPriority()),
                        "2023-10-01T12:00:00Z",
                        delivery.getRequestId()
                ))
        ));

        long ttlSeconds = java.time.Duration.ofDays(1825).getSeconds();

        for (PaperDelivery delivery : result) {
            Assertions.assertNotNull(delivery.getTtl());
            assertTrue(delivery.getTtl() >= beforeMapping + ttlSeconds);
            assertTrue(delivery.getTtl() <= afterMapping + ttlSeconds);
        }
    }

    @Test
    void mapItemForEvaluateDriverCapacityStep_senderLimitGreaterThanModule_shouldSetSkipTrue() {
        // limite garantito = 7
        // modulo commessa = 10
        // Le spedizioni arrivate al driver hanno già superato il limite garantito.
        // Il modulo commessa è disponibile -> skipSenderLimit = true.

        LocalDate deliveryWeek = LocalDate.parse("2023-10-02");

        SenderLimitJobProcessObjects processObjects = new SenderLimitJobProcessObjects();
        processObjects.setSenderLimitMap(new HashMap<>(Map.of(
                "2023-09-25~paId1~AR~RM",
                new SenderLimitData(10, 7, 7, LocalDate.parse("2023-09-25"))
        )));

        List<PaperDelivery> deliveries = new ArrayList<>();

        for (int i = 0; i < 7; i++) {
            deliveries.add(createPaperDelivery(
                    "AR",
                    "00178",
                    "RM",
                    "paId1",
                    0,
                    1
            ));
        }

        processObjects.setSendToDriverCapacityStep(deliveries);

        List<PaperDelivery> result =
                pnDelayerUtils.mapItemForEvaluateDriverCapacityStep(
                        processObjects,
                        deliveryWeek
                );

        assertEquals(7, result.size());
        assertTrue(result.stream().allMatch(PaperDelivery::isSkipSenderLimit));
    }

    @Test
    void mapItemForResidualCapacityStep_shouldCalculateAvailableLimitUsingUsedLimit() {
        LocalDate deliveryWeek = LocalDate.parse("2023-10-02");

        String key = "2023-09-25~paId1~AR~RM";

        SenderLimitJobProcessObjects processObjects = new SenderLimitJobProcessObjects();
        processObjects.setSenderLimitMap(new HashMap<>(Map.of(
                key,
                new SenderLimitData(
                        10,
                        7,
                        7,
                        LocalDate.parse("2023-09-25")
                )
        )));

        PaperDelivery delivery =
                createPaperDelivery("AR", "00178", "RM", "paId1", 0, 1);

        processObjects.setSendToResidualCapacityStep(List.of(delivery));

        List<PaperDelivery> result =
                pnDelayerUtils.mapItemForResidualCapacityStep(
                        processObjects,
                        deliveryWeek
                );

        assertEquals(1, result.size());
        assertTrue(result.getFirst().isSkipSenderLimit());

        assertEquals(
                8,
                processObjects.getSenderLimitMap()
                        .get(key)
                        .incrementUsedLimit()
        );
    }

    @Test
    void mapItemForResidualCapacityStep_whenAvailableLimitIsZero_shouldSetSkipFalse() {
        LocalDate deliveryWeek = LocalDate.parse("2023-10-02");

        String key = "2023-09-25~paId1~AR~RM";

        SenderLimitJobProcessObjects processObjects = new SenderLimitJobProcessObjects();
        processObjects.setSenderLimitMap(new HashMap<>(Map.of(
                key,
                new SenderLimitData(
                        10,
                        10,
                        10,
                        LocalDate.parse("2023-09-25")
                )
        )));

        PaperDelivery delivery =
                createPaperDelivery("AR", "00178", "RM", "paId1", 0, 1);

        processObjects.setSendToResidualCapacityStep(List.of(delivery));

        List<PaperDelivery> result =
                pnDelayerUtils.mapItemForResidualCapacityStep(
                        processObjects,
                        deliveryWeek
                );

        Assertions.assertFalse(result.getFirst().isSkipSenderLimit());

        assertEquals(
                10,
                processObjects.getSenderLimitMap()
                        .get(key)
                        .incrementUsedLimit()
        );
    }

    @Test
    void mapItemForEvaluatePrintCapacityStep() {
        List<PaperDelivery> paperDeliveries = new ArrayList<>();
        paperDeliveries.add(createPaperDelivery("AR","00178", "RM", "paId1", 1, 2));
        paperDeliveries.add(createPaperDelivery("AR","00179", "RM", "paId2", 1, 2));
        paperDeliveries.get(0).setTtl(1893456000L);
        paperDeliveries.get(1).setTtl(1924992000L);

        LocalDate deliveryWeek = LocalDate.parse("2023-10-02");
        long beforeMapping = Instant.now().getEpochSecond();
        List<PaperDelivery> result = pnDelayerUtils.mapItemForEvaluatePrintCapacityStep(paperDeliveries, deliveryWeek);
        long afterMapping = Instant.now().getEpochSecond();

        assertEquals(2, result.size());
        assertTrue(result.stream().allMatch(delivery -> delivery.getPk().equalsIgnoreCase("2023-10-02~" + WorkflowStepEnum.EVALUATE_PRINT_CAPACITY.name())
                && delivery.getSk().equalsIgnoreCase(String.join("~", String.valueOf(delivery.getPriority()), "2023-10-01T12:00:00Z", delivery.getRequestId()))));

        assertEquals(2, result.size());
        assertTrue(result.stream().allMatch(delivery ->
                delivery.getPk().equalsIgnoreCase(
                        "2023-10-02~" + WorkflowStepEnum.EVALUATE_PRINT_CAPACITY.name()
                )
                        && delivery.getSk().equalsIgnoreCase(String.join(
                        "~",
                        String.valueOf(delivery.getPriority()),
                        "2023-10-01T12:00:00Z",
                        delivery.getRequestId()
                ))
        ));

        long ttlSeconds = java.time.Duration.ofDays(1825).getSeconds();

        for (PaperDelivery delivery : result) {
            Assertions.assertNotNull(delivery.getTtl());
            assertTrue(delivery.getTtl() >= beforeMapping + ttlSeconds);
            assertTrue(delivery.getTtl() <= afterMapping + ttlSeconds);
        }
    }

    @Test
    void mapItemForEvaluateSenderLimitOnNextWeek() {
        List<PaperDelivery> paperDeliveries = new ArrayList<>();
        paperDeliveries.add(createPaperDelivery("AR","00178", "RM", "paId1", 0, 3));
        paperDeliveries.add(createPaperDelivery("AR","00179", "RM", "paId2", 0, 3));
        paperDeliveries.get(0).setTtl(1893456000L);
        paperDeliveries.get(1).setTtl(1924992000L);

        LocalDate deliveryWeek = LocalDate.parse("2023-10-02");
        long beforeMapping = Instant.now().getEpochSecond();
        List<PaperDelivery> result = pnDelayerUtils.mapItemForEvaluateSenderLimitOnNextWeek(paperDeliveries, deliveryWeek);
        long afterMapping = Instant.now().getEpochSecond();

        assertEquals(2, result.size());
        assertTrue(result.stream().allMatch(delivery -> delivery.getPk().equalsIgnoreCase("2023-10-09~" + EVALUATE_SENDER_LIMIT.name())
                && delivery.getSk().equalsIgnoreCase(String.join("~", delivery.getProvince(), "2023-10-01T12:00:00Z", delivery.getRequestId()))));
        assertEquals(2, result.size());
        assertTrue(result.stream().allMatch(delivery ->
                delivery.getPk().equalsIgnoreCase(
                        "2023-10-09~" + EVALUATE_SENDER_LIMIT.name()
                )
                        && delivery.getSk().equalsIgnoreCase(String.join(
                        "~",
                        delivery.getProvince(),
                        "2023-10-01T12:00:00Z",
                        delivery.getRequestId()
                ))
        ));

        long ttlSeconds = java.time.Duration.ofDays(1825).getSeconds();

        for (PaperDelivery delivery : result) {
            Assertions.assertNotNull(delivery.getTtl());
            assertTrue(delivery.getTtl() >= beforeMapping + ttlSeconds);
            assertTrue(delivery.getTtl() <= afterMapping + ttlSeconds);
        }
    }

    @Test
    void filterOnResidualDriverCapacity(){
        List<PaperDelivery> paperDeliveries = new ArrayList<>();
        paperDeliveries.add(createPaperDelivery("AR","00178", "RM", "paId1", 0, 3));
        paperDeliveries.add(createPaperDelivery("AR","00179", "RM", "paId2", 0, 3));

        LocalDate deliveryWeek = LocalDate.parse("2023-10-02");
        Integer result = pnDelayerUtils.filterOnResidualDriverCapacity(paperDeliveries, Tuples.of(10,5), new ArrayList<>(), new ArrayList<>(), deliveryWeek);

        assertEquals(2, result);
    }


    @Test
    void evaluateSenderLimitAndFilterDeliveries(){
        Map<String, SenderLimitData> senderLimitMap = getStringSenderLimitDataMap();


        List<PaperDelivery> deliveries1 = new ArrayList<>();
        deliveries1.add(createPaperDelivery("AR", "00178", "RM", "paId1", 0, 3));
        deliveries1.add(createPaperDelivery("AR", "00178", "RM", "paId1", 0, 3));
        deliveries1.add(createPaperDelivery("AR", "00178", "RM", "paId1", 0, 3));

        List<PaperDelivery> deliveries2 = new ArrayList<>();
        deliveries2.add(createPaperDelivery("890", "00179", "RM", "paId2", 0, 3));
        deliveries2.add(createPaperDelivery("890", "00179", "RM", "paId2", 0, 3));

        Map<String, List<PaperDelivery>> deliveriesGroupedByProductTypePaId = Map.of(
                "paId1~AR~RM", deliveries1,
                "paId2~890~RM", deliveries2
        );

        SenderLimitJobProcessObjects senderLimitJobProcessObjects = new SenderLimitJobProcessObjects();

        pnDelayerUtils.evaluateSenderLimitAndFilterDeliveries(senderLimitMap, deliveriesGroupedByProductTypePaId, senderLimitJobProcessObjects, LocalDate.parse("2023-10-02"));

        assertEquals(2, senderLimitJobProcessObjects.getSendToDriverCapacityStep().stream()
                .filter(d -> d.getSenderPaId().equals("paId1")).count());
        assertEquals(1, senderLimitJobProcessObjects.getSendToResidualCapacityStep().stream()
                .filter(d -> d.getSenderPaId().equals("paId1")).count());

        assertEquals(2, senderLimitJobProcessObjects.getSendToDriverCapacityStep().stream()
                .filter(d -> d.getSenderPaId().equals("paId2")).count());
        assertEquals(0, senderLimitJobProcessObjects.getSendToResidualCapacityStep().stream()
                .filter(d -> d.getSenderPaId().equals("paId2")).count());
    }

    private static Map<String, SenderLimitData> getStringSenderLimitDataMap() {
        SenderLimitData senderLimitData1 = new SenderLimitData(3,3,1,  LocalDate.parse("2023-09-25"));
        SenderLimitData senderLimitData2 = new SenderLimitData(2,2,0,  LocalDate.parse("2023-09-25"));

        return new HashMap<>(Map.of("2023-09-25~paId1~AR~RM", senderLimitData1,
                "2023-09-25~paId2~890~RM", senderLimitData2));
    }

    @Test
    void excludeRsAndSecondAttempt() {
        PaperDelivery paperDelivery1 = createPaperDelivery("RS", "00178", "RM", "paId1", 0, 1);
        PaperDelivery paperDelivery2 = createPaperDelivery("AR", "00179", "RM", "paId2", 1, 2);
        PaperDelivery paperDelivery3 = createPaperDelivery("RS", "00180", "RM", "paId3", 0, 1);
        PaperDelivery paperDelivery4 = createPaperDelivery("890", "00181", "RM", "paId4", 1, 2);
        List<PaperDelivery> items = List.of(paperDelivery1, paperDelivery2, paperDelivery3, paperDelivery4);
        SenderLimitJobProcessObjects senderLimitJobProcessObjects = new SenderLimitJobProcessObjects();

        pnDelayerUtils.classifyAndGroupForSenderLimit(items, senderLimitJobProcessObjects);

        assertEquals(4, senderLimitJobProcessObjects.getSendToDriverCapacityStep().size());
    }

    @Test
    void handle_delivery_priority() {
        PaperDelivery paperDelivery1 = createPaperDelivery("RS", "00178", "RM", "paId1", 0, 1);
        PaperDelivery paperDelivery2 = createPaperDelivery("AR", "00179", "RM", "paId2", 1, 2);
        PaperDelivery paperDelivery3 = createPaperDelivery("AR", "00180", "RM", "paId3", 0, 3);
        PaperDelivery paperDelivery4 = createPaperDelivery("RS", "00181", "RM", "paId4", 1, 4);
        paperDelivery4.setCommunicationType("INFORMAL");

        List<PaperDelivery> items = List.of(paperDelivery1, paperDelivery2, paperDelivery3, paperDelivery4);
        SenderLimitJobProcessObjects senderLimitJobProcessObjects = new SenderLimitJobProcessObjects();

        pnDelayerUtils.classifyAndGroupForSenderLimit(items, senderLimitJobProcessObjects);

        assertEquals(1, senderLimitJobProcessObjects.getSendToResidualCapacityStep().size());
        assertEquals(2, senderLimitJobProcessObjects.getSendToDriverCapacityStep().size());
    }

    @Test
    void groupingForExclude_returnsCorrectCountPerGroup() {
        List<PaperDelivery> paperDeliveries = new ArrayList<>();
        paperDeliveries.add(createPaperDelivery("AR", "00178", "RM", "paId1", 1, 1));
        paperDeliveries.add(createPaperDelivery("AR", "00179", "RM", "paId2", 1, 1));
        paperDeliveries.add(createPaperDelivery("890", "00180", "RM", "paId3", 1, 1));
        paperDeliveries.add(createPaperDelivery("RS", "00181", "NA", "paId4", 0, 1));

        Map<String, Long> grouped = pnDelayerUtils.groupingForExclude(paperDeliveries);

        assertEquals(3, grouped.size());
        assertEquals(2, grouped.get("RM~AR"));
        assertEquals(1, grouped.get("RM~890"));
        assertEquals(1, grouped.get("NA~RS"));
    }

    @Test
    void groupingForExclude_emptyList_returnsEmptyMap() {
        Map<String, Long> grouped = pnDelayerUtils.groupingForExclude(new ArrayList<>());

        assertTrue(grouped.isEmpty());
    }

    @Test
    void excludeEmptyPaId_returnsOnlyDeliveriesWithSenderPaId_andMovesMissingOnesToResidualCapacityStep() {
        List<PaperDelivery> paperDeliveries = new ArrayList<>();
        paperDeliveries.add(createPaperDelivery("AR", "00178", "RM", "paId1", 0, 1));
        paperDeliveries.add(createPaperDelivery("AR", "00179", "RM", "", 0, 1));
        paperDeliveries.add(createPaperDelivery("RS", "00180", "RM", "   ", 0, 1));
        paperDeliveries.add(createPaperDelivery("AR", "00181", "RM", null, 0, 1));
        paperDeliveries.add(createPaperDelivery("890", "00182", "RM", "paId2", 0, 1));

        SenderLimitJobProcessObjects senderLimitJobProcessObjects = new SenderLimitJobProcessObjects();

        pnDelayerUtils.classifyAndGroupForSenderLimit(paperDeliveries, senderLimitJobProcessObjects);

        assertEquals(1, senderLimitJobProcessObjects.getSendToResidualCapacityStep().stream().filter(d -> d.getSenderPaId() == null).count());
        assertEquals(1, senderLimitJobProcessObjects.getSendToResidualCapacityStep().stream().filter(d -> "".equals(d.getSenderPaId())).count());
        assertEquals(1, senderLimitJobProcessObjects.getSendToResidualCapacityStep().stream().filter(d -> "   ".equals(d.getSenderPaId())).count());
    }

    @Test
    void excludeEmptyPaId_whenAllSenderPaIdArePresent_returnsAllAndClearsResidualCapacityStep() {
        List<PaperDelivery> paperDeliveries = List.of(
                createPaperDelivery("AR", "00178", "RM", "paId1", 0, 1),
                createPaperDelivery("890", "00179", "RM", "paId2", 0, 1)
        );

        SenderLimitJobProcessObjects senderLimitJobProcessObjects = new SenderLimitJobProcessObjects();

        pnDelayerUtils.classifyAndGroupForSenderLimit(paperDeliveries, senderLimitJobProcessObjects);

        assertTrue(senderLimitJobProcessObjects.getSendToResidualCapacityStep().isEmpty());
    }

    @Test
    void excludeEmptyPaId_whenAllSenderPaIdAreMissing_returnsEmptyAndMovesAllToResidualCapacityStep() {
        List<PaperDelivery> paperDeliveries = new ArrayList<>();
        paperDeliveries.add(createPaperDelivery("AR", "00178", "RM", null, 0, 1));
        paperDeliveries.add(createPaperDelivery("890", "00179", "RM", "", 0, 1));
        paperDeliveries.add(createPaperDelivery("RS", "00180", "RM", "   ", 0, 1));

        SenderLimitJobProcessObjects senderLimitJobProcessObjects = new SenderLimitJobProcessObjects();

        pnDelayerUtils.classifyAndGroupForSenderLimit(paperDeliveries, senderLimitJobProcessObjects);

        assertEquals(3, senderLimitJobProcessObjects.getSendToResidualCapacityStep().size());
    }

    private PaperChannelDeliveryDriver createPaperChannelDeliveryDriver(String geoKey, String product, String driver) {
        PaperChannelDeliveryDriver response = new PaperChannelDeliveryDriver();
        response.setGeoKey(geoKey);
        response.setProduct(product);
        response.setUnifiedDeliveryDriver(driver);
        return response;
    }

    private PaperDelivery createPaperDelivery(String productType, String cap, String province, String senderPaId, Integer attempt, Integer priority) {
        PaperDelivery delivery = new PaperDelivery();
        delivery.setCap(cap);
        delivery.setProvince(province);
        delivery.setProductType(productType);
        delivery.setUnifiedDeliveryDriver("driver1");
        delivery.setRequestId("requestId");
        delivery.setNotificationSentAt("2023-10-01T12:00:00Z");
        delivery.setSenderPaId(senderPaId);
        delivery.setDeliveryDate("2023-10-02");
        delivery.setPriority(priority);
        delivery.setAttempt(attempt);
        delivery.setDeliveryDate("2023-10-02");
        delivery.setPk("2023-10-02~EVALUATE_RESIDUAL_CAPACITY");
        delivery.setPrepareRequestDate("2023-10-01T12:00:00Z");
        delivery.setTtl(Instant.now().getEpochSecond());
        return delivery;
    }
}
