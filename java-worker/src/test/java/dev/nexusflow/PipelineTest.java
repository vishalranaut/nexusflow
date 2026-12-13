package dev.nexusflow;

import dev.nexusflow.json.JsonValue;
import dev.nexusflow.model.DataBatch;
import dev.nexusflow.pipeline.AggregationStage;
import dev.nexusflow.pipeline.EnrichmentStage;
import dev.nexusflow.pipeline.PipelineRunner;
import dev.nexusflow.pipeline.PipelineStage;
import dev.nexusflow.pipeline.TransformStage;
import dev.nexusflow.pipeline.ValidationStage;

import java.util.List;
import java.util.Map;
import java.util.Set;

import static dev.nexusflow.TestRunner.assertEquals;
import static dev.nexusflow.TestRunner.assertThrows;

/**
 * Unit tests for {@link PipelineRunner} and all built-in {@link PipelineStage} implementations.
 */
public final class PipelineTest {

    private PipelineTest() {
    }

    public static void register(TestRunner runner) {
        runner.add("PipelineTest", "endToEndPipelineExecution", PipelineTest::endToEndPipelineExecution);
        runner.add("PipelineTest", "validationFailModeThrows", PipelineTest::validationFailModeThrows);
    }

    private static void endToEndPipelineExecution() throws PipelineStage.StageException {
        ValidationStage validate = new ValidationStage(
                "validate-orders",
                Set.of("orderId", "region", "amount"),
                Map.of("amount", JsonValue.Type.NUMBER),
                Map.of("amount", new ValidationStage.NumericRange(0.0, 10_000.0)),
                Map.of(),
                Map.of(),
                ValidationStage.ErrorMode.QUARANTINE);

        TransformStage transform = new TransformStage("normalize", List.of(
                new TransformStage.TransformRule(TransformStage.Operation.UPPERCASE, "region", "region", JsonValue.nullValue()),
                new TransformStage.TransformRule(TransformStage.Operation.MULTIPLY, "amount", "amount", JsonValue.of(1.1))));

        EnrichmentStage enrich = new EnrichmentStage(
                "enrich-region",
                "region",
                "geo_",
                Map.of("US", JsonValue.objectBuilder().put("currency", "USD").build()),
                null,
                JsonValue.objectBuilder().put("currency", "EUR").build());

        AggregationStage aggregate = new AggregationStage(
                "agg-by-currency",
                List.of("geo_currency"),
                List.of(
                        new AggregationStage.MetricSpec("orderCount", "", AggregationStage.FunctionType.COUNT),
                        new AggregationStage.MetricSpec("totalAmount", "amount", AggregationStage.FunctionType.SUM)));

        DataBatch input = DataBatch.builder()
                .workflowId("wf-orders")
                .addRecord(JsonValue.objectBuilder().put("orderId", "o1").put("region", "us").put("amount", 100).build())
                .addRecord(JsonValue.objectBuilder().put("orderId", "o2").put("region", "us").put("amount", 200).build())
                .addRecord(JsonValue.objectBuilder().put("orderId", "o3").put("region", "eu").put("amount", -5).build()) // quarantined
                .build();

        PipelineRunner runner = new PipelineRunner(List.of(validate, transform, enrich, aggregate));
        PipelineRunner.PipelineReport report = runner.run(input);

        assertEquals(1, report.quarantinedRecords().size());
        assertEquals(1, report.outputBatch().size());
        JsonValue row = report.outputBatch().getRecords().get(0);
        assertEquals("USD", row.getString("geo_currency", ""));
        assertEquals(2L, row.getLong("orderCount", 0L));
        assertEquals(330.0, row.getDouble("totalAmount", 0.0), 1e-6);
    }

    private static void validationFailModeThrows() {
        ValidationStage strict = new ValidationStage(
                "strict",
                Set.of("id"),
                Map.of(),
                Map.of(),
                Map.of(),
                Map.of(),
                ValidationStage.ErrorMode.FAIL);
        DataBatch bad = DataBatch.of(List.of(JsonValue.objectBuilder().put("name", "missing-id").build()));
        PipelineRunner runner = new PipelineRunner(List.of(strict));
        assertThrows(PipelineStage.StageException.class, () -> runner.run(bad));
    }
}
