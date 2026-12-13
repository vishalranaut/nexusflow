package dev.nexusflow.pipeline;

import dev.nexusflow.json.JsonValue;
import dev.nexusflow.model.DataBatch;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * Groups records by one or more key fields and computes batch aggregations
 * (COUNT, SUM, AVG, MIN, MAX, FIRST, LAST).
 */
public final class AggregationStage implements PipelineStage {

    public enum FunctionType {
        COUNT,
        SUM,
        AVG,
        MIN,
        MAX,
        FIRST,
        LAST
    }

    public record MetricSpec(
            String outputField,
            String sourceField,
            FunctionType function) {
    }

    private final String stageName;
    private final List<String> groupByFields;
    private final List<MetricSpec> metrics;

    public AggregationStage(String stageName, List<String> groupByFields, List<MetricSpec> metrics) {
        this.stageName = stageName != null ? stageName : "aggregation";
        this.groupByFields = groupByFields != null ? List.copyOf(groupByFields) : List.of();
        this.metrics = metrics != null ? List.copyOf(metrics) : List.of();
    }

    public static AggregationStage fromConfig(String stageName, JsonValue config) {
        if (config == null || !config.isObject()) {
            return new AggregationStage(stageName, List.of(), List.of(new MetricSpec("count", "", FunctionType.COUNT)));
        }
        List<String> groupBy = config.getStringList("groupBy");
        List<MetricSpec> specs = new ArrayList<>();
        if (config.has("metrics") && config.get("metrics").isArray()) {
            for (JsonValue m : config.get("metrics").asArray()) {
                if (m.isObject()) {
                    String out = m.requireString("outputField");
                    String src = m.getString("sourceField", "");
                    FunctionType fn = FunctionType.valueOf(m.requireString("function").toUpperCase());
                    specs.add(new MetricSpec(out, src, fn));
                }
            }
        }
        if (specs.isEmpty()) {
            specs.add(new MetricSpec("count", "", FunctionType.COUNT));
        }
        return new AggregationStage(stageName, groupBy, specs);
    }

    @Override
    public String name() {
        return stageName;
    }

    @Override
    public String stageType() {
        return "AGGREGATION";
    }

    @Override
    public DataBatch process(DataBatch input, StageContext context) throws StageException {
        Map<List<JsonValue>, List<JsonValue>> groups = new LinkedHashMap<>();
        for (JsonValue record : input.getRecords()) {
            if (!record.isObject()) {
                continue;
            }
            List<JsonValue> key = new ArrayList<>(groupByFields.size());
            for (String field : groupByFields) {
                key.add(record.get(field));
            }
            groups.computeIfAbsent(key, k -> new ArrayList<>()).add(record);
        }

        List<JsonValue> aggregated = new ArrayList<>(groups.size());
        for (Map.Entry<List<JsonValue>, List<JsonValue>> entry : groups.entrySet()) {
            Map<String, JsonValue> outFields = new LinkedHashMap<>();
            List<JsonValue> keyValues = entry.getKey();
            for (int i = 0; i < groupByFields.size(); i++) {
                outFields.put(groupByFields.get(i), keyValues.get(i));
            }
            List<JsonValue> groupRecords = entry.getValue();
            for (MetricSpec spec : metrics) {
                outFields.put(spec.outputField(), computeMetric(spec, groupRecords));
            }
            aggregated.add(JsonValue.object(outFields));
            context.incrementCounter("aggregation.groups", 1.0);
        }
        return input.withRecords(aggregated);
    }

    private static JsonValue computeMetric(MetricSpec spec, List<JsonValue> records) {
        return switch (spec.function()) {
            case COUNT -> JsonValue.of(records.size());
            case SUM -> {
                double sum = 0.0;
                for (JsonValue r : records) {
                    JsonValue v = r.get(spec.sourceField());
                    if (v.isNumber()) {
                        sum += v.asDouble();
                    }
                }
                yield JsonValue.of(sum);
            }
            case AVG -> {
                double sum = 0.0;
                int count = 0;
                for (JsonValue r : records) {
                    JsonValue v = r.get(spec.sourceField());
                    if (v.isNumber()) {
                        sum += v.asDouble();
                        count++;
                    }
                }
                yield count == 0 ? JsonValue.nullValue() : JsonValue.of(sum / count);
            }
            case MIN -> {
                Double min = null;
                for (JsonValue r : records) {
                    JsonValue v = r.get(spec.sourceField());
                    if (v.isNumber()) {
                        double d = v.asDouble();
                        if (min == null || d < min) {
                            min = d;
                        }
                    }
                }
                yield min == null ? JsonValue.nullValue() : JsonValue.of(min);
            }
            case MAX -> {
                Double max = null;
                for (JsonValue r : records) {
                    JsonValue v = r.get(spec.sourceField());
                    if (v.isNumber()) {
                        double d = v.asDouble();
                        if (max == null || d > max) {
                            max = d;
                        }
                    }
                }
                yield max == null ? JsonValue.nullValue() : JsonValue.of(max);
            }
            case FIRST -> records.isEmpty() ? JsonValue.nullValue() : records.get(0).get(spec.sourceField());
            case LAST -> records.isEmpty()
                    ? JsonValue.nullValue()
                    : records.get(records.size() - 1).get(spec.sourceField());
        };
    }
}
