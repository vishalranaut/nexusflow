package dev.nexusflow.pipeline;

import dev.nexusflow.json.JsonValue;
import dev.nexusflow.model.DataBatch;

import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.regex.Pattern;

/**
 * Validates records in a {@link DataBatch} against required fields, expected JSON types,
 * numeric bounds, regex patterns, and allowed value sets.
 */
public final class ValidationStage implements PipelineStage {

    public enum ErrorMode {
        FAIL,
        DROP,
        QUARANTINE
    }

    public record NumericRange(double min, double max) {
    }

    private final String stageName;
    private final Set<String> requiredFields;
    private final Map<String, JsonValue.Type> fieldTypes;
    private final Map<String, NumericRange> numericRanges;
    private final Map<String, Pattern> regexPatterns;
    private final Map<String, Set<String>> allowedValues;
    private final ErrorMode errorMode;

    public ValidationStage(
            String stageName,
            Set<String> requiredFields,
            Map<String, JsonValue.Type> fieldTypes,
            Map<String, NumericRange> numericRanges,
            Map<String, Pattern> regexPatterns,
            Map<String, Set<String>> allowedValues,
            ErrorMode errorMode) {
        this.stageName = stageName != null ? stageName : "validation";
        this.requiredFields = requiredFields != null ? Set.copyOf(requiredFields) : Set.of();
        this.fieldTypes = fieldTypes != null ? Map.copyOf(fieldTypes) : Map.of();
        this.numericRanges = numericRanges != null ? Map.copyOf(numericRanges) : Map.of();
        this.regexPatterns = regexPatterns != null ? Map.copyOf(regexPatterns) : Map.of();
        this.allowedValues = allowedValues != null ? Map.copyOf(allowedValues) : Map.of();
        this.errorMode = errorMode != null ? errorMode : ErrorMode.QUARANTINE;
    }

    public static ValidationStage fromConfig(String stageName, JsonValue config) {
        if (config == null || config.isNull() || !config.isObject()) {
            return new ValidationStage(stageName, Set.of(), Map.of(), Map.of(), Map.of(), Map.of(), ErrorMode.QUARANTINE);
        }
        Set<String> required = new LinkedHashSet<>(config.getStringList("requiredFields"));

        Map<String, JsonValue.Type> types = new LinkedHashMap<>();
        if (config.has("fieldTypes") && config.get("fieldTypes").isObject()) {
            for (Map.Entry<String, JsonValue> entry : config.get("fieldTypes").asObject().entrySet()) {
                if (entry.getValue().isString()) {
                    types.put(entry.getKey(), JsonValue.Type.valueOf(entry.getValue().asString().toUpperCase()));
                }
            }
        }

        Map<String, NumericRange> ranges = new LinkedHashMap<>();
        if (config.has("numericRanges") && config.get("numericRanges").isObject()) {
            for (Map.Entry<String, JsonValue> entry : config.get("numericRanges").asObject().entrySet()) {
                JsonValue r = entry.getValue();
                if (r.isObject()) {
                    double min = r.getDouble("min", -Double.MAX_VALUE);
                    double max = r.getDouble("max", Double.MAX_VALUE);
                    ranges.put(entry.getKey(), new NumericRange(min, max));
                }
            }
        }

        Map<String, Pattern> patterns = new LinkedHashMap<>();
        if (config.has("regexPatterns") && config.get("regexPatterns").isObject()) {
            for (Map.Entry<String, JsonValue> entry : config.get("regexPatterns").asObject().entrySet()) {
                if (entry.getValue().isString()) {
                    patterns.put(entry.getKey(), Pattern.compile(entry.getValue().asString()));
                }
            }
        }

        Map<String, Set<String>> allowed = new LinkedHashMap<>();
        if (config.has("allowedValues") && config.get("allowedValues").isObject()) {
            for (Map.Entry<String, JsonValue> entry : config.get("allowedValues").asObject().entrySet()) {
                if (entry.getValue().isArray()) {
                    Set<String> vals = new LinkedHashSet<>();
                    for (JsonValue item : entry.getValue().asArray()) {
                        vals.add(item.isString() ? item.asString() : item.toJson());
                    }
                    allowed.put(entry.getKey(), Collections.unmodifiableSet(vals));
                }
            }
        }

        ErrorMode mode = ErrorMode.valueOf(config.getString("onError", "QUARANTINE").toUpperCase());
        return new ValidationStage(stageName, required, types, ranges, patterns, allowed, mode);
    }

    @Override
    public String name() {
        return stageName;
    }

    @Override
    public String stageType() {
        return "VALIDATION";
    }

    @Override
    public DataBatch process(DataBatch input, StageContext context) throws StageException {
        List<JsonValue> validRecords = new ArrayList<>(input.size());
        for (JsonValue record : input.getRecords()) {
            String violation = validateRecord(record);
            if (violation == null) {
                validRecords.add(record);
                context.incrementCounter("validation.passed", 1.0);
            } else {
                context.incrementCounter("validation.failed", 1.0);
                switch (errorMode) {
                    case FAIL -> throw new StageException(stageName, "Record validation failed: " + violation);
                    case DROP -> context.addWarning("Dropped invalid record: " + violation);
                    case QUARANTINE -> context.addQuarantined(record, violation);
                }
            }
        }
        return input.withRecords(validRecords);
    }

    private String validateRecord(JsonValue record) {
        if (record == null || !record.isObject()) {
            return "Record is not a JSON object";
        }
        for (String field : requiredFields) {
            if (!record.has(field) || record.get(field).isNull()) {
                return "Missing required field '" + field + "'";
            }
        }
        for (Map.Entry<String, JsonValue.Type> entry : fieldTypes.entrySet()) {
            String field = entry.getKey();
            if (record.has(field) && !record.get(field).isNull()) {
                JsonValue.Type actual = record.get(field).type();
                if (actual != entry.getValue()) {
                    return "Field '" + field + "' expected type " + entry.getValue() + " but got " + actual;
                }
            }
        }
        for (Map.Entry<String, NumericRange> entry : numericRanges.entrySet()) {
            String field = entry.getKey();
            if (record.has(field) && !record.get(field).isNull()) {
                JsonValue val = record.get(field);
                if (!val.isNumber()) {
                    return "Field '" + field + "' must be numeric for range check";
                }
                double num = val.asDouble();
                NumericRange range = entry.getValue();
                if (num < range.min() || num > range.max()) {
                    return "Field '" + field + "' value " + num + " out of range [" + range.min() + ", " + range.max() + "]";
                }
            }
        }
        for (Map.Entry<String, Pattern> entry : regexPatterns.entrySet()) {
            String field = entry.getKey();
            if (record.has(field) && !record.get(field).isNull()) {
                JsonValue val = record.get(field);
                if (!val.isString()) {
                    return "Field '" + field + "' must be string for regex check";
                }
                if (!entry.getValue().matcher(val.asString()).matches()) {
                    return "Field '" + field + "' did not match pattern " + entry.getValue().pattern();
                }
            }
        }
        for (Map.Entry<String, Set<String>> entry : allowedValues.entrySet()) {
            String field = entry.getKey();
            if (record.has(field) && !record.get(field).isNull()) {
                JsonValue val = record.get(field);
                String str = val.isString() ? val.asString() : val.toJson();
                if (!entry.getValue().contains(str)) {
                    return "Field '" + field + "' value '" + str + "' not in allowed set";
                }
            }
        }
        return null;
    }
}
