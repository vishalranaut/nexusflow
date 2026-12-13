package dev.nexusflow.pipeline;

import dev.nexusflow.json.JsonValue;
import dev.nexusflow.model.DataBatch;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.ArrayList;
import java.util.HexFormat;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * Applies declarative field transformations to each record in a {@link DataBatch}:
 * renaming, dropping, string normalization, numeric scaling/offsetting, hashing, and constants.
 */
public final class TransformStage implements PipelineStage {

    public enum Operation {
        RENAME,
        DROP,
        UPPERCASE,
        LOWERCASE,
        TRIM,
        SHA256,
        MULTIPLY,
        ADD,
        SET_DEFAULT
    }

    public record TransformRule(
            Operation operation,
            String sourceField,
            String targetField,
            JsonValue argument) {
    }

    private final String stageName;
    private final List<TransformRule> rules;

    public TransformStage(String stageName, List<TransformRule> rules) {
        this.stageName = stageName != null ? stageName : "transform";
        this.rules = rules != null ? List.copyOf(rules) : List.of();
    }

    public static TransformStage fromConfig(String stageName, JsonValue config) {
        if (config == null || !config.isObject()) {
            return new TransformStage(stageName, List.of());
        }
        List<TransformRule> parsed = new ArrayList<>();
        if (config.has("rules") && config.get("rules").isArray()) {
            for (JsonValue ruleJson : config.get("rules").asArray()) {
                if (ruleJson.isObject()) {
                    Operation op = Operation.valueOf(ruleJson.requireString("op").toUpperCase());
                    String source = ruleJson.getString("source", ruleJson.getString("field", ""));
                    String target = ruleJson.getString("target", source);
                    JsonValue arg = ruleJson.has("arg") ? ruleJson.get("arg") : JsonValue.nullValue();
                    parsed.add(new TransformRule(op, source, target, arg));
                }
            }
        }
        return new TransformStage(stageName, parsed);
    }

    @Override
    public String name() {
        return stageName;
    }

    @Override
    public String stageType() {
        return "TRANSFORM";
    }

    @Override
    public DataBatch process(DataBatch input, StageContext context) throws StageException {
        List<JsonValue> transformed = new ArrayList<>(input.size());
        for (JsonValue record : input.getRecords()) {
            if (!record.isObject()) {
                transformed.add(record);
                continue;
            }
            Map<String, JsonValue> fields = new LinkedHashMap<>(record.asObject());
            for (TransformRule rule : rules) {
                applyRule(fields, rule);
            }
            transformed.add(JsonValue.object(fields));
            context.incrementCounter("transform.records", 1.0);
        }
        return input.withRecords(transformed);
    }

    private static void applyRule(Map<String, JsonValue> fields, TransformRule rule) {
        String src = rule.sourceField();
        String tgt = rule.targetField() != null && !rule.targetField().isBlank() ? rule.targetField() : src;
        switch (rule.operation()) {
            case DROP -> fields.remove(src);
            case RENAME -> {
                if (fields.containsKey(src)) {
                    JsonValue val = fields.remove(src);
                    fields.put(tgt, val);
                }
            }
            case UPPERCASE -> {
                JsonValue val = fields.get(src);
                if (val != null && val.isString()) {
                    fields.put(tgt, JsonValue.of(val.asString().toUpperCase()));
                }
            }
            case LOWERCASE -> {
                JsonValue val = fields.get(src);
                if (val != null && val.isString()) {
                    fields.put(tgt, JsonValue.of(val.asString().toLowerCase()));
                }
            }
            case TRIM -> {
                JsonValue val = fields.get(src);
                if (val != null && val.isString()) {
                    fields.put(tgt, JsonValue.of(val.asString().trim()));
                }
            }
            case SHA256 -> {
                JsonValue val = fields.get(src);
                if (val != null && !val.isNull()) {
                    String raw = val.isString() ? val.asString() : val.toJson();
                    fields.put(tgt, JsonValue.of(sha256Hex(raw)));
                }
            }
            case MULTIPLY -> {
                JsonValue val = fields.get(src);
                if (val != null && val.isNumber() && rule.argument().isNumber()) {
                    fields.put(tgt, JsonValue.of(val.asDouble() * rule.argument().asDouble()));
                }
            }
            case ADD -> {
                JsonValue val = fields.get(src);
                if (val != null && val.isNumber() && rule.argument().isNumber()) {
                    fields.put(tgt, JsonValue.of(val.asDouble() + rule.argument().asDouble()));
                }
            }
            case SET_DEFAULT -> {
                JsonValue existing = fields.get(tgt);
                if (existing == null || existing.isNull()) {
                    fields.put(tgt, rule.argument());
                }
            }
        }
    }

    private static String sha256Hex(String value) {
        try {
            MessageDigest md = MessageDigest.getInstance("SHA-256");
            byte[] digest = md.digest(value.getBytes(StandardCharsets.UTF_8));
            return HexFormat.of().formatHex(digest);
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException("SHA-256 unavailable", e);
        }
    }
}
