package dev.nexusflow.pipeline;

import dev.nexusflow.json.JsonValue;
import dev.nexusflow.model.DataBatch;

import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.Function;

/**
 * Enriches records by looking up a join key in an in-memory reference table or dynamic
 * lookup function with local caching and optional default fallback fields.
 */
public final class EnrichmentStage implements PipelineStage {

    private final String stageName;
    private final String lookupKeyField;
    private final String targetPrefix;
    private final Map<String, JsonValue> staticTable;
    private final Function<String, JsonValue> dynamicLookup;
    private final Map<String, JsonValue> cache = new ConcurrentHashMap<>();
    private final JsonValue defaultEnrichment;

    public EnrichmentStage(
            String stageName,
            String lookupKeyField,
            String targetPrefix,
            Map<String, JsonValue> staticTable,
            Function<String, JsonValue> dynamicLookup,
            JsonValue defaultEnrichment) {
        this.stageName = stageName != null ? stageName : "enrichment";
        this.lookupKeyField = lookupKeyField != null ? lookupKeyField : "id";
        this.targetPrefix = targetPrefix != null ? targetPrefix : "";
        this.staticTable = staticTable != null ? Map.copyOf(staticTable) : Collections.emptyMap();
        this.dynamicLookup = dynamicLookup;
        this.defaultEnrichment = defaultEnrichment != null && defaultEnrichment.isObject()
                ? defaultEnrichment
                : JsonValue.emptyObject();
    }

    public static EnrichmentStage fromConfig(String stageName, JsonValue config) {
        if (config == null || !config.isObject()) {
            return new EnrichmentStage(stageName, "id", "", Map.of(), null, JsonValue.emptyObject());
        }
        String keyField = config.getString("lookupKeyField", "id");
        String prefix = config.getString("targetPrefix", "");
        Map<String, JsonValue> table = new LinkedHashMap<>();
        if (config.has("lookupTable") && config.get("lookupTable").isObject()) {
            table.putAll(config.get("lookupTable").asObject());
        }
        JsonValue defaults = config.has("defaultEnrichment") ? config.get("defaultEnrichment") : JsonValue.emptyObject();
        return new EnrichmentStage(stageName, keyField, prefix, table, null, defaults);
    }

    @Override
    public String name() {
        return stageName;
    }

    @Override
    public String stageType() {
        return "ENRICHMENT";
    }

    @Override
    public DataBatch process(DataBatch input, StageContext context) throws StageException {
        List<JsonValue> enriched = new ArrayList<>(input.size());
        for (JsonValue record : input.getRecords()) {
            if (!record.isObject()) {
                enriched.add(record);
                continue;
            }
            Map<String, JsonValue> fields = new LinkedHashMap<>(record.asObject());
            JsonValue keyVal = fields.get(lookupKeyField);
            JsonValue match = null;
            if (keyVal != null && !keyVal.isNull()) {
                String key = keyVal.isString() ? keyVal.asString() : keyVal.toJson();
                match = resolve(key, context);
            }
            JsonValue toMerge = (match != null && match.isObject()) ? match : defaultEnrichment;
            if (match != null) {
                context.incrementCounter("enrichment.hits", 1.0);
            } else {
                context.incrementCounter("enrichment.misses", 1.0);
            }
            for (Map.Entry<String, JsonValue> entry : toMerge.asObject().entrySet()) {
                fields.put(targetPrefix + entry.getKey(), entry.getValue());
            }
            enriched.add(JsonValue.object(fields));
        }
        return input.withRecords(enriched);
    }

    private JsonValue resolve(String key, StageContext context) {
        JsonValue fromStatic = staticTable.get(key);
        if (fromStatic != null) {
            return fromStatic;
        }
        JsonValue cached = cache.get(key);
        if (cached != null) {
            context.incrementCounter("enrichment.cacheHits", 1.0);
            return cached;
        }
        if (dynamicLookup != null) {
            JsonValue fetched = dynamicLookup.apply(key);
            if (fetched != null && !fetched.isNull()) {
                cache.put(key, fetched);
                return fetched;
            }
        }
        return null;
    }
}
