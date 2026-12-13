package dev.nexusflow.json;

import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;

/**
 * Immutable representation of an RFC 8259 JSON value.
 * Supports OBJECT, ARRAY, STRING, NUMBER, BOOLEAN, and NULL types with
 * convenient typed accessors and builders.
 */
public final class JsonValue {

    /**
     * JSON value types defined by RFC 8259.
     */
    public enum Type {
        OBJECT,
        ARRAY,
        STRING,
        NUMBER,
        BOOLEAN,
        NULL
    }

    private static final JsonValue NULL_INSTANCE = new JsonValue(Type.NULL, null, null, null, null, null);
    private static final JsonValue TRUE_INSTANCE = new JsonValue(Type.BOOLEAN, null, null, null, null, Boolean.TRUE);
    private static final JsonValue FALSE_INSTANCE = new JsonValue(Type.BOOLEAN, null, null, null, null, Boolean.FALSE);

    private final Type type;
    private final Map<String, JsonValue> objectValue;
    private final List<JsonValue> arrayValue;
    private final String stringValue;
    private final Number numberValue;
    private final Boolean booleanValue;

    private JsonValue(
            Type type,
            Map<String, JsonValue> objectValue,
            List<JsonValue> arrayValue,
            String stringValue,
            Number numberValue,
            Boolean booleanValue) {
        this.type = type;
        this.objectValue = objectValue;
        this.arrayValue = arrayValue;
        this.stringValue = stringValue;
        this.numberValue = numberValue;
        this.booleanValue = booleanValue;
    }

    public static JsonValue nullValue() {
        return NULL_INSTANCE;
    }

    public static JsonValue of(boolean value) {
        return value ? TRUE_INSTANCE : FALSE_INSTANCE;
    }

    public static JsonValue of(Boolean value) {
        return value == null ? NULL_INSTANCE : of(value.booleanValue());
    }

    public static JsonValue of(String value) {
        if (value == null) {
            return NULL_INSTANCE;
        }
        return new JsonValue(Type.STRING, null, null, value, null, null);
    }

    public static JsonValue of(long value) {
        return new JsonValue(Type.NUMBER, null, null, null, Long.valueOf(value), null);
    }

    public static JsonValue of(int value) {
        return new JsonValue(Type.NUMBER, null, null, null, Long.valueOf(value), null);
    }

    public static JsonValue of(double value) {
        if (Double.isNaN(value) || Double.isInfinite(value)) {
            throw new IllegalArgumentException("JSON numbers cannot be NaN or Infinite: " + value);
        }
        return new JsonValue(Type.NUMBER, null, null, null, Double.valueOf(value), null);
    }

    public static JsonValue of(Number value) {
        if (value == null) {
            return NULL_INSTANCE;
        }
        if (value instanceof Double d && (Double.isNaN(d) || Double.isInfinite(d))) {
            throw new IllegalArgumentException("JSON numbers cannot be NaN or Infinite: " + value);
        }
        if (value instanceof Float f && (Float.isNaN(f) || Float.isInfinite(f))) {
            throw new IllegalArgumentException("JSON numbers cannot be NaN or Infinite: " + value);
        }
        return new JsonValue(Type.NUMBER, null, null, null, value, null);
    }

    public static JsonValue object(Map<String, JsonValue> fields) {
        if (fields == null) {
            return NULL_INSTANCE;
        }
        Map<String, JsonValue> copy = new LinkedHashMap<>(fields.size());
        for (Map.Entry<String, JsonValue> entry : fields.entrySet()) {
            Objects.requireNonNull(entry.getKey(), "JSON object key cannot be null");
            copy.put(entry.getKey(), entry.getValue() == null ? NULL_INSTANCE : entry.getValue());
        }
        return new JsonValue(Type.OBJECT, Collections.unmodifiableMap(copy), null, null, null, null);
    }

    public static JsonValue emptyObject() {
        return new JsonValue(Type.OBJECT, Collections.emptyMap(), null, null, null, null);
    }

    public static JsonValue array(List<JsonValue> elements) {
        if (elements == null) {
            return NULL_INSTANCE;
        }
        List<JsonValue> copy = new ArrayList<>(elements.size());
        for (JsonValue elem : elements) {
            copy.add(elem == null ? NULL_INSTANCE : elem);
        }
        return new JsonValue(Type.ARRAY, null, Collections.unmodifiableList(copy), null, null, null);
    }

    public static JsonValue emptyArray() {
        return new JsonValue(Type.ARRAY, null, Collections.emptyList(), null, null, null);
    }

    public static ObjectBuilder objectBuilder() {
        return new ObjectBuilder();
    }

    public static ArrayBuilder arrayBuilder() {
        return new ArrayBuilder();
    }

    public Type type() {
        return type;
    }

    public boolean isNull() {
        return type == Type.NULL;
    }

    public boolean isObject() {
        return type == Type.OBJECT;
    }

    public boolean isArray() {
        return type == Type.ARRAY;
    }

    public boolean isString() {
        return type == Type.STRING;
    }

    public boolean isNumber() {
        return type == Type.NUMBER;
    }

    public boolean isBoolean() {
        return type == Type.BOOLEAN;
    }

    public Map<String, JsonValue> asObject() {
        if (type != Type.OBJECT) {
            throw new IllegalStateException("Expected OBJECT but was " + type);
        }
        return objectValue;
    }

    public List<JsonValue> asArray() {
        if (type != Type.ARRAY) {
            throw new IllegalStateException("Expected ARRAY but was " + type);
        }
        return arrayValue;
    }

    public String asString() {
        if (type != Type.STRING) {
            throw new IllegalStateException("Expected STRING but was " + type);
        }
        return stringValue;
    }

    public Number asNumber() {
        if (type != Type.NUMBER) {
            throw new IllegalStateException("Expected NUMBER but was " + type);
        }
        return numberValue;
    }

    public int asInt() {
        return asNumber().intValue();
    }

    public long asLong() {
        return asNumber().longValue();
    }

    public double asDouble() {
        return asNumber().doubleValue();
    }

    public boolean asBoolean() {
        if (type != Type.BOOLEAN) {
            throw new IllegalStateException("Expected BOOLEAN but was " + type);
        }
        return booleanValue.booleanValue();
    }

    public boolean has(String key) {
        return type == Type.OBJECT && objectValue.containsKey(key);
    }

    public JsonValue get(String key) {
        if (type != Type.OBJECT) {
            throw new IllegalStateException("Cannot get field '" + key + "' from " + type);
        }
        return objectValue.getOrDefault(key, NULL_INSTANCE);
    }

    public Optional<JsonValue> getOptional(String key) {
        if (type != Type.OBJECT) {
            return Optional.empty();
        }
        JsonValue val = objectValue.get(key);
        if (val == null || val.isNull()) {
            return Optional.empty();
        }
        return Optional.of(val);
    }

    public JsonValue get(int index) {
        if (type != Type.ARRAY) {
            throw new IllegalStateException("Cannot get index " + index + " from " + type);
        }
        return arrayValue.get(index);
    }

    public int size() {
        return switch (type) {
            case OBJECT -> objectValue.size();
            case ARRAY -> arrayValue.size();
            default -> throw new IllegalStateException("size() not supported for " + type);
        };
    }

    public String getString(String key, String defaultValue) {
        JsonValue val = get(key);
        return val.isString() ? val.asString() : defaultValue;
    }

    public String requireString(String key) {
        JsonValue val = get(key);
        if (!val.isString()) {
            throw new IllegalArgumentException("Missing or non-string field: " + key);
        }
        return val.asString();
    }

    public int getInt(String key, int defaultValue) {
        JsonValue val = get(key);
        return val.isNumber() ? val.asInt() : defaultValue;
    }

    public long getLong(String key, long defaultValue) {
        JsonValue val = get(key);
        return val.isNumber() ? val.asLong() : defaultValue;
    }

    public double getDouble(String key, double defaultValue) {
        JsonValue val = get(key);
        return val.isNumber() ? val.asDouble() : defaultValue;
    }

    public boolean getBoolean(String key, boolean defaultValue) {
        JsonValue val = get(key);
        return val.isBoolean() ? val.asBoolean() : defaultValue;
    }

    public List<String> getStringList(String key) {
        JsonValue val = get(key);
        if (!val.isArray()) {
            return Collections.emptyList();
        }
        List<String> result = new ArrayList<>(val.size());
        for (JsonValue item : val.asArray()) {
            if (item.isString()) {
                result.add(item.asString());
            }
        }
        return Collections.unmodifiableList(result);
    }

    /**
     * Converts this JsonValue into plain Java objects (Map, List, String, Number, Boolean, null).
     */
    public Object toJavaObject() {
        return switch (type) {
            case NULL -> null;
            case BOOLEAN -> booleanValue;
            case STRING -> stringValue;
            case NUMBER -> numberValue;
            case ARRAY -> {
                List<Object> list = new ArrayList<>(arrayValue.size());
                for (JsonValue item : arrayValue) {
                    list.add(item.toJavaObject());
                }
                yield Collections.unmodifiableList(list);
            }
            case OBJECT -> {
                Map<String, Object> map = new LinkedHashMap<>(objectValue.size());
                for (Map.Entry<String, JsonValue> entry : objectValue.entrySet()) {
                    map.put(entry.getKey(), entry.getValue().toJavaObject());
                }
                yield Collections.unmodifiableMap(map);
            }
        };
    }

    /**
     * Converts an arbitrary Java object (Map, List, String, Number, Boolean, null, JsonValue)
     * into a JsonValue.
     */
    @SuppressWarnings("unchecked")
    public static JsonValue fromJavaObject(Object obj) {
        if (obj == null) {
            return NULL_INSTANCE;
        }
        if (obj instanceof JsonValue jv) {
            return jv;
        }
        if (obj instanceof String s) {
            return of(s);
        }
        if (obj instanceof Boolean b) {
            return of(b);
        }
        if (obj instanceof Number n) {
            return of(n);
        }
        if (obj instanceof Map<?, ?> map) {
            ObjectBuilder builder = objectBuilder();
            for (Map.Entry<?, ?> entry : map.entrySet()) {
                builder.put(String.valueOf(entry.getKey()), fromJavaObject(entry.getValue()));
            }
            return builder.build();
        }
        if (obj instanceof Iterable<?> iterable) {
            ArrayBuilder builder = arrayBuilder();
            for (Object item : iterable) {
                builder.add(fromJavaObject(item));
            }
            return builder.build();
        }
        return of(String.valueOf(obj));
    }

    public String toJson() {
        return JsonWriter.toJson(this);
    }

    public String toPrettyJson() {
        return JsonWriter.toPrettyJson(this);
    }

    @Override
    public String toString() {
        return toJson();
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) {
            return true;
        }
        if (!(o instanceof JsonValue other)) {
            return false;
        }
        if (this.type != other.type) {
            return false;
        }
        return switch (type) {
            case NULL -> true;
            case BOOLEAN -> Objects.equals(booleanValue, other.booleanValue);
            case STRING -> Objects.equals(stringValue, other.stringValue);
            case NUMBER -> numbersEqual(numberValue, other.numberValue);
            case ARRAY -> Objects.equals(arrayValue, other.arrayValue);
            case OBJECT -> Objects.equals(objectValue, other.objectValue);
        };
    }

    private static boolean numbersEqual(Number a, Number b) {
        if (Objects.equals(a, b)) {
            return true;
        }
        if ((a instanceof Long || a instanceof Integer) && (b instanceof Long || b instanceof Integer)) {
            return a.longValue() == b.longValue();
        }
        return Double.compare(a.doubleValue(), b.doubleValue()) == 0;
    }

    @Override
    public int hashCode() {
        return switch (type) {
            case NULL -> 0;
            case BOOLEAN -> Boolean.hashCode(booleanValue);
            case STRING -> stringValue.hashCode();
            case NUMBER -> Double.hashCode(numberValue.doubleValue());
            case ARRAY -> arrayValue.hashCode();
            case OBJECT -> objectValue.hashCode();
        };
    }

    /**
     * Fluent builder for JSON objects.
     */
    public static final class ObjectBuilder {
        private final Map<String, JsonValue> fields = new LinkedHashMap<>();

        public ObjectBuilder put(String key, JsonValue value) {
            Objects.requireNonNull(key, "key must not be null");
            fields.put(key, value == null ? NULL_INSTANCE : value);
            return this;
        }

        public ObjectBuilder put(String key, String value) {
            return put(key, JsonValue.of(value));
        }

        public ObjectBuilder put(String key, int value) {
            return put(key, JsonValue.of(value));
        }

        public ObjectBuilder put(String key, long value) {
            return put(key, JsonValue.of(value));
        }

        public ObjectBuilder put(String key, double value) {
            return put(key, JsonValue.of(value));
        }

        public ObjectBuilder put(String key, boolean value) {
            return put(key, JsonValue.of(value));
        }

        public ObjectBuilder putNull(String key) {
            return put(key, NULL_INSTANCE);
        }

        public JsonValue build() {
            return JsonValue.object(fields);
        }
    }

    /**
     * Fluent builder for JSON arrays.
     */
    public static final class ArrayBuilder {
        private final List<JsonValue> elements = new ArrayList<>();

        public ArrayBuilder add(JsonValue value) {
            elements.add(value == null ? NULL_INSTANCE : value);
            return this;
        }

        public ArrayBuilder add(String value) {
            return add(JsonValue.of(value));
        }

        public ArrayBuilder add(int value) {
            return add(JsonValue.of(value));
        }

        public ArrayBuilder add(long value) {
            return add(JsonValue.of(value));
        }

        public ArrayBuilder add(double value) {
            return add(JsonValue.of(value));
        }

        public ArrayBuilder add(boolean value) {
            return add(JsonValue.of(value));
        }

        public JsonValue build() {
            return JsonValue.array(elements);
        }
    }
}
