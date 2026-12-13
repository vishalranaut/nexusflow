package dev.nexusflow;

import dev.nexusflow.json.JsonParser;
import dev.nexusflow.json.JsonValue;
import dev.nexusflow.json.JsonWriter;

import static dev.nexusflow.TestRunner.assertEquals;
import static dev.nexusflow.TestRunner.assertFalse;
import static dev.nexusflow.TestRunner.assertThrows;
import static dev.nexusflow.TestRunner.assertTrue;

/**
 * Unit tests for {@link JsonValue}, {@link JsonParser}, and {@link JsonWriter}.
 */
public final class JsonTest {

    private JsonTest() {
    }

    public static void register(TestRunner runner) {
        runner.add("JsonTest", "parsePrimitives", JsonTest::parsePrimitives);
        runner.add("JsonTest", "parseNestedObjectAndArray", JsonTest::parseNestedObjectAndArray);
        runner.add("JsonTest", "unicodeAndEscapes", JsonTest::unicodeAndEscapes);
        runner.add("JsonTest", "roundTripPrettyJson", JsonTest::roundTripPrettyJson);
        runner.add("JsonTest", "rejectMalformedJson", JsonTest::rejectMalformedJson);
    }

    private static void parsePrimitives() {
        assertTrue(JsonParser.parse("null").isNull());
        assertTrue(JsonParser.parse("true").asBoolean());
        assertFalse(JsonParser.parse("false").asBoolean());
        assertEquals(42L, JsonParser.parse("42").asLong());
        assertEquals(-12.5, JsonParser.parse("-12.5").asDouble(), 1e-9);
        assertEquals(1500.0, JsonParser.parse("1.5e3").asDouble(), 1e-9);
        assertEquals("nexus", JsonParser.parse("\"nexus\"").asString());
    }

    private static void parseNestedObjectAndArray() {
        String raw = """
                {
                  "id": "wf-1",
                  "active": true,
                  "retries": 3,
                  "tags": ["etl", "rust"],
                  "meta": {"region": "us-east"}
                }
                """;
        JsonValue val = JsonParser.parse(raw);
        assertTrue(val.isObject());
        assertEquals("wf-1", val.getString("id", ""));
        assertTrue(val.getBoolean("active", false));
        assertEquals(3, val.getInt("retries", 0));
        assertEquals(2, val.get("tags").size());
        assertEquals("rust", val.get("tags").get(1).asString());
        assertEquals("us-east", val.get("meta").getString("region", ""));
    }

    private static void unicodeAndEscapes() {
        String raw = "{\"text\":\"line1\\nline2\\t\\\"quoted\\\" \\u0041\"}";
        JsonValue parsed = JsonParser.parse(raw);
        assertEquals("line1\nline2\t\"quoted\" A", parsed.getString("text", ""));
        String serialized = JsonWriter.toJson(parsed);
        JsonValue reparsed = JsonParser.parse(serialized);
        assertEquals(parsed, reparsed);
    }

    private static void roundTripPrettyJson() {
        JsonValue original = JsonValue.objectBuilder()
                .put("name", "pipeline-a")
                .put("count", 10)
                .put("items", JsonValue.arrayBuilder().add("x").add("y").build())
                .build();
        String pretty = JsonWriter.toPrettyJson(original);
        assertTrue(pretty.contains("\n"));
        assertEquals(original, JsonParser.parse(pretty));
    }

    private static void rejectMalformedJson() {
        assertThrows(JsonParser.JsonParseException.class, () -> JsonParser.parse("{\"a\": }"));
        assertThrows(JsonParser.JsonParseException.class, () -> JsonParser.parse("[1, 2,]"));
        assertThrows(JsonParser.JsonParseException.class, () -> JsonParser.parse("0123"));
        assertThrows(JsonParser.JsonParseException.class, () -> JsonParser.parse("{\"a\":1} trailing"));
    }
}
