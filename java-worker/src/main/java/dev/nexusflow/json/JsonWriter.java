package dev.nexusflow.json;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.io.Writer;
import java.util.List;
import java.util.Map;

/**
 * Compact and pretty-printing RFC 8259 JSON serializer for {@link JsonValue}.
 */
public final class JsonWriter {

    private static final String DEFAULT_INDENT = "  ";

    private JsonWriter() {
    }

    /**
     * Serializes a {@link JsonValue} to a compact JSON string.
     */
    public static String toJson(JsonValue value) {
        StringBuilder sb = new StringBuilder();
        try {
            write(value, sb, false, 0, DEFAULT_INDENT);
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
        return sb.toString();
    }

    /**
     * Serializes a {@link JsonValue} to a pretty-printed JSON string.
     */
    public static String toPrettyJson(JsonValue value) {
        StringBuilder sb = new StringBuilder();
        try {
            write(value, sb, true, 0, DEFAULT_INDENT);
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
        return sb.toString();
    }

    /**
     * Writes a {@link JsonValue} to a {@link Writer}.
     */
    public static void write(JsonValue value, Writer writer, boolean pretty) throws IOException {
        write(value, writer, pretty, 0, DEFAULT_INDENT);
    }

    private static void write(JsonValue value, Appendable out, boolean pretty, int depth, String indent)
            throws IOException {
        if (value == null || value.isNull()) {
            out.append("null");
            return;
        }
        switch (value.type()) {
            case NULL -> out.append("null");
            case BOOLEAN -> out.append(value.asBoolean() ? "true" : "false");
            case NUMBER -> writeNumber(value.asNumber(), out);
            case STRING -> writeString(value.asString(), out);
            case ARRAY -> writeArray(value.asArray(), out, pretty, depth, indent);
            case OBJECT -> writeObject(value.asObject(), out, pretty, depth, indent);
        }
    }

    private static void writeNumber(Number number, Appendable out) throws IOException {
        if (number instanceof Double d) {
            if (Double.isNaN(d) || Double.isInfinite(d)) {
                throw new IllegalArgumentException("Cannot serialize non-finite double: " + d);
            }
            if (d == Math.rint(d) && Math.abs(d) < 1e15) {
                out.append(Long.toString(d.longValue()));
                return;
            }
        }
        out.append(number.toString());
    }

    private static void writeString(String s, Appendable out) throws IOException {
        out.append('"');
        for (int i = 0; i < s.length(); i++) {
            char ch = s.charAt(i);
            switch (ch) {
                case '"' -> out.append("\\\"");
                case '\\' -> out.append("\\\\");
                case '\b' -> out.append("\\b");
                case '\f' -> out.append("\\f");
                case '\n' -> out.append("\\n");
                case '\r' -> out.append("\\r");
                case '\t' -> out.append("\\t");
                default -> {
                    if (ch < 0x20) {
                        out.append(String.format("\\u%04x", (int) ch));
                    } else {
                        out.append(ch);
                    }
                }
            }
        }
        out.append('"');
    }

    private static void writeArray(List<JsonValue> elements, Appendable out, boolean pretty, int depth, String indent)
            throws IOException {
        if (elements.isEmpty()) {
            out.append("[]");
            return;
        }
        out.append('[');
        for (int i = 0; i < elements.size(); i++) {
            if (i > 0) {
                out.append(',');
            }
            if (pretty) {
                out.append('\n');
                appendIndent(out, depth + 1, indent);
            }
            write(elements.get(i), out, pretty, depth + 1, indent);
        }
        if (pretty) {
            out.append('\n');
            appendIndent(out, depth, indent);
        }
        out.append(']');
    }

    private static void writeObject(Map<String, JsonValue> fields, Appendable out, boolean pretty, int depth, String indent)
            throws IOException {
        if (fields.isEmpty()) {
            out.append("{}");
            return;
        }
        out.append('{');
        int idx = 0;
        for (Map.Entry<String, JsonValue> entry : fields.entrySet()) {
            if (idx > 0) {
                out.append(',');
            }
            if (pretty) {
                out.append('\n');
                appendIndent(out, depth + 1, indent);
            }
            writeString(entry.getKey(), out);
            out.append(pretty ? ": " : ":");
            write(entry.getValue(), out, pretty, depth + 1, indent);
            idx++;
        }
        if (pretty) {
            out.append('\n');
            appendIndent(out, depth, indent);
        }
        out.append('}');
    }

    private static void appendIndent(Appendable out, int depth, String indent) throws IOException {
        for (int i = 0; i < depth; i++) {
            out.append(indent);
        }
    }
}
