package dev.nexusflow.json;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * Recursive-descent RFC 8259 JSON parser with line/column error reporting
 * and configurable nesting depth protection.
 */
public final class JsonParser {

    private static final int DEFAULT_MAX_DEPTH = 256;

    private final String input;
    private final int length;
    private final int maxDepth;
    private int pos;
    private int line = 1;
    private int column = 1;

    private JsonParser(String input, int maxDepth) {
        if (input == null) {
            throw new JsonParseException("Input JSON string cannot be null", 1, 1);
        }
        this.input = input;
        this.length = input.length();
        this.maxDepth = maxDepth;
    }

    /**
     * Parses a JSON string into a {@link JsonValue}.
     */
    public static JsonValue parse(String json) {
        return parse(json, DEFAULT_MAX_DEPTH);
    }

    /**
     * Parses a JSON string with a custom maximum nesting depth.
     */
    public static JsonValue parse(String json, int maxDepth) {
        JsonParser parser = new JsonParser(json, maxDepth);
        parser.skipWhitespace();
        JsonValue value = parser.readValue(0);
        parser.skipWhitespace();
        if (parser.pos < parser.length) {
            throw parser.error("Unexpected trailing character '" + parser.peek() + "'");
        }
        return value;
    }

    private JsonValue readValue(int depth) {
        if (depth > maxDepth) {
            throw error("Maximum JSON nesting depth (" + maxDepth + ") exceeded");
        }
        skipWhitespace();
        if (pos >= length) {
            throw error("Unexpected end of JSON input");
        }
        char ch = peek();
        return switch (ch) {
            case '{' -> readObject(depth + 1);
            case '[' -> readArray(depth + 1);
            case '"' -> JsonValue.of(readString());
            case 't' -> readTrue();
            case 'f' -> readFalse();
            case 'n' -> readNull();
            default -> {
                if (ch == '-' || (ch >= '0' && ch <= '9')) {
                    yield readNumber();
                }
                throw error("Unexpected character '" + ch + "'");
            }
        };
    }

    private JsonValue readObject(int depth) {
        expect('{');
        skipWhitespace();
        if (pos < length && peek() == '}') {
            advance();
            return JsonValue.emptyObject();
        }
        Map<String, JsonValue> fields = new LinkedHashMap<>();
        while (true) {
            skipWhitespace();
            if (pos >= length || peek() != '"') {
                throw error("Expected string key in JSON object");
            }
            String key = readString();
            skipWhitespace();
            expect(':');
            skipWhitespace();
            JsonValue val = readValue(depth);
            fields.put(key, val);
            skipWhitespace();
            if (pos >= length) {
                throw error("Unterminated JSON object");
            }
            char next = peek();
            if (next == '}') {
                advance();
                break;
            }
            if (next != ',') {
                throw error("Expected ',' or '}' in JSON object, found '" + next + "'");
            }
            advance();
        }
        return JsonValue.object(fields);
    }

    private JsonValue readArray(int depth) {
        expect('[');
        skipWhitespace();
        if (pos < length && peek() == ']') {
            advance();
            return JsonValue.emptyArray();
        }
        List<JsonValue> elements = new ArrayList<>();
        while (true) {
            skipWhitespace();
            elements.add(readValue(depth));
            skipWhitespace();
            if (pos >= length) {
                throw error("Unterminated JSON array");
            }
            char next = peek();
            if (next == ']') {
                advance();
                break;
            }
            if (next != ',') {
                throw error("Expected ',' or ']' in JSON array, found '" + next + "'");
            }
            advance();
        }
        return JsonValue.array(elements);
    }

    private String readString() {
        expect('"');
        StringBuilder sb = new StringBuilder();
        while (pos < length) {
            char ch = advance();
            if (ch == '"') {
                return sb.toString();
            }
            if (ch < 0x20) {
                throw error("Unescaped control character in JSON string (0x" + Integer.toHexString(ch) + ")");
            }
            if (ch == '\\') {
                if (pos >= length) {
                    throw error("Unterminated escape sequence in JSON string");
                }
                char esc = advance();
                switch (esc) {
                    case '"' -> sb.append('"');
                    case '\\' -> sb.append('\\');
                    case '/' -> sb.append('/');
                    case 'b' -> sb.append('\b');
                    case 'f' -> sb.append('\f');
                    case 'n' -> sb.append('\n');
                    case 'r' -> sb.append('\r');
                    case 't' -> sb.append('\t');
                    case 'u' -> sb.append(readUnicodeEscape());
                    default -> throw error("Invalid escape sequence '\\" + esc + "'");
                }
            } else {
                sb.append(ch);
            }
        }
        throw error("Unterminated JSON string");
    }

    private char readUnicodeEscape() {
        if (pos + 4 > length) {
            throw error("Incomplete unicode escape sequence");
        }
        int code = 0;
        for (int i = 0; i < 4; i++) {
            char hex = advance();
            int digit = Character.digit(hex, 16);
            if (digit < 0) {
                throw error("Invalid hex digit '" + hex + "' in unicode escape");
            }
            code = (code << 4) | digit;
        }
        return (char) code;
    }

    private JsonValue readNumber() {
        int start = pos;
        boolean isFloating = false;

        if (peek() == '-') {
            advance();
        }
        if (pos >= length) {
            throw error("Invalid number at end of input");
        }
        if (peek() == '0') {
            advance();
            if (pos < length && isDigit(peek())) {
                throw error("Leading zeros are not allowed in JSON numbers");
            }
        } else if (isDigit(peek())) {
            while (pos < length && isDigit(peek())) {
                advance();
            }
        } else {
            throw error("Invalid number starting at '" + peek() + "'");
        }

        if (pos < length && peek() == '.') {
            isFloating = true;
            advance();
            if (pos >= length || !isDigit(peek())) {
                throw error("Expected digit after decimal point");
            }
            while (pos < length && isDigit(peek())) {
                advance();
            }
        }

        if (pos < length && (peek() == 'e' || peek() == 'E')) {
            isFloating = true;
            advance();
            if (pos < length && (peek() == '+' || peek() == '-')) {
                advance();
            }
            if (pos >= length || !isDigit(peek())) {
                throw error("Expected digit in exponent");
            }
            while (pos < length && isDigit(peek())) {
                advance();
            }
        }

        String raw = input.substring(start, pos);
        try {
            if (!isFloating) {
                return JsonValue.of(Long.parseLong(raw));
            }
        } catch (NumberFormatException ignored) {
            // Fall through to double parsing for large integers
        }
        try {
            double d = Double.parseDouble(raw);
            if (Double.isInfinite(d) || Double.isNaN(d)) {
                throw error("Number out of double range: " + raw);
            }
            return JsonValue.of(d);
        } catch (NumberFormatException e) {
            throw error("Invalid JSON number '" + raw + "'");
        }
    }

    private JsonValue readTrue() {
        expectLiteral("true");
        return JsonValue.of(true);
    }

    private JsonValue readFalse() {
        expectLiteral("false");
        return JsonValue.of(false);
    }

    private JsonValue readNull() {
        expectLiteral("null");
        return JsonValue.nullValue();
    }

    private void expectLiteral(String literal) {
        for (int i = 0; i < literal.length(); i++) {
            if (pos >= length || advance() != literal.charAt(i)) {
                throw error("Expected '" + literal + "'");
            }
        }
    }

    private void expect(char expected) {
        if (pos >= length) {
            throw error("Expected '" + expected + "' but reached end of input");
        }
        char actual = advance();
        if (actual != expected) {
            throw error("Expected '" + expected + "' but found '" + actual + "'");
        }
    }

    private void skipWhitespace() {
        while (pos < length) {
            char ch = input.charAt(pos);
            if (ch == ' ' || ch == '\t' || ch == '\r' || ch == '\n') {
                advance();
            } else {
                break;
            }
        }
    }

    private char peek() {
        return input.charAt(pos);
    }

    private char advance() {
        char ch = input.charAt(pos++);
        if (ch == '\n') {
            line++;
            column = 1;
        } else {
            column++;
        }
        return ch;
    }

    private static boolean isDigit(char ch) {
        return ch >= '0' && ch <= '9';
    }

    private JsonParseException error(String message) {
        return new JsonParseException(message + " (at line " + line + ", column " + column + ")", line, column);
    }

    /**
     * Exception thrown when JSON input is malformed.
     */
    public static final class JsonParseException extends RuntimeException {
        private final int line;
        private final int column;

        public JsonParseException(String message, int line, int column) {
            super(message);
            this.line = line;
            this.column = column;
        }

        public int getLine() {
            return line;
        }

        public int getColumn() {
            return column;
        }
    }
}
