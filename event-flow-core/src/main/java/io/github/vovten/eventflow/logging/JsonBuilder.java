package io.github.vovten.eventflow.logging;

import java.util.ArrayDeque;
import java.util.Deque;
import java.util.Objects;

/**
 * Lightweight JSON string builder that handles comma separation, quoting, and escaping.
 * <p>
 * Uses {@link StringBuilder} internally — no reflection, no Jackson.
 * Tracks comma state across nested objects and arrays automatically.
 *
 * @since 1.1.0
 */
public final class JsonBuilder {

    private final StringBuilder sb;
    private final Deque<Boolean> hasItemsStack;
    private boolean hasItems;

    public JsonBuilder() {
        this(64);
    }

    public JsonBuilder(int initialCapacity) {
        this.sb = new StringBuilder(initialCapacity);
        this.hasItemsStack = new ArrayDeque<>();
        this.hasItems = false;
    }

    /**
     * Begin a JSON object at the current level.
     *
     * @return this builder
     */
    public JsonBuilder beginObject() {
        sb.append('{');
        hasItemsStack.push(hasItems);
        hasItems = false;
        return this;
    }

    /**
     * Begin a named JSON object: {@code "key":{...}}.
     *
     * @param key the field name
     * @return this builder
     */
    public JsonBuilder beginObject(String key) {
        appendComma();
        appendQuoted(key);
        sb.append(":{");
        hasItemsStack.push(hasItems);
        hasItems = false;
        return this;
    }

    /**
     * Close the current JSON object.
     *
     * @return this builder
     */
    public JsonBuilder endObject() {
        sb.append('}');
        hasItems = hasItemsStack.pop();
        hasItems = true;
        return this;
    }

    /**
     * Begin a named JSON array: {@code "key":[...]}.
     *
     * @param key the field name
     * @return this builder
     */
    public JsonBuilder beginArray(String key) {
        appendComma();
        appendQuoted(key);
        sb.append(":[");
        hasItemsStack.push(hasItems);
        hasItems = false;
        return this;
    }

    /**
     * Close the current JSON array.
     *
     * @return this builder
     */
    public JsonBuilder endArray() {
        sb.append(']');
        hasItems = hasItemsStack.pop();
        hasItems = true;
        return this;
    }

    /**
     * Append a string field.
     * <p>
     * The value is automatically quoted and escaped; a {@code null} value is
     * emitted as JSON {@code null} (not as an empty string).
     *
     * @param key   the field name
     * @param value the field value
     * @return this builder
     */
    public JsonBuilder appendString(String key, String value) {
        appendComma();
        appendQuoted(key);
        sb.append(':');
        appendStringValue(value);
        hasItems = true;
        return this;
    }

    /**
     * Append a numeric field.
     *
     * @param key   the field name
     * @param value the field value
     * @return this builder
     */
    public JsonBuilder appendNumber(String key, Number value) {
        appendComma();
        appendQuoted(key);
        sb.append(':');
        sb.append(value);
        hasItems = true;
        return this;
    }

    /**
     * Append a string item inside an array.
     * <p>
     * A comma is automatically added before the item if it is not the first in
     * the array. A {@code null} value is emitted as JSON {@code null}.
     *
     * @param value the array item value
     * @return this builder
     */
    public JsonBuilder appendArrayItem(String value) {
        appendComma();
        appendStringValue(value);
        hasItems = true;
        return this;
    }

    /**
     * Return the built JSON string.
     *
     * @return the JSON string
     */
    public String build() {
        return sb.toString();
    }

    @Override
    public String toString() {
        return sb.toString();
    }

    private void appendComma() {
        if (hasItems) {
            sb.append(',');
        }
    }

    private void appendStringValue(String value) {
        if (value == null) {
            // Preserve the null/empty-string distinction in the log output.
            sb.append("null");
        } else {
            appendQuoted(value);
        }
    }

    private static void appendUnicodeEscape(StringBuilder target, char value) {
        target.append("\\u");
        String hex = Integer.toHexString(value);
        target.append("0".repeat(4 - hex.length()));
        target.append(hex);
    }

    private void appendQuoted(String value) {
        // Field names and pre-validated string values are never null. A null
        // value is emitted as JSON null by appendStringValue; passing null here
        // is a programming error, not an empty string.
        Objects.requireNonNull(value, "quoted value must not be null");
        sb.append('"');
        for (int i = 0; i < value.length(); i++) {
            char c = value.charAt(i);
            switch (c) {
                case '"' -> sb.append("\\\"");
                case '\\' -> sb.append("\\\\");
                case '\n' -> sb.append("\\n");
                case '\r' -> sb.append("\\r");
                case '\t' -> sb.append("\\t");
                case '\b' -> sb.append("\\b");
                case '\f' -> sb.append("\\f");
                default -> {
                    if (c < 0x20 || c == (char) 0x2028 || c == (char) 0x2029) {
                        appendUnicodeEscape(sb, c);
                    } else {
                        sb.append(c);
                    }
                }
            }
        }
        sb.append('"');
    }
}
