package io.github.vovten.eventflow.logging;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Tests for {@link JsonBuilder}.
 *
 * @author Vladimir Aleshkov
 * @since 1.4.0
 */
@DisplayName("JsonBuilder Tests")
class JsonBuilderTest {

    private static final ObjectMapper MAPPER = new ObjectMapper();

    private static final char NUL = 0;
    private static final char BACKSPACE = 8;
    private static final char FORM_FEED = 12;
    private static final char UNIT_SEPARATOR = 0x1F;
    private static final char LINE_SEPARATOR = 0x2028;
    private static final char PARAGRAPH_SEPARATOR = 0x2029;

    @Test
    @DisplayName("DEFECT-9.1: Escapes every control character and U+2028/U+2029")
    void shouldEscapeAllControlCharacters() throws Exception {
        String value = "a" + NUL + "b" + BACKSPACE + "c" + FORM_FEED
                + "d" + UNIT_SEPARATOR + "e" + LINE_SEPARATOR + "f" + PARAGRAPH_SEPARATOR
                + "g\"h\\i\nj";

        String json = new JsonBuilder().beginObject().appendString("message", value).endObject().build();

        JsonNode parsed = MAPPER.readTree(json);
        assertThat(parsed.get("message").asText())
                .as("A log consumer must be able to parse the JSON without losing characters")
                .isEqualTo(value);
        assertThat(json)
                .doesNotContain(String.valueOf(NUL))
                .doesNotContain(String.valueOf(BACKSPACE))
                .doesNotContain(String.valueOf(FORM_FEED))
                .doesNotContain(String.valueOf(UNIT_SEPARATOR))
                .doesNotContain(String.valueOf(LINE_SEPARATOR))
                .doesNotContain(String.valueOf(PARAGRAPH_SEPARATOR));
    }

    @Test
    @DisplayName("DEFECT-9.2: A null string value is emitted as JSON null, not as an empty string")
    void shouldEmitNullForNullStringValue() throws Exception {
        String json = new JsonBuilder().beginObject().appendString("missing", null).endObject().build();

        JsonNode parsed = MAPPER.readTree(json);
        assertThat(parsed.has("missing")).isTrue();
        assertThat(parsed.get("missing").isNull())
                .as("null and the empty string are different values")
                .isTrue();
    }

    @Test
    @DisplayName("DEFECT-9.2: A null array item is emitted as JSON null")
    void shouldEmitNullForNullArrayItem() throws Exception {
        String json = new JsonBuilder().beginObject().beginArray("items")
                .appendArrayItem(null).appendArrayItem("x").endArray().endObject().build();

        JsonNode parsed = MAPPER.readTree(json);
        assertThat(parsed.get("items").get(0).isNull()).isTrue();
        assertThat(parsed.get("items").get(1).asText()).isEqualTo("x");
    }

    @Test
    @DisplayName("DEFECT-9.1: Escapes control characters in array items as well")
    void shouldEscapeControlCharactersInArrayItems() throws Exception {
        String value = "x" + (char) 1 + "y" + LINE_SEPARATOR + "z";

        String json = new JsonBuilder().beginObject().beginArray("items").appendArrayItem(value)
                .endArray().endObject().build();

        JsonNode parsed = MAPPER.readTree(json);
        assertThat(parsed.get("items").get(0).asText()).isEqualTo(value);
        assertThat(json).doesNotContain(String.valueOf((char) 1)).doesNotContain(String.valueOf(LINE_SEPARATOR));
    }

    @Test
    @DisplayName("P2-9: A null field name is a programming error, not an empty string")
    void shouldRejectNullFieldName() {
        JsonBuilder builder = new JsonBuilder().beginObject();

        assertThatThrownBy(() -> builder.beginObject(null))
                .isInstanceOf(NullPointerException.class);
    }
}
