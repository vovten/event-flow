package io.github.vovten.eventflow.autoconfig.config;

import io.github.vovten.eventflow.autoconfig.EventFlowProperties;
import io.github.vovten.eventflow.event.Event;
import io.github.vovten.eventflow.serialization.EventSerializationException;
import io.github.vovten.eventflow.serialization.EventSerializer;
import io.github.vovten.eventflow.serialization.EventSerializerFactory;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

@DisplayName("SerializerConfiguration Registration Tests")
class SerializerConfigurationRegistrationTest {

    @Test
    @DisplayName("P1-10: Should reject a built-in code conflict by default")
    void shouldRejectBuiltInConflictByDefault() {
        EventSerializer conflict = new FixedSerializer("custom-json", (byte) 0x01);
        SerializerConfiguration configuration = configuration(Map.of("customJson", conflict), false);

        assertThatThrownBy(configuration::eventSerializerFactory)
                .isInstanceOf(EventSerializationException.class)
                .hasMessageContaining("already registered")
                .hasMessageContaining("register(serializer, true)");
    }

    @Test
    @DisplayName("P1-10: Should replace a built-in serializer when overwrite-builtins is enabled")
    void shouldReplaceBuiltInWhenEnabled() {
        EventSerializer replacement = new FixedSerializer("custom-json", (byte) 0x01);
        SerializerConfiguration configuration = configuration(Map.of("customJson", replacement), true);

        EventSerializerFactory factory = configuration.eventSerializerFactory();

        assertThat(factory.getByCode((byte) 0x01)).isSameAs(replacement);
        assertThat(factory.getByName("json")).isSameAs(replacement);
        assertThat(factory.getByName("custom-json")).isSameAs(replacement);
    }

    @Test
    @DisplayName("P1-10: Should register a non-conflicting serializer by default")
    void shouldRegisterNonConflictingSerializer() {
        EventSerializer custom = new FixedSerializer("custom-protobuf", (byte) 0x10);
        SerializerConfiguration configuration = configuration(Map.of("customProtobuf", custom), false);

        EventSerializerFactory factory = configuration.eventSerializerFactory();

        assertThat(factory.getByCode((byte) 0x10)).isSameAs(custom);
        assertThat(factory.getByName("custom-protobuf")).isSameAs(custom);
    }

    private static SerializerConfiguration configuration(Map<String, EventSerializer> serializers,
                                                         boolean overwriteBuiltins) {
        EventFlowProperties properties = new EventFlowProperties();
        properties.getSerialization().setOverwriteBuiltins(overwriteBuiltins);
        return new SerializerConfiguration(serializers, properties);
    }

    private static final class FixedSerializer implements EventSerializer {

        private final String name;
        private final byte code;

        private FixedSerializer(String name, byte code) {
            this.name = name;
            this.code = code;
        }

        @Override
        public byte[] serialize(Event event) {
            return new byte[0];
        }

        @Override
        public <T extends Event> T deserialize(byte[] data, Class<T> eventType) {
            return null;
        }

        @Override
        public byte getCode() {
            return code;
        }

        @Override
        public String getName() {
            return name;
        }
    }
}
