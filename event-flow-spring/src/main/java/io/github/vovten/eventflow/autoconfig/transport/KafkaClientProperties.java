package io.github.vovten.eventflow.autoconfig.transport;

import io.github.vovten.eventflow.autoconfig.EventFlowProperties;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.common.config.SslConfigs;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.net.InetAddress;
import java.util.Map;
import java.util.Properties;

/**
 * Builds Kafka client configurations from a {@link EventFlowProperties.TransportConfig},
 * merging the framework defaults with the user-supplied {@code properties} map.
 * <p>
 * The map is the only supported way to reach client settings that have no
 * dedicated property (TLS, SASL, timeouts, size limits). Keys are native Kafka
 * dotted names and are passed through verbatim; the library only guarantees the
 * keys it owns: {@code bootstrap.servers} and, for consumers, {@code group.id}
 * (applied by {@code KafkaConsumerProperties}).
 *
 * @author Vladimir Aleshkov
 * @since 2.0.0
 */
public final class KafkaClientProperties {

    private static final Logger log = LoggerFactory.getLogger(KafkaClientProperties.class);

    private static final String SECURITY_PROTOCOL = "security.protocol";
    private static final String PLAINTEXT = "PLAINTEXT";

    private KafkaClientProperties() {
    }

    /**
     * Builds producer properties: {@code bootstrap.servers} from {@code servers},
     * then the user map on top (user values win, except bootstrap servers).
     *
     * @param config transport configuration
     * @return a new mutable properties instance
     */
    public static Properties forProducer(EventFlowProperties.TransportConfig config) {
        Properties props = new Properties();
        props.setProperty(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, config.getServers());
        putAll(props, config.getProperties());
        // bootstrap.servers stays authoritative under its own key.
        props.setProperty(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, config.getServers());
        return props;
    }

    /**
     * Builds consumer properties: {@code bootstrap.servers} from {@code servers},
     * then the user map on top (user values win, except bootstrap servers).
     * {@code group.id} is applied later by {@code KafkaConsumerProperties.withOverrides},
     * so a value set here is ignored — use {@code consumer-group} for it.
     *
     * @param config transport configuration
     * @return a new mutable properties instance
     */
    public static Properties forConsumer(EventFlowProperties.TransportConfig config) {
        Properties props = new Properties();
        props.setProperty("bootstrap.servers", config.getServers());
        putAll(props, config.getProperties());
        // bootstrap.servers stays authoritative under its own key.
        props.setProperty("bootstrap.servers", config.getServers());
        props.remove("group.id");
        return props;
    }

    /**
     * Warns when the client is about to talk to a non-loopback broker over an
     * unencrypted, unauthenticated connection.
     * <p>
     * This is a hint, not a validation: plaintext to a remote broker is legal
     * (VPN, isolated network, local dev cluster), so startup must not fail. The
     * warning exists because a silent {@code PLAINTEXT} default is exactly how a
     * TLS/SASL rollout ends up half-applied.
     *
     * @param config        transport configuration
     * @param transportName transport name used in the message
     */
    public static void warnIfPlaintextToRemoteBroker(EventFlowProperties.TransportConfig config,
                                                    String transportName) {
        String servers = config.getServers();
        if (servers == null || servers.isBlank()) {
            return;
        }
        Map<String, String> userProps = config.getProperties();
        String protocol = userProps == null ? null : userProps.get(SECURITY_PROTOCOL);
        if (protocol != null && !PLAINTEXT.equalsIgnoreCase(protocol.trim())) {
            return;
        }
        if (allHostsLoopback(servers)) {
            return;
        }
        log.warn("{} transport at '{}' uses Kafka {} without encryption or authentication. "
                        + "If the broker is not on a trusted network, set "
                        + "'properties.security.protocol' (e.g. SASL_SSL) together with the "
                        + "'properties.sasl.*' / 'properties.ssl.*' settings.",
                transportName, servers, protocol == null ? PLAINTEXT : protocol);
    }

    /**
     * Warns when TLS is requested without a truststore, which fails at connection
     * time with a message that does not point at the configuration.
     *
     * @param config        transport configuration
     * @param transportName transport name used in the message
     */
    public static void warnIfTlsWithoutTruststore(EventFlowProperties.TransportConfig config,
                                                  String transportName) {
        Map<String, String> userProps = config.getProperties();
        if (userProps == null || userProps.isEmpty()) {
            return;
        }
        String protocol = userProps.get(SECURITY_PROTOCOL);
        if (protocol == null || !protocol.toUpperCase().contains("SSL")) {
            return;
        }
        if (userProps.containsKey(SslConfigs.SSL_TRUSTSTORE_LOCATION_CONFIG)
                || userProps.containsKey(SslConfigs.SSL_TRUSTSTORE_CERTIFICATES_CONFIG)) {
            return;
        }
        log.warn("{} transport requests '{}' but sets neither '{}' nor '{}'; "
                        + "the client will fall back to the JVM default truststore. "
                        + "Set one explicitly for production brokers.",
                transportName, protocol,
                "properties." + SslConfigs.SSL_TRUSTSTORE_LOCATION_CONFIG,
                "properties." + SslConfigs.SSL_TRUSTSTORE_CERTIFICATES_CONFIG);
    }

    private static void putAll(Properties props, Map<String, String> userProps) {
        if (userProps == null) {
            return;
        }
        for (Map.Entry<String, String> entry : userProps.entrySet()) {
            if (entry.getKey() == null || entry.getValue() == null) {
                // A null value in a YAML map would otherwise reach the client as
                // Properties.put(key, null) and blow up later with a stack trace
                // that does not mention the configuration.
                throw new IllegalStateException(
                        "Kafka transport 'properties' contains a null key or value: " + entry.getKey());
            }
            props.setProperty(entry.getKey(), entry.getValue());
        }
    }

    private static boolean allHostsLoopback(String servers) {
        for (String hostPort : servers.split(",")) {
            String trimmed = hostPort.trim();
            if (trimmed.isEmpty()) {
                continue;
            }
            String host = trimmed;
            int colon = trimmed.lastIndexOf(':');
            // Ignore the port; guard against IPv6 literals in brackets.
            if (colon > 0 && !trimmed.endsWith("]")) {
                host = trimmed.substring(0, colon);
            }
            host = host.replace("[", "").replace("]", "");
            if (!isLoopback(host)) {
                return false;
            }
        }
        return true;
    }

    private static boolean isLoopback(String host) {
        if ("localhost".equalsIgnoreCase(host)) {
            return true;
        }
        try {
            return InetAddress.getByName(host).isLoopbackAddress();
        } catch (Exception e) {
            // Unresolvable host: assume it is remote, which is the case the
            // warning is meant to cover.
            return false;
        }
    }
}
