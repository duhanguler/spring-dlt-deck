package io.github.duhanguler.dltdeck.starter.kafka;

import io.github.duhanguler.dltdeck.starter.config.DltDeckProperties;
import java.util.LinkedHashMap;
import java.util.Map;
import org.apache.kafka.clients.CommonClientConfigs;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.common.config.SslConfigs;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.springframework.boot.context.properties.bind.Bindable;
import org.springframework.boot.context.properties.bind.Binder;
import org.springframework.core.env.Environment;

/**
 * Resolves isolated Kafka client properties for {@code spring-dlt-deck} AdminClient, Consumer, and Producer.
 *
 * <p>Layering order (later layers override earlier ones):
 * <ol>
 *   <li>Optional {@code spring.kafka.*} inheritance ({@code bootstrap-servers}, {@code security.protocol},
 *       {@code ssl.*}, {@code properties.*}) when {@code dlt.deck.kafka.inherit-spring-kafka-properties=true}.</li>
 *   <li>{@code dlt.deck.kafka.bootstrap-servers}, {@code dlt.deck.kafka.security-protocol},
 *       and {@code dlt.deck.kafka.properties.*} (SASL_SSL, SCRAM, mTLS, AWS MSK IAM, Confluent Cloud).</li>
 *   <li>Role-specific overrides ({@code admin-properties}, {@code producer-properties}, {@code consumer-properties}).</li>
 *   <li>Hard-locked internal safety invariants (byte[] serde, {@code enable.auto.commit=false},
 *       {@code acks=all}, {@code enable.idempotence=true}) that cannot be accidentally misconfigured.</li>
 * </ol>
 */
public final class DltDeckKafkaPropertiesResolver {

    private static final Map<String, String> SPRING_SSL_TO_KAFKA_KEYS = Map.ofEntries(
            Map.entry("spring.kafka.ssl.key-password", SslConfigs.SSL_KEY_PASSWORD_CONFIG),
            Map.entry("spring.kafka.ssl.key-store-location", SslConfigs.SSL_KEYSTORE_LOCATION_CONFIG),
            Map.entry("spring.kafka.ssl.key-store-password", SslConfigs.SSL_KEYSTORE_PASSWORD_CONFIG),
            Map.entry("spring.kafka.ssl.key-store-type", SslConfigs.SSL_KEYSTORE_TYPE_CONFIG),
            Map.entry("spring.kafka.ssl.key-store-key", SslConfigs.SSL_KEYSTORE_KEY_CONFIG),
            Map.entry("spring.kafka.ssl.key-store-certificate-chain", SslConfigs.SSL_KEYSTORE_CERTIFICATE_CHAIN_CONFIG),
            Map.entry("spring.kafka.ssl.trust-store-location", SslConfigs.SSL_TRUSTSTORE_LOCATION_CONFIG),
            Map.entry("spring.kafka.ssl.trust-store-password", SslConfigs.SSL_TRUSTSTORE_PASSWORD_CONFIG),
            Map.entry("spring.kafka.ssl.trust-store-type", SslConfigs.SSL_TRUSTSTORE_TYPE_CONFIG),
            Map.entry("spring.kafka.ssl.trust-store-certificates", SslConfigs.SSL_TRUSTSTORE_CERTIFICATES_CONFIG),
            Map.entry("spring.kafka.ssl.protocol", SslConfigs.SSL_PROTOCOL_CONFIG));

    private DltDeckKafkaPropertiesResolver() {}

    public static Map<String, Object> buildBaseProps(Environment env, DltDeckProperties properties) {
        Map<String, Object> props = new LinkedHashMap<>();
        DltDeckProperties.Kafka kafka = properties.getKafka();

        if (kafka.isInheritSpringKafkaProperties()) {
            Binder binder = Binder.get(env);
            Map<String, String> inheritedProps = binder.bind(
                            "spring.kafka.properties", Bindable.mapOf(String.class, String.class))
                    .orElse(Map.of());
            props.putAll(inheritedProps);

            String springSecurityProtocol = env.getProperty("spring.kafka.security.protocol");
            if (springSecurityProtocol != null && !springSecurityProtocol.isBlank()) {
                props.put(CommonClientConfigs.SECURITY_PROTOCOL_CONFIG, springSecurityProtocol);
            }
            for (Map.Entry<String, String> sslEntry : SPRING_SSL_TO_KAFKA_KEYS.entrySet()) {
                String value = env.getProperty(sslEntry.getKey());
                if (value != null && !value.isBlank()) {
                    props.put(sslEntry.getValue(), value);
                }
            }
        }

        // Apply dlt.deck.kafka.properties.* overrides (SASL/SSL/JAAS/IAM/etc.)
        if (!kafka.getProperties().isEmpty()) {
            props.putAll(kafka.getProperties());
        }

        // Resolve security protocol with explicit dlt.deck precedence
        String deckSecurityProtocol = kafka.getSecurityProtocol();
        if (deckSecurityProtocol == null || deckSecurityProtocol.isBlank()) {
            deckSecurityProtocol = env.getProperty("dlt.deck.kafka.security-protocol");
        }
        if (deckSecurityProtocol != null && !deckSecurityProtocol.isBlank()) {
            props.put(CommonClientConfigs.SECURITY_PROTOCOL_CONFIG, deckSecurityProtocol);
        }

        // Resolve bootstrap servers with explicit dlt.deck precedence
        String bootstrap = kafka.getBootstrapServers();
        if (bootstrap == null || bootstrap.isBlank()) {
            bootstrap = env.getProperty("dlt.deck.kafka.bootstrap-servers");
        }
        if ((bootstrap == null || bootstrap.isBlank()) && kafka.isInheritSpringKafkaProperties()) {
            bootstrap = env.getProperty("spring.kafka.bootstrap-servers");
        }
        if (bootstrap == null || bootstrap.isBlank()) {
            bootstrap = "localhost:9092";
        }
        props.put(CommonClientConfigs.BOOTSTRAP_SERVERS_CONFIG, bootstrap);

        return props;
    }

    public static Map<String, Object> buildAdminProps(Environment env, DltDeckProperties properties) {
        Map<String, Object> props = buildBaseProps(env, properties);
        props.putAll(properties.getKafka().getAdminProperties());
        props.putIfAbsent(CommonClientConfigs.CLIENT_ID_CONFIG, "spring-dlt-deck-admin");
        return props;
    }

    public static Map<String, Object> buildProducerProps(Environment env, DltDeckProperties properties) {
        Map<String, Object> props = buildBaseProps(env, properties);
        props.putAll(properties.getKafka().getProducerProperties());
        // Locked safety invariants (ADR-001)
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, ByteArraySerializer.class);
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, ByteArraySerializer.class);
        props.put(ProducerConfig.ACKS_CONFIG, "all");
        props.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, true);
        props.put(ProducerConfig.RETRIES_CONFIG, Integer.MAX_VALUE);
        props.put(ProducerConfig.MAX_IN_FLIGHT_REQUESTS_PER_CONNECTION, 5);
        props.putIfAbsent(ProducerConfig.CLIENT_ID_CONFIG, "spring-dlt-deck-replay-producer");
        return props;
    }

    public static Map<String, Object> buildConsumerProps(Environment env, DltDeckProperties properties) {
        Map<String, Object> props = buildBaseProps(env, properties);
        props.putAll(properties.getKafka().getConsumerProperties());
        // Locked safety invariants (manual post-DB offset commit + binary-safe raw bytes)
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class.getName());
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class.getName());
        props.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false);
        props.putIfAbsent(CommonClientConfigs.CLIENT_ID_CONFIG, "spring-dlt-deck-ingestor");
        return props;
    }
}
