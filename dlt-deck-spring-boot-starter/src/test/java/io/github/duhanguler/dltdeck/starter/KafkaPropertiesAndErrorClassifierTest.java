package io.github.duhanguler.dltdeck.starter;

import static org.assertj.core.api.Assertions.assertThat;

import io.github.duhanguler.dltdeck.core.exception.ValidationDomainException;
import io.github.duhanguler.dltdeck.starter.config.DltDeckProperties;
import io.github.duhanguler.dltdeck.starter.kafka.DltDeckKafkaPropertiesResolver;
import io.github.duhanguler.dltdeck.starter.kafka.KafkaPublishErrorClassifier;
import io.github.duhanguler.dltdeck.starter.kafka.SafeSpringHeaderExtractor;
import java.nio.charset.StandardCharsets;
import java.util.Map;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeoutException;
import org.apache.kafka.clients.CommonClientConfigs;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.common.errors.DisconnectException;
import org.apache.kafka.common.errors.InvalidTopicException;
import org.apache.kafka.common.errors.NetworkException;
import org.apache.kafka.common.errors.RecordTooLargeException;
import org.apache.kafka.common.errors.SerializationException;
import org.apache.kafka.common.errors.TopicAuthorizationException;
import org.apache.kafka.common.errors.UnknownTopicOrPartitionException;
import org.apache.kafka.common.header.internals.RecordHeaders;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.junit.jupiter.api.Test;
import org.springframework.mock.env.MockEnvironment;

class KafkaPropertiesAndErrorClassifierTest {

    @Test
    void inheritsSpringKafkaSecurityAndSslPropertiesWithDltDeckOverridesAndLockedInvariants() {
        MockEnvironment env = new MockEnvironment()
                .withProperty("spring.kafka.bootstrap-servers", "broker1.internal:9094,broker2.internal:9094")
                .withProperty("spring.kafka.security.protocol", "SASL_SSL")
                .withProperty("spring.kafka.properties.sasl.mechanism", "SCRAM-SHA-512")
                .withProperty("spring.kafka.properties.sasl.jaas.config", "org.apache.kafka.common.security.scram.ScramLoginModule required;")
                .withProperty("spring.kafka.ssl.trust-store-location", "/etc/kafka/truststore.jks")
                .withProperty("spring.kafka.ssl.trust-store-password", "secret-ts")
                .withProperty("spring.kafka.consumer.properties.enable.auto.commit", "true")
                .withProperty("spring.kafka.producer.properties.acks", "0");

        DltDeckProperties props = new DltDeckProperties();
        props.getKafka().setProperties(Map.of("sasl.mechanism", "AWS_MSK_IAM"));
        props.getKafka().setConsumerProperties(Map.of("max.poll.interval.ms", "120000"));
        props.getKafka().setProducerProperties(Map.of("linger.ms", "5"));

        Map<String, Object> consumerProps = DltDeckKafkaPropertiesResolver.buildConsumerProps(env, props);
        Map<String, Object> producerProps = DltDeckKafkaPropertiesResolver.buildProducerProps(env, props);
        Map<String, Object> adminProps = DltDeckKafkaPropertiesResolver.buildAdminProps(env, props);

        // Inherited + overridden security & SSL props
        assertThat(consumerProps)
                .containsEntry(CommonClientConfigs.BOOTSTRAP_SERVERS_CONFIG, "broker1.internal:9094,broker2.internal:9094")
                .containsEntry(CommonClientConfigs.SECURITY_PROTOCOL_CONFIG, "SASL_SSL")
                .containsEntry("sasl.mechanism", "AWS_MSK_IAM")
                .containsEntry("ssl.truststore.location", "/etc/kafka/truststore.jks")
                .containsEntry("max.poll.interval.ms", "120000")
                // Locked safety invariants CANNOT be broken by host spring.kafka.*
                .containsEntry(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class.getName())
                .containsEntry(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class.getName())
                .containsEntry(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false);

        assertThat(producerProps)
                .containsEntry(CommonClientConfigs.SECURITY_PROTOCOL_CONFIG, "SASL_SSL")
                .containsEntry("sasl.mechanism", "AWS_MSK_IAM")
                .containsEntry("linger.ms", "5")
                .containsEntry(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, ByteArraySerializer.class)
                .containsEntry(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, ByteArraySerializer.class)
                .containsEntry(ProducerConfig.ACKS_CONFIG, "all")
                .containsEntry(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, true);

        assertThat(adminProps)
                .containsEntry(CommonClientConfigs.SECURITY_PROTOCOL_CONFIG, "SASL_SSL")
                .containsEntry("sasl.mechanism", "AWS_MSK_IAM");

        // Explicit opt-out of Spring Kafka inheritance
        props.getKafka().setInheritSpringKafkaProperties(false);
        props.getKafka().setBootstrapServers("isolated:9092");
        Map<String, Object> isolated = DltDeckKafkaPropertiesResolver.buildAdminProps(env, props);
        assertThat(isolated)
                .containsEntry(CommonClientConfigs.BOOTSTRAP_SERVERS_CONFIG, "isolated:9092")
                .doesNotContainKey("ssl.truststore.location");
    }

    @Test
    void classifiesAmbiguousTimeoutsAsIndeterminateAndPreCommitErrorsAsDefiniteNotPublished() {
        assertThat(KafkaPublishErrorClassifier.classify(new TimeoutException("timed out"), false).classification())
                .isEqualTo(KafkaPublishErrorClassifier.Classification.AMBIGUOUS_INDETERMINATE);
        assertThat(KafkaPublishErrorClassifier.classify(new ExecutionException(new NetworkException("reset")), false).classification())
                .isEqualTo(KafkaPublishErrorClassifier.Classification.AMBIGUOUS_INDETERMINATE);
        assertThat(KafkaPublishErrorClassifier.classify(new ExecutionException(new DisconnectException("eof")), false).classification())
                .isEqualTo(KafkaPublishErrorClassifier.Classification.AMBIGUOUS_INDETERMINATE);
        assertThat(KafkaPublishErrorClassifier.classify(new InterruptedException("interrupted"), false).classification())
                .isEqualTo(KafkaPublishErrorClassifier.Classification.AMBIGUOUS_INDETERMINATE);
        assertThat(KafkaPublishErrorClassifier.classify(new RuntimeException("mystery"), false).classification())
                .isEqualTo(KafkaPublishErrorClassifier.Classification.AMBIGUOUS_INDETERMINATE);
        assertThat(KafkaPublishErrorClassifier.classify(new RuntimeException("tx2 db failed"), true).classification())
                .isEqualTo(KafkaPublishErrorClassifier.Classification.AMBIGUOUS_INDETERMINATE);

        assertThat(KafkaPublishErrorClassifier.classify(new SerializationException("bad bytes"), false).classification())
                .isEqualTo(KafkaPublishErrorClassifier.Classification.DEFINITE_NOT_PUBLISHED);
        assertThat(KafkaPublishErrorClassifier.classify(new ExecutionException(new RecordTooLargeException("too big")), false).classification())
                .isEqualTo(KafkaPublishErrorClassifier.Classification.DEFINITE_NOT_PUBLISHED);
        assertThat(KafkaPublishErrorClassifier.classify(new InvalidTopicException("bad topic"), false).classification())
                .isEqualTo(KafkaPublishErrorClassifier.Classification.DEFINITE_NOT_PUBLISHED);
        assertThat(KafkaPublishErrorClassifier.classify(new TopicAuthorizationException("denied"), false).classification())
                .isEqualTo(KafkaPublishErrorClassifier.Classification.DEFINITE_NOT_PUBLISHED);
        assertThat(KafkaPublishErrorClassifier.classify(new UnknownTopicOrPartitionException("missing"), false).classification())
                .isEqualTo(KafkaPublishErrorClassifier.Classification.DEFINITE_NOT_PUBLISHED);
        assertThat(KafkaPublishErrorClassifier.classify(new ValidationDomainException("NOT_PATCHABLE", "binary"), false).classification())
                .isEqualTo(KafkaPublishErrorClassifier.Classification.DEFINITE_NOT_PUBLISHED);

        assertThat(KafkaPublishErrorClassifier.classify(new ExecutionException(new TimeoutException("ack timeout")), false).reason())
                .contains("KAFKA_SEND_TIMEOUT")
                .contains("ack timeout");
    }

    @Test
    void extractsKafkaConnectAndKafkaStreamsDlqHeaders() {
        SafeSpringHeaderExtractor extractor = new SafeSpringHeaderExtractor();

        RecordHeaders connectHeaders = new RecordHeaders();
        connectHeaders.add("__connect.errors.topic", "orders.raw".getBytes(StandardCharsets.UTF_8));
        connectHeaders.add("__connect.errors.partition", "3".getBytes(StandardCharsets.UTF_8));
        connectHeaders.add("__connect.errors.offset", "9912".getBytes(StandardCharsets.UTF_8));
        connectHeaders.add("__connect.errors.connector.name", "jdbc-sink-orders".getBytes(StandardCharsets.UTF_8));
        connectHeaders.add("__connect.errors.exception.class.name", "org.apache.kafka.connect.errors.DataException".getBytes(StandardCharsets.UTF_8));
        connectHeaders.add("__connect.errors.exception.message", "Schema mismatch on field amount".getBytes(StandardCharsets.UTF_8));
        connectHeaders.add("__connect.errors.exception.stacktrace", "DataException: Schema mismatch\n\tat SinkTask.put".getBytes(StandardCharsets.UTF_8));

        var connectRec = new org.apache.kafka.clients.consumer.ConsumerRecord<byte[], byte[]>(
                "orders.dlt", 0, 1L, 0L, org.apache.kafka.common.record.TimestampType.CREATE_TIME,
                0, 0, null, "{}".getBytes(StandardCharsets.UTF_8), connectHeaders, java.util.Optional.empty());
        var connectMeta = extractor.extract(connectRec);
        assertThat(connectMeta.originalTopic()).isEqualTo("orders.raw");
        assertThat(connectMeta.originalPartition()).isEqualTo(3);
        assertThat(connectMeta.originalOffset()).isEqualTo(9912L);
        assertThat(connectMeta.originalConsumerGroup()).isEqualTo("jdbc-sink-orders");
        assertThat(connectMeta.exceptionFqcn()).isEqualTo("org.apache.kafka.connect.errors.DataException");
        assertThat(connectMeta.exceptionMessage()).contains("Schema mismatch");
        assertThat(connectMeta.exceptionStacktrace()).contains("SinkTask.put");

        RecordHeaders streamsHeaders = new RecordHeaders();
        streamsHeaders.add("__streams.errors.topic", "payments.enriched".getBytes(StandardCharsets.UTF_8));
        streamsHeaders.add("__streams.errors.partition", "1".getBytes(StandardCharsets.UTF_8));
        streamsHeaders.add("__streams.errors.offset", "445".getBytes(StandardCharsets.UTF_8));
        streamsHeaders.add("__streams.errors.task.id", "0_1".getBytes(StandardCharsets.UTF_8));
        streamsHeaders.add("__streams.errors.exception", "org.apache.kafka.streams.errors.StreamsException".getBytes(StandardCharsets.UTF_8));
        streamsHeaders.add("__streams.errors.message", "Deserialization failed".getBytes(StandardCharsets.UTF_8));
        streamsHeaders.add("__streams.errors.stacktrace", "StreamsException\n\tat Processor.process".getBytes(StandardCharsets.UTF_8));

        var streamsRec = new org.apache.kafka.clients.consumer.ConsumerRecord<byte[], byte[]>(
                "payments.dlt", 0, 2L, 0L, org.apache.kafka.common.record.TimestampType.CREATE_TIME,
                0, 0, null, "{}".getBytes(StandardCharsets.UTF_8), streamsHeaders, java.util.Optional.empty());
        var streamsMeta = extractor.extract(streamsRec);
        assertThat(streamsMeta.originalTopic()).isEqualTo("payments.enriched");
        assertThat(streamsMeta.originalPartition()).isEqualTo(1);
        assertThat(streamsMeta.originalOffset()).isEqualTo(445L);
        assertThat(streamsMeta.originalConsumerGroup()).isEqualTo("0_1");
        assertThat(streamsMeta.exceptionFqcn()).isEqualTo("org.apache.kafka.streams.errors.StreamsException");
        assertThat(streamsMeta.exceptionMessage()).isEqualTo("Deserialization failed");
    }
}
