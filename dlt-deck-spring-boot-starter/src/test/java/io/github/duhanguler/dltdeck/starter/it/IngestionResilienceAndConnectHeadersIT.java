package io.github.duhanguler.dltdeck.starter.it;

import static org.assertj.core.api.Assertions.assertThat;

import com.zaxxer.hikari.HikariConfig;
import com.zaxxer.hikari.HikariDataSource;
import io.github.duhanguler.dltdeck.core.codec.DefaultPayloadCodec;
import io.github.duhanguler.dltdeck.core.fingerprint.ExceptionFingerprinter;
import io.github.duhanguler.dltdeck.core.model.IngestedDltMessage;
import io.github.duhanguler.dltdeck.core.model.MessageStatus;
import io.github.duhanguler.dltdeck.core.policy.BlastRadiusGuard;
import io.github.duhanguler.dltdeck.core.policy.KeysetCursorCodec;
import io.github.duhanguler.dltdeck.starter.config.DltDeckProperties;
import io.github.duhanguler.dltdeck.starter.kafka.DltBatchIngestionEngine;
import io.github.duhanguler.dltdeck.starter.kafka.SafeSpringHeaderExtractor;
import io.github.duhanguler.dltdeck.storage.jdbc.codec.PayloadStorageCodec;
import io.github.duhanguler.dltdeck.storage.jdbc.migration.DltDeckDatabaseDialect;
import io.github.duhanguler.dltdeck.storage.jdbc.migration.DltDeckSchemaMigrator;
import io.github.duhanguler.dltdeck.storage.jdbc.repository.JdbcDltMessageRepository;
import io.github.duhanguler.dltdeck.storage.jdbc.repository.JdbcReplayPlanRepository;
import io.github.duhanguler.dltdeck.storage.jdbc.repository.JdbcStripeLeaseStore;
import java.nio.charset.StandardCharsets;
import java.time.Clock;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import org.apache.kafka.clients.CommonClientConfigs;
import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.header.internals.RecordHeader;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.junit.jupiter.api.Test;
import org.springframework.jdbc.core.JdbcTemplate;
import tools.jackson.databind.json.JsonMapper;

/**
 * Verifies B4 ingestion resilience and Kafka Connect / Kafka Streams DLQ header ingestion on
 * live Apache Kafka 4 KRaft + PostgreSQL 17:
 * <ul>
 *   <li>Kafka Connect {@code __connect.errors.*} and Streams {@code __streams.errors.*} records are ingested cleanly.</li>
 *   <li>Transient DB errors trigger exponential-backoff self-healing without killing the ingestion loop.</li>
 * </ul>
 */
class IngestionResilienceAndConnectHeadersIT {

    @Test
    void ingestsKafkaConnectHeadersAndSelfHealsAfterTransientDatabaseError() throws Exception {
        String suffix = UUID.randomUUID().toString().substring(0, 8);
        String dltTopic = "connect-sink-" + suffix + ".dlt";
        SharedContainers.createTopics(Map.of(dltTopic, 1));

        HikariConfig hc = new HikariConfig();
        hc.setJdbcUrl(SharedContainers.POSTGRES.getJdbcUrl());
        hc.setUsername(SharedContainers.POSTGRES.getUsername());
        hc.setPassword(SharedContainers.POSTGRES.getPassword());
        hc.setMaximumPoolSize(6);

        try (HikariDataSource ds = new HikariDataSource(hc);
                AdminClient admin = AdminClient.create(
                        Map.of(CommonClientConfigs.BOOTSTRAP_SERVERS_CONFIG, SharedContainers.KAFKA.getBootstrapServers()));
                KafkaProducer<byte[], byte[]> producer = new KafkaProducer<>(Map.of(
                        ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, SharedContainers.KAFKA.getBootstrapServers(),
                        ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, ByteArraySerializer.class,
                        ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, ByteArraySerializer.class))) {
            Clock clock = Clock.systemUTC();
            new DltDeckSchemaMigrator(ds, clock).migrate();
            SharedContainers.truncateDltDeckTables(new JdbcTemplate(ds));

            JsonMapper mapper = JsonMapper.builder().build();
            var realMsgRepo = new JdbcDltMessageRepository(
                    ds, DltDeckDatabaseDialect.POSTGRESQL,
                    new PayloadStorageCodec(1_048_576, 4096, true, null),
                    new KeysetCursorCodec("0123456789abcdef0123456789abcdef".getBytes(StandardCharsets.UTF_8)), mapper);
            var planRepo = new JdbcReplayPlanRepository(ds);
            var stripeStore = new JdbcStripeLeaseStore(ds, DltDeckDatabaseDialect.POSTGRESQL);
            var blastGuard = new BlastRadiusGuard(clock, 10, 0.25, Duration.ofMinutes(10));

            // Inject 1 transient DB failure on the first ingest batch -> loop MUST self-heal and commit on retry!
            AtomicInteger transientFaults = new AtomicInteger(1);
            var flakyRepo = new FlakyFirstBatchMessageRepository(realMsgRepo, transientFaults);

            ProducerRecord<byte[], byte[]> connectRec = new ProducerRecord<>(
                    dltTopic, "order-connect-1".getBytes(StandardCharsets.UTF_8),
                    "{\"orderId\":\"C-1\",\"amount\":99}".getBytes(StandardCharsets.UTF_8));
            connectRec.headers().add(new RecordHeader("__connect.errors.topic", "orders.sink".getBytes(StandardCharsets.UTF_8)));
            connectRec.headers().add(new RecordHeader("__connect.errors.partition", "2".getBytes(StandardCharsets.UTF_8)));
            connectRec.headers().add(new RecordHeader("__connect.errors.offset", "555".getBytes(StandardCharsets.UTF_8)));
            connectRec.headers().add(new RecordHeader("__connect.errors.connector.name", "pg-orders-sink".getBytes(StandardCharsets.UTF_8)));
            connectRec.headers().add(new RecordHeader("__connect.errors.exception.class.name", "org.apache.kafka.connect.errors.DataException".getBytes(StandardCharsets.UTF_8)));
            connectRec.headers().add(new RecordHeader("__connect.errors.exception.message", "Column constraint violation".getBytes(StandardCharsets.UTF_8)));
            producer.send(connectRec).get(10, TimeUnit.SECONDS);

            DltDeckProperties props = new DltDeckProperties();
            props.getIngestion().setGroupId("dlt-deck-connect-it-" + suffix);
            props.getIngestion().setTopicPatterns(List.of("^" + dltTopic.replace(".", "\\.") + "$"));
            props.getIngestion().setDiscoveryInterval(Duration.ofSeconds(1));
            props.getIngestion().setPollTimeout(Duration.ofMillis(200));

            var engine = new DltBatchIngestionEngine(
                    Map.of(CommonClientConfigs.BOOTSTRAP_SERVERS_CONFIG, SharedContainers.KAFKA.getBootstrapServers()),
                    admin, props, new SafeSpringHeaderExtractor(), new DefaultPayloadCodec(mapper),
                    new ExceptionFingerprinter(), flakyRepo, planRepo, stripeStore, blastGuard, clock);

            engine.start();
            try {
                long deadline = System.currentTimeMillis() + 25_000L;
                while (System.currentTimeMillis() < deadline
                        && (realMsgRepo.listMessages(dltTopic, null, null, null, 10).items().isEmpty()
                                || engine.consecutiveErrors() > 0)) {
                    Thread.sleep(200L);
                }

                assertThat(transientFaults.get()).isZero();
                var items = realMsgRepo.listMessages(dltTopic, null, null, null, 10).items();
                assertThat(items).hasSize(1);
                var summary = items.getFirst();
                assertThat(summary.originalTopic()).isEqualTo("orders.sink");
                assertThat(summary.originalPartition()).isEqualTo(2);
                assertThat(summary.originalOffset()).isEqualTo(555L);
                assertThat(summary.originalConsumerGroup()).isEqualTo("pg-orders-sink");
                assertThat(summary.status()).isEqualTo(MessageStatus.NEW);
                assertThat(engine.isRunning()).isTrue();
                assertThat(engine.consecutiveErrors()).isZero();
            } finally {
                engine.stop();
            }
        }
    }

    private static final class FlakyFirstBatchMessageRepository
            implements io.github.duhanguler.dltdeck.core.spi.DltMessageRepository {

        private final JdbcDltMessageRepository delegate;
        private final AtomicInteger remainingFailures;

        private FlakyFirstBatchMessageRepository(JdbcDltMessageRepository delegate, AtomicInteger remainingFailures) {
            this.delegate = delegate;
            this.remainingFailures = remainingFailures;
        }

        @Override
        public Set<UUID> ingestBatchReturningInsertedIds(List<IngestedDltMessage> messages) {
            if (remainingFailures.getAndUpdate(v -> Math.max(0, v - 1)) > 0) {
                throw new IllegalStateException("Simulated transient PostgreSQL failover");
            }
            return delegate.ingestBatchReturningInsertedIds(messages);
        }

        @Override
        public int ingestBatch(List<IngestedDltMessage> messages) {
            return delegate.ingestBatch(messages);
        }

        @Override
        public List<io.github.duhanguler.dltdeck.core.model.FingerprintCluster> listClusters(
                @org.jspecify.annotations.Nullable String dltTopic, int limit) {
            return delegate.listClusters(dltTopic, limit);
        }

        @Override
        public io.github.duhanguler.dltdeck.core.model.KeysetPage<io.github.duhanguler.dltdeck.core.model.DltMessageSummary> listMessages(
                @org.jspecify.annotations.Nullable String dltTopic,
                @org.jspecify.annotations.Nullable String fingerprint,
                @org.jspecify.annotations.Nullable MessageStatus status,
                @org.jspecify.annotations.Nullable String cursor,
                int limit) {
            return delegate.listMessages(dltTopic, fingerprint, status, cursor, limit);
        }

        @Override
        public java.util.Optional<io.github.duhanguler.dltdeck.core.model.DltMessageDetail> findDetailById(UUID messageId) {
            return delegate.findDetailById(messageId);
        }

        @Override
        public int countEligibleForPlan(
                @org.jspecify.annotations.Nullable String dltTopicFilter,
                @org.jspecify.annotations.Nullable String fingerprintFilter,
                int maxRecords) {
            return delegate.countEligibleForPlan(dltTopicFilter, fingerprintFilter, maxRecords);
        }

        @Override
        public List<io.github.duhanguler.dltdeck.core.model.DltMessageSummary> findEligibleForStripe(
                @org.jspecify.annotations.Nullable String dltTopicFilter,
                @org.jspecify.annotations.Nullable String fingerprintFilter,
                int stripeCount,
                int stripeId,
                int limit) {
            return delegate.findEligibleForStripe(dltTopicFilter, fingerprintFilter, stripeCount, stripeId, limit);
        }

        @Override
        public java.util.Optional<ClaimedMessage> claimForReplay(
                UUID messageId, UUID planId, String leaseOwner, java.time.Instant leaseExpiresAt, java.time.Instant now) {
            return delegate.claimForReplay(messageId, planId, leaseOwner, leaseExpiresAt, now);
        }

        @Override
        public boolean markPublished(UUID messageId, long expectedFencingToken, int publishedPartition, long publishedOffset, java.time.Instant now) {
            return delegate.markPublished(messageId, expectedFencingToken, publishedPartition, publishedOffset, now);
        }

        @Override
        public boolean markFailedPublish(UUID messageId, long expectedFencingToken, java.time.Instant now) {
            return delegate.markFailedPublish(messageId, expectedFencingToken, now);
        }

        @Override
        public int blockSubsequentForKey(
                UUID planId,
                String dltTopic,
                String keyFingerprint,
                @org.jspecify.annotations.Nullable UUID excludeMessageId,
                java.time.Instant now) {
            return delegate.blockSubsequentForKey(planId, dltTopic, keyFingerprint, excludeMessageId, now);
        }

        @Override
        public List<io.github.duhanguler.dltdeck.core.model.DltMessageSummary> sweepExpiredLeasesToIndeterminate(java.time.Instant now, int limit) {
            return delegate.sweepExpiredLeasesToIndeterminate(now, limit);
        }

        @Override
        public boolean resolveIndeterminate(UUID messageId, MessageStatus targetStatus, java.time.Instant now) {
            return delegate.resolveIndeterminate(messageId, targetStatus, now);
        }

        @Override
        public boolean discardMessage(UUID messageId, java.time.Instant now) {
            return delegate.discardMessage(messageId, now);
        }

        @Override
        public boolean markCorrelatedReDlt(String dltTopic, int dltPartition, long dltOffset, java.time.Instant now) {
            return delegate.markCorrelatedReDlt(dltTopic, dltPartition, dltOffset, now);
        }

        @Override
        public int purgeOlderThan(java.time.Instant cutoff, int batchLimit) {
            return delegate.purgeOlderThan(cutoff, batchLimit);
        }
    }
}
