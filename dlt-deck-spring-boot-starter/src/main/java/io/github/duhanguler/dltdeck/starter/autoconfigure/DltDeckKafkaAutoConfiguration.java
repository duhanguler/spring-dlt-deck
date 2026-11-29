package io.github.duhanguler.dltdeck.starter.autoconfigure;

import io.github.duhanguler.dltdeck.core.codec.PayloadCodec;
import io.github.duhanguler.dltdeck.core.fingerprint.ExceptionFingerprinter;
import io.github.duhanguler.dltdeck.core.masking.PiiRedactor;
import io.github.duhanguler.dltdeck.core.patch.JsonPayloadPatcher;
import io.github.duhanguler.dltdeck.core.policy.AuditHashChain;
import io.github.duhanguler.dltdeck.core.policy.BlastRadiusGuard;
import io.github.duhanguler.dltdeck.core.policy.MakerCheckerPolicy;
import io.github.duhanguler.dltdeck.core.policy.ReplayHeaderSanitizer;
import io.github.duhanguler.dltdeck.core.spi.AuditLedgerRepository;
import io.github.duhanguler.dltdeck.core.spi.BlastRadiusCoordinator;
import io.github.duhanguler.dltdeck.core.spi.DltDeckAlertNotifier;
import io.github.duhanguler.dltdeck.core.spi.DltDryRunHandler;
import io.github.duhanguler.dltdeck.core.spi.DltMessageRepository;
import io.github.duhanguler.dltdeck.core.spi.IdempotencyKeyStore;
import io.github.duhanguler.dltdeck.core.spi.ReplayPlanRepository;
import io.github.duhanguler.dltdeck.core.spi.ReplayRateLimitCoordinator;
import io.github.duhanguler.dltdeck.core.spi.SchemaRegistryInspector;
import io.github.duhanguler.dltdeck.core.spi.StripeLeaseStore;
import io.github.duhanguler.dltdeck.core.spi.TopicAccessPolicy;
import io.github.duhanguler.dltdeck.starter.alert.AsyncDeduplicatingAlertDispatcher;
import io.github.duhanguler.dltdeck.starter.config.DltDeckProperties;
import io.github.duhanguler.dltdeck.starter.kafka.DltBatchIngestionEngine;
import io.github.duhanguler.dltdeck.starter.kafka.DltDeckIdempotentReplayFilter;
import io.github.duhanguler.dltdeck.starter.kafka.DltDeckKafkaPropertiesResolver;
import io.github.duhanguler.dltdeck.starter.kafka.KeyStripedReplayExecutor;
import io.github.duhanguler.dltdeck.starter.kafka.SafeSpringHeaderExtractor;
import io.github.duhanguler.dltdeck.starter.kafka.TargetTopicValidator;
import io.github.duhanguler.dltdeck.starter.kafka.TieredDryRunService;
import io.github.duhanguler.dltdeck.starter.service.DltDeckControlPlaneService;
import jakarta.validation.Validator;
import java.time.Clock;
import java.util.List;
import java.util.Map;
import org.apache.kafka.clients.admin.AdminClient;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.boot.autoconfigure.AutoConfiguration;
import org.springframework.boot.autoconfigure.condition.ConditionalOnBean;
import org.springframework.boot.autoconfigure.condition.ConditionalOnClass;
import org.springframework.boot.autoconfigure.condition.ConditionalOnMissingBean;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.context.annotation.Bean;
import org.springframework.core.env.Environment;
import org.springframework.kafka.core.DefaultKafkaProducerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.core.ProducerFactory;
import tools.jackson.databind.json.JsonMapper;

/**
 * Isolated Kafka 4.4 beans qualified strictly under {@code @Qualifier("dltDeckInternal")}.
 * Never injects into or overrides the host application's {@link KafkaTemplate}, {@link ProducerFactory},
 * or {@code ConsumerFactory}.
 */
@AutoConfiguration(
        after = {DltDeckCoreAutoConfiguration.class, DltDeckJdbcStorageAutoConfiguration.class},
        afterName = "io.github.duhanguler.dltdeck.schemaregistry.autoconfigure.DltDeckSchemaRegistryAutoConfiguration")
@ConditionalOnProperty(prefix = "dlt.deck", name = "enabled", havingValue = "true", matchIfMissing = true)
@ConditionalOnClass(KafkaTemplate.class)
@ConditionalOnBean({DltMessageRepository.class, ReplayPlanRepository.class, StripeLeaseStore.class, AuditLedgerRepository.class})
public class DltDeckKafkaAutoConfiguration {

    @Bean
    @ConditionalOnMissingBean(DltDeckAlertNotifier.class)
    public DltDeckAlertNotifier dltDeckAlertNotifier(
            DltDeckProperties properties,
            PiiRedactor piiRedactor,
            @Qualifier("dltDeckInternal") JsonMapper jsonMapper,
            ObjectProvider<IdempotencyKeyStore> idempotencyKeyStoreProvider,
            @Qualifier("dltDeckInternal") Clock clock) {
        if (!properties.getAlerts().isEnabled()) {
            return DltDeckAlertNotifier.NO_OP;
        }
        return new AsyncDeduplicatingAlertDispatcher(
                properties, piiRedactor, jsonMapper, idempotencyKeyStoreProvider.getIfAvailable(), clock);
    }

    @Bean
    @ConditionalOnMissingBean(BlastRadiusCoordinator.class)
    public BlastRadiusCoordinator dltDeckInMemoryBlastRadiusCoordinator(
            @Qualifier("dltDeckInternal") Clock clock, DltDeckProperties properties) {
        var r = properties.getReplay();
        return new BlastRadiusGuard(
                clock,
                r.getBlastRadiusWindowSize(),
                r.getBlastRadiusMaxReDltRatio(),
                r.getBlastRadiusRetentionWindow());
    }

    @Bean(name = "dltDeckInternalAdminClient", destroyMethod = "close")
    @Qualifier("dltDeckInternal")
    @ConditionalOnMissingBean(name = "dltDeckInternalAdminClient")
    public AdminClient dltDeckInternalAdminClient(Environment env, DltDeckProperties properties) {
        Map<String, Object> props = DltDeckKafkaPropertiesResolver.buildAdminProps(env, properties);
        return AdminClient.create(props);
    }

    @Bean(name = "dltDeckInternalProducerFactory")
    @Qualifier("dltDeckInternal")
    @ConditionalOnMissingBean(name = "dltDeckInternalProducerFactory")
    public ProducerFactory<byte[], byte[]> dltDeckInternalProducerFactory(
            Environment env, DltDeckProperties properties) {
        Map<String, Object> props = DltDeckKafkaPropertiesResolver.buildProducerProps(env, properties);
        return new DefaultKafkaProducerFactory<>(props);
    }

    @Bean(name = "dltDeckInternalKafkaTemplate")
    @Qualifier("dltDeckInternal")
    @ConditionalOnMissingBean(name = "dltDeckInternalKafkaTemplate")
    public KafkaTemplate<byte[], byte[]> dltDeckInternalKafkaTemplate(
            @Qualifier("dltDeckInternal") ProducerFactory<byte[], byte[]> producerFactory) {
        return new KafkaTemplate<>(producerFactory);
    }

    @Bean
    @ConditionalOnMissingBean
    public SafeSpringHeaderExtractor dltDeckSafeSpringHeaderExtractor() {
        return new SafeSpringHeaderExtractor();
    }

    @Bean
    @ConditionalOnMissingBean
    public TargetTopicValidator dltDeckTargetTopicValidator(
            @Qualifier("dltDeckInternal") AdminClient adminClient, DltDeckProperties properties) {
        return new TargetTopicValidator(adminClient, properties.getReplay().isValidateTargetTopicExists());
    }

    @Bean
    @ConditionalOnMissingBean
    public DltBatchIngestionEngine dltDeckBatchIngestionEngine(
            Environment env,
            @Qualifier("dltDeckInternal") AdminClient adminClient,
            DltDeckProperties properties,
            SafeSpringHeaderExtractor headerExtractor,
            PayloadCodec payloadCodec,
            ExceptionFingerprinter fingerprinter,
            DltMessageRepository messageRepository,
            ReplayPlanRepository planRepository,
            StripeLeaseStore stripeLeaseStore,
            BlastRadiusCoordinator blastRadiusCoordinator,
            ObjectProvider<DltDeckAlertNotifier> alertNotifierProvider,
            @Qualifier("dltDeckInternal") Clock clock) {
        DltBatchIngestionEngine engine = new DltBatchIngestionEngine(
                DltDeckKafkaPropertiesResolver.buildConsumerProps(env, properties),
                adminClient,
                properties,
                headerExtractor,
                payloadCodec,
                fingerprinter,
                messageRepository,
                planRepository,
                stripeLeaseStore,
                blastRadiusCoordinator,
                clock);
        engine.setAlertNotifier(alertNotifierProvider.getIfAvailable(() -> DltDeckAlertNotifier.NO_OP));
        return engine;
    }

    @Bean
    @ConditionalOnMissingBean
    public KeyStripedReplayExecutor dltDeckKeyStripedReplayExecutor(
            @Qualifier("dltDeckInternal") KafkaTemplate<byte[], byte[]> kafkaTemplate,
            DltMessageRepository messageRepository,
            ReplayPlanRepository planRepository,
            StripeLeaseStore stripeLeaseStore,
            AuditLedgerRepository auditRepository,
            ReplayRateLimitCoordinator rateLimitCoordinator,
            TargetTopicValidator targetTopicValidator,
            JsonPayloadPatcher payloadPatcher,
            ReplayHeaderSanitizer headerSanitizer,
            MakerCheckerPolicy makerCheckerPolicy,
            BlastRadiusCoordinator blastRadiusCoordinator,
            AuditHashChain auditHashChain,
            DltDeckProperties properties,
            ObjectProvider<DltDeckAlertNotifier> alertNotifierProvider,
            @Qualifier("dltDeckInternal") Clock clock) {
        KeyStripedReplayExecutor executor = new KeyStripedReplayExecutor(
                kafkaTemplate,
                messageRepository,
                planRepository,
                stripeLeaseStore,
                auditRepository,
                rateLimitCoordinator,
                targetTopicValidator,
                payloadPatcher,
                headerSanitizer,
                makerCheckerPolicy,
                blastRadiusCoordinator,
                auditHashChain,
                properties,
                clock);
        executor.setAlertNotifier(alertNotifierProvider.getIfAvailable(() -> DltDeckAlertNotifier.NO_OP));
        return executor;
    }

    @Bean
    @ConditionalOnMissingBean
    public TieredDryRunService dltDeckTieredDryRunService(
            DltMessageRepository messageRepository,
            JsonPayloadPatcher payloadPatcher,
            PayloadCodec payloadCodec,
            @Qualifier("dltDeckInternal") JsonMapper jsonMapper,
            ObjectProvider<Validator> validatorProvider,
            ObjectProvider<DltDryRunHandler> handlerProvider,
            TargetTopicValidator targetTopicValidator,
            ReplayHeaderSanitizer headerSanitizer,
            @Qualifier("dltDeckInternal") KafkaTemplate<byte[], byte[]> kafkaTemplate,
            ObjectProvider<SchemaRegistryInspector> schemaInspectorProvider) {
        List<DltDryRunHandler> handlers = handlerProvider.orderedStream().toList();
        return new TieredDryRunService(
                messageRepository,
                payloadPatcher,
                payloadCodec,
                jsonMapper,
                validatorProvider.getIfAvailable(),
                handlers,
                targetTopicValidator,
                headerSanitizer,
                kafkaTemplate,
                schemaInspectorProvider.getIfAvailable(() -> SchemaRegistryInspector.NO_OP));
    }

    @Bean
    @ConditionalOnMissingBean
    public DltDeckIdempotentReplayFilter dltDeckIdempotentReplayFilter(
            ObjectProvider<IdempotencyKeyStore> keyStoreProvider) {
        IdempotencyKeyStore store = keyStoreProvider.getIfAvailable();
        return store != null
                ? new DltDeckIdempotentReplayFilter(store)
                : new DltDeckIdempotentReplayFilter();
    }

    @Bean
    @ConditionalOnMissingBean
    public DltDeckControlPlaneService dltDeckControlPlaneService(
            DltMessageRepository messageRepository,
            ReplayPlanRepository planRepository,
            StripeLeaseStore stripeLeaseStore,
            AuditLedgerRepository auditRepository,
            BlastRadiusCoordinator blastRadiusCoordinator,
            DltBatchIngestionEngine ingestionEngine,
            KeyStripedReplayExecutor replayExecutor,
            TieredDryRunService dryRunService,
            TargetTopicValidator targetTopicValidator,
            PayloadCodec payloadCodec,
            PiiRedactor piiRedactor,
            JsonPayloadPatcher payloadPatcher,
            MakerCheckerPolicy makerCheckerPolicy,
            DltDeckProperties properties,
            @Qualifier("dltDeckInternal") JsonMapper jsonMapper,
            @Qualifier("dltDeckInternal") Clock clock,
            ObjectProvider<TopicAccessPolicy> topicAccessPolicyProvider,
            ObjectProvider<SchemaRegistryInspector> schemaInspectorProvider,
            ObjectProvider<DltDeckAlertNotifier> alertNotifierProvider,
            AuditHashChain auditHashChain) {
        return new DltDeckControlPlaneService(
                messageRepository,
                planRepository,
                stripeLeaseStore,
                auditRepository,
                blastRadiusCoordinator,
                ingestionEngine,
                replayExecutor,
                dryRunService,
                targetTopicValidator,
                payloadCodec,
                piiRedactor,
                payloadPatcher,
                makerCheckerPolicy,
                properties,
                jsonMapper,
                clock,
                topicAccessPolicyProvider.getIfAvailable(() -> TopicAccessPolicy.ALLOW_ALL),
                schemaInspectorProvider.getIfAvailable(() -> SchemaRegistryInspector.NO_OP),
                alertNotifierProvider.getIfAvailable(() -> DltDeckAlertNotifier.NO_OP),
                auditHashChain);
    }
}
