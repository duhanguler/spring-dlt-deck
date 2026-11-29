package io.github.duhanguler.dltdeck.starter.service;

import io.github.duhanguler.dltdeck.core.codec.PayloadCodec;
import io.github.duhanguler.dltdeck.core.context.ActorContext;
import io.github.duhanguler.dltdeck.core.context.ActorRole;
import io.github.duhanguler.dltdeck.core.exception.ForbiddenActionException;
import io.github.duhanguler.dltdeck.core.exception.NotFoundException;
import io.github.duhanguler.dltdeck.core.exception.PlanConflictException;
import io.github.duhanguler.dltdeck.core.exception.ValidationDomainException;
import io.github.duhanguler.dltdeck.core.masking.CsvExportSanitizer;
import io.github.duhanguler.dltdeck.core.masking.PiiRedactor;
import io.github.duhanguler.dltdeck.core.model.AuditChainVerification;
import io.github.duhanguler.dltdeck.core.model.AuditEntry;
import io.github.duhanguler.dltdeck.core.model.DltAlertEvent;
import io.github.duhanguler.dltdeck.core.model.DltMessageDetail;
import io.github.duhanguler.dltdeck.core.model.DltMessageSummary;
import io.github.duhanguler.dltdeck.core.model.DryRunOutcome;
import io.github.duhanguler.dltdeck.core.model.DryRunTier;
import io.github.duhanguler.dltdeck.core.model.FingerprintCluster;
import io.github.duhanguler.dltdeck.core.model.KeysetPage;
import io.github.duhanguler.dltdeck.core.model.MessageAggregateStats;
import io.github.duhanguler.dltdeck.core.model.MessageSearchCriteria;
import io.github.duhanguler.dltdeck.core.model.MessageStatus;
import io.github.duhanguler.dltdeck.core.model.ReplayOrderingMode;
import io.github.duhanguler.dltdeck.core.model.ReplayPlan;
import io.github.duhanguler.dltdeck.core.model.ReplayPlanStatus;
import io.github.duhanguler.dltdeck.core.model.SchemaInspectionResult;
import io.github.duhanguler.dltdeck.core.patch.JsonPayloadPatcher;
import io.github.duhanguler.dltdeck.core.policy.AuditHashChain;
import io.github.duhanguler.dltdeck.core.policy.MakerCheckerPolicy;
import io.github.duhanguler.dltdeck.core.policy.RuleBasedTopicAccessPolicy;
import io.github.duhanguler.dltdeck.core.spi.AuditLedgerRepository;
import io.github.duhanguler.dltdeck.core.spi.BlastRadiusCoordinator;
import io.github.duhanguler.dltdeck.core.spi.DltDeckAlertNotifier;
import io.github.duhanguler.dltdeck.core.spi.DltMessageRepository;
import io.github.duhanguler.dltdeck.core.spi.ReplayPlanRepository;
import io.github.duhanguler.dltdeck.core.spi.SchemaRegistryInspector;
import io.github.duhanguler.dltdeck.core.spi.StripeLeaseStore;
import io.github.duhanguler.dltdeck.core.spi.TopicAccessPolicy;
import io.github.duhanguler.dltdeck.core.spi.TopicAccessPolicy.TopicPermission;
import io.github.duhanguler.dltdeck.starter.alert.AsyncDeduplicatingAlertDispatcher;
import io.github.duhanguler.dltdeck.starter.config.DltDeckProperties;
import io.github.duhanguler.dltdeck.starter.kafka.DltBatchIngestionEngine;
import io.github.duhanguler.dltdeck.starter.kafka.KeyStripedReplayExecutor;
import io.github.duhanguler.dltdeck.starter.kafka.TargetTopicValidator;
import io.github.duhanguler.dltdeck.starter.kafka.TieredDryRunService;
import java.nio.charset.StandardCharsets;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import org.jspecify.annotations.Nullable;
import org.springframework.beans.factory.DisposableBean;
import tools.jackson.core.JacksonException;
import tools.jackson.databind.json.JsonMapper;

/**
 * Unified governance, triage, dry-run, four-eyes approval, progressive canary replay,
 * Merkle-audited bulk action, topic-scoped RBAC, Schema Registry inspection, and audit service.
 */
public final class DltDeckControlPlaneService implements DisposableBean {

    private static final Duration DISTINCT_TOPICS_CACHE_TTL = Duration.ofSeconds(5);
    private static final int MAX_BULK_DISCARD = 500;
    private static final int MAX_BULK_RESOLVE = 200;
    private static final int MAX_CANARY_SOAK_SECONDS = 86_400;

    private static final Set<MessageStatus> BULK_DISCARD_FROM = Set.of(
            MessageStatus.NEW,
            MessageStatus.FAILED_PUBLISH,
            MessageStatus.QUARANTINED,
            MessageStatus.BLOCKED_BY_PRIOR_KEY_FAILURE);
    private static final Set<MessageStatus> BULK_RESOLVE_FROM = Set.of(
            MessageStatus.INDETERMINATE,
            MessageStatus.BLOCKED_BY_PRIOR_KEY_FAILURE,
            MessageStatus.QUARANTINED);

    private final DltMessageRepository messageRepository;
    private final ReplayPlanRepository planRepository;
    private final StripeLeaseStore stripeLeaseStore;
    private final AuditLedgerRepository auditRepository;
    private final BlastRadiusCoordinator blastRadiusCoordinator;
    private final DltBatchIngestionEngine ingestionEngine;
    private final KeyStripedReplayExecutor replayExecutor;
    private final TieredDryRunService dryRunService;
    private final TargetTopicValidator targetTopicValidator;
    private final PayloadCodec payloadCodec;
    private final PiiRedactor piiRedactor;
    private final JsonPayloadPatcher payloadPatcher;
    private final MakerCheckerPolicy makerCheckerPolicy;
    private final DltDeckProperties properties;
    private final JsonMapper jsonMapper;
    private final Clock clock;
    private final TopicAccessPolicy topicAccessPolicy;
    private final SchemaRegistryInspector schemaRegistryInspector;
    private final DltDeckAlertNotifier alertNotifier;
    private final AuditHashChain auditHashChain;

    private final ExecutorService asyncPlanRunner = Executors.newVirtualThreadPerTaskExecutor();
    private final AtomicReference<@Nullable CachedDbOverview> overviewCache = new AtomicReference<>();
    private final AtomicReference<@Nullable CachedTopics> topicsCache = new AtomicReference<>();
    private volatile @Nullable Runnable onStateChanged;

    public DltDeckControlPlaneService(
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
            JsonMapper jsonMapper,
            Clock clock) {
        this(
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
                TopicAccessPolicy.ALLOW_ALL,
                SchemaRegistryInspector.NO_OP,
                DltDeckAlertNotifier.NO_OP,
                new AuditHashChain());
    }

    public DltDeckControlPlaneService(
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
            JsonMapper jsonMapper,
            Clock clock,
            @Nullable TopicAccessPolicy topicAccessPolicy,
            @Nullable SchemaRegistryInspector schemaRegistryInspector,
            @Nullable DltDeckAlertNotifier alertNotifier,
            @Nullable AuditHashChain auditHashChain) {
        this.messageRepository = messageRepository;
        this.planRepository = planRepository;
        this.stripeLeaseStore = stripeLeaseStore;
        this.auditRepository = auditRepository;
        this.blastRadiusCoordinator = blastRadiusCoordinator;
        this.ingestionEngine = ingestionEngine;
        this.replayExecutor = replayExecutor;
        this.dryRunService = dryRunService;
        this.targetTopicValidator = targetTopicValidator;
        this.payloadCodec = payloadCodec;
        this.piiRedactor = piiRedactor;
        this.payloadPatcher = payloadPatcher;
        this.makerCheckerPolicy = makerCheckerPolicy;
        this.properties = properties;
        this.jsonMapper = jsonMapper;
        this.clock = clock;
        this.topicAccessPolicy = topicAccessPolicy == null ? TopicAccessPolicy.ALLOW_ALL : topicAccessPolicy;
        this.schemaRegistryInspector =
                schemaRegistryInspector == null ? SchemaRegistryInspector.NO_OP : schemaRegistryInspector;
        this.alertNotifier = alertNotifier == null ? DltDeckAlertNotifier.NO_OP : alertNotifier;
        this.auditHashChain = auditHashChain == null ? new AuditHashChain() : auditHashChain;
    }

    public void setOnStateChanged(@Nullable Runnable onStateChanged) {
        this.onStateChanged = onStateChanged;
    }

    public boolean isTopicRbacRestricted() {
        return topicAccessPolicy.isRestricted();
    }

    public void invalidateOverviewCache() {
        overviewCache.set(null);
        topicsCache.set(null);
    }

    @Override
    public void destroy() {
        asyncPlanRunner.shutdown();
        try {
            if (!asyncPlanRunner.awaitTermination(10, TimeUnit.SECONDS)) {
                asyncPlanRunner.shutdownNow();
            }
        } catch (InterruptedException ex) {
            asyncPlanRunner.shutdownNow();
            Thread.currentThread().interrupt();
        }
    }

    public OverviewSnapshot overview() {
        Instant now = Instant.now(clock);
        ActorContext actor = ActorContext.currentOrSystem();
        if (!isUnrestrictedActor(actor)) {
            Set<String> allowedTopics = resolveAllowedReadableTopics(actor);
            Set<String> safeAllowed = allowedTopics == null ? Set.of() : allowedTopics;
            MessageAggregateStats stats = messageRepository.aggregateStatsForTopics(safeAllowed);
            Map<ReplayPlanStatus, Long> planCounts = planRepository.countByStatusForTopics(safeAllowed);
            return buildScopedOverview(actor, stats, planCounts, safeAllowed, now);
        }
        CachedDbOverview fresh = fetchDbOverview(now);
        overviewCache.set(fresh);
        return buildOverview(actor, fresh, now);
    }

    /**
     * Lock-free global cached overview for high-frequency Prometheus scrapes, Actuator health checks,
     * and unrestricted SSE heartbeats. Refreshes at most once per {@code dlt.deck.ui.metrics-cache-ttl}.
     */
    public OverviewSnapshot cachedOverview() {
        Instant now = Instant.now(clock);
        Duration ttl = properties.getUi().getMetricsCacheTtl();
        CachedDbOverview cached = overviewCache.get();
        if (cached == null
                || ttl.isZero()
                || ttl.isNegative()
                || Duration.between(cached.fetchedAt(), now).compareTo(ttl) >= 0) {
            CachedDbOverview refreshed = fetchDbOverview(now);
            overviewCache.set(refreshed);
            cached = refreshed;
        }
        return buildOverview(ActorContext.SYSTEM_ACTOR, cached, now);
    }

    private CachedDbOverview fetchDbOverview(Instant now) {
        MessageAggregateStats stats = messageRepository.aggregateStats();
        Map<ReplayPlanStatus, Long> planCounts = planRepository.countByStatus();
        return new CachedDbOverview(stats, planCounts, now);
    }

    private OverviewSnapshot buildOverview(ActorContext actor, CachedDbOverview db, Instant now) {
        MessageAggregateStats stats = db.stats();
        Map<ReplayPlanStatus, Long> planCounts = db.planCounts();
        long pendingApprovals = planCounts.getOrDefault(ReplayPlanStatus.PENDING_APPROVAL, 0L);
        long pausedPlans = planCounts.getOrDefault(ReplayPlanStatus.PAUSED, 0L);
        long pausedBlastRadius = planCounts.getOrDefault(ReplayPlanStatus.PAUSED_BLAST_RADIUS, 0L);
        return new OverviewSnapshot(
                properties.getPodId(),
                actor.actorId(),
                actor.role().name(),
                ingestionEngine.isRunning(),
                ingestionEngine.totalIngestionLag(),
                ingestionEngine.ingestionLagByTopic(),
                ingestionEngine.subscribedTopics(),
                stats.distinctClusterCount(),
                stats.totalMessages(),
                stats.actionableMessages(),
                stats.indeterminateCount(),
                stats.blockedHolCount(),
                stats.quarantinedCount(),
                pendingApprovals,
                pausedPlans,
                pausedBlastRadius,
                stats.oldestUnprocessedAgeSeconds(now),
                ingestionEngine.consecutiveErrors(),
                now,
                actor.groups(),
                topicAccessPolicy.isRestricted(),
                isAlertingActive());
    }

    private OverviewSnapshot buildScopedOverview(
            ActorContext actor,
            MessageAggregateStats stats,
            Map<ReplayPlanStatus, Long> planCounts,
            Set<String> allowedTopics,
            Instant now) {
        Map<String, Long> scopedLag = new LinkedHashMap<>();
        long totalLag = 0L;
        for (Map.Entry<String, Long> entry : ingestionEngine.ingestionLagByTopic().entrySet()) {
            if (allowedTopics.contains(entry.getKey())) {
                scopedLag.put(entry.getKey(), entry.getValue());
                totalLag += entry.getValue();
            }
        }
        Set<String> scopedSubscribed = new LinkedHashSet<>();
        for (String topic : ingestionEngine.subscribedTopics()) {
            if (allowedTopics.contains(topic)) {
                scopedSubscribed.add(topic);
            }
        }
        return new OverviewSnapshot(
                properties.getPodId(),
                actor.actorId(),
                actor.role().name(),
                ingestionEngine.isRunning(),
                totalLag,
                Map.copyOf(scopedLag),
                Set.copyOf(scopedSubscribed),
                stats.distinctClusterCount(),
                stats.totalMessages(),
                stats.actionableMessages(),
                stats.indeterminateCount(),
                stats.blockedHolCount(),
                stats.quarantinedCount(),
                planCounts.getOrDefault(ReplayPlanStatus.PENDING_APPROVAL, 0L),
                planCounts.getOrDefault(ReplayPlanStatus.PAUSED, 0L),
                planCounts.getOrDefault(ReplayPlanStatus.PAUSED_BLAST_RADIUS, 0L),
                stats.oldestUnprocessedAgeSeconds(now),
                ingestionEngine.consecutiveErrors(),
                now,
                actor.groups(),
                topicAccessPolicy.isRestricted(),
                isAlertingActive());
    }

    public List<FingerprintCluster> listClusters(@Nullable String dltTopic, int limit) {
        ActorContext actor = ActorContext.currentOrSystem();
        if (dltTopic != null && !dltTopic.isBlank() && !isUnrestrictedActor(actor)) {
            requireTopicPermission(actor, dltTopic.trim(), TopicPermission.READ);
        }
        Set<String> allowedTopics = resolveAllowedReadableTopics(actor);
        return messageRepository.listClusters(dltTopic, allowedTopics, limit).stream()
                .map(c -> new FingerprintCluster(
                        c.fingerprint(),
                        c.exceptionFqcn(),
                        c.rootCauseFqcn(),
                        c.sampleMessage() == null ? null : piiRedactor.redactText(c.sampleMessage()),
                        c.canonicalStacktrace() == null ? null : piiRedactor.redactText(c.canonicalStacktrace()),
                        c.failureCategory(),
                        c.recommendation(),
                        c.firstSeenAt(),
                        c.lastSeenAt(),
                        c.totalCount(),
                        c.newCount()))
                .toList();
    }

    public KeysetPage<DltMessageSummary> listMessages(
            @Nullable String dltTopic,
            @Nullable String fingerprint,
            @Nullable MessageStatus status,
            @Nullable String cursor,
            int limit) {
        return searchMessages(
                new MessageSearchCriteria(dltTopic, fingerprint, status, null, null, null, null, null, null, null),
                cursor,
                limit);
    }

    public KeysetPage<DltMessageSummary> searchMessages(
            MessageSearchCriteria criteria, @Nullable String cursor, int limit) {
        ActorContext actor = ActorContext.currentOrSystem();
        if (criteria.dltTopic() != null && !criteria.dltTopic().isBlank() && !isUnrestrictedActor(actor)) {
            requireTopicPermission(actor, criteria.dltTopic().trim(), TopicPermission.READ);
        }
        Set<String> allowedTopics = resolveAllowedReadableTopics(actor);
        return messageRepository.searchMessages(criteria, allowedTopics, cursor, limit);
    }

    public InspectedMessage inspectMessage(UUID messageId, boolean unmaskPii) {
        ActorContext actor = ActorContext.currentOrSystem();
        if (unmaskPii && !actor.role().canUnmaskPii()) {
            throw new ForbiddenActionException(
                    "UNMASK_FORBIDDEN", "Only APPROVER actors may unmask PII on DLT records");
        }
        DltMessageDetail detail = messageRepository
                .findDetailById(messageId)
                .orElseThrow(() -> new NotFoundException("MESSAGE_NOT_FOUND", "Message not found: " + messageId));

        String dltTopic = detail.summary().dltTopic();
        requireTopicPermission(actor, dltTopic, TopicPermission.READ);
        if (unmaskPii) {
            requireTopicPermission(actor, dltTopic, TopicPermission.UNMASK_PII);
        }

        PayloadCodec.DecodedPayload decoded = payloadCodec.decode(detail.payload(), detail.headers(), false);
        SchemaInspectionResult rawSchema = schemaRegistryInspector
                .inspect(detail.payload(), detail.headers(), detail.summary().originalTopic())
                .orElse(null);
        SchemaInspectionResult displaySchema = redactSchemaInspectionIfNeeded(rawSchema, unmaskPii);

        String keyDisplay = detail.messageKey() == null
                ? null
                : new String(detail.messageKey(), StandardCharsets.UTF_8);

        String displayPayload;
        Map<String, String> displayHeaders;
        String displayKey;
        if (unmaskPii) {
            displayPayload = decoded.displayPreview();
            displayHeaders = detail.headers();
            displayKey = keyDisplay;
            audit("UNMASK_PII", "MESSAGE", messageId.toString(), Map.of("dltTopic", dltTopic), dltTopic);
        } else {
            displayPayload = piiRedactor.redactText(decoded.displayPreview());
            displayHeaders = piiRedactor.redactHeaders(detail.headers());
            displayKey = keyDisplay == null ? null : piiRedactor.redactText(keyDisplay);
        }

        return new InspectedMessage(
                detail.summary(),
                detail.cluster().exceptionFqcn(),
                detail.cluster().rootCauseFqcn(),
                detail.cluster().sampleMessage() == null
                        ? null
                        : (unmaskPii
                                ? detail.cluster().sampleMessage()
                                : piiRedactor.redactText(detail.cluster().sampleMessage())),
                detail.cluster().canonicalStacktrace() == null
                        ? null
                        : (unmaskPii
                                ? detail.cluster().canonicalStacktrace()
                                : piiRedactor.redactText(detail.cluster().canonicalStacktrace())),
                detail.cluster().recommendation(),
                decoded.format(),
                decoded.patchable(),
                decoded.schemaId(),
                displayKey,
                displayPayload,
                displayHeaders,
                detail.cloudEventType(),
                detail.cloudEventId(),
                detail.cloudEventSource(),
                !unmaskPii,
                displaySchema);
    }

    public JsonPayloadPatcher.PatchResult previewPatch(UUID messageId, String mergePatchJson) {
        requireOperator();
        ActorContext actor = ActorContext.currentOrSystem();
        DltMessageDetail detail = messageRepository
                .findDetailById(messageId)
                .orElseThrow(() -> new NotFoundException("MESSAGE_NOT_FOUND", "Message not found: " + messageId));
        requireTopicPermission(actor, detail.summary().dltTopic(), TopicPermission.OPERATE);
        return payloadPatcher.applyMergePatch(detail.summary().payloadFormat(), detail.payload(), mergePatchJson);
    }

    public DryRunOutcome dryRun(
            UUID messageId, DryRunTier tier, @Nullable String targetTopic, @Nullable String mergePatchJson) {
        ActorContext actor = ActorContext.currentOrSystem();
        if (tier == DryRunTier.TIER_3_CANARY) {
            requireOperator();
        }
        DltMessageDetail detail = messageRepository
                .findDetailById(messageId)
                .orElseThrow(() -> new NotFoundException("MESSAGE_NOT_FOUND", "Message not found: " + messageId));
        String dltTopic = detail.summary().dltTopic();
        requireTopicPermission(
                actor, dltTopic, tier == DryRunTier.TIER_3_CANARY ? TopicPermission.OPERATE : TopicPermission.READ);
        if (tier == DryRunTier.TIER_3_CANARY && targetTopic != null && !targetTopic.isBlank()) {
            requireTopicPermission(actor, targetTopic.trim(), TopicPermission.REPLAY_TARGET);
        }

        DryRunOutcome outcome = dryRunService.executeDryRun(messageId, tier, targetTopic, mergePatchJson, null);
        audit(
                "DRY_RUN_" + tier.name(),
                "MESSAGE",
                messageId.toString(),
                Map.of("passed", outcome.passed(), "summary", outcome.summary()),
                dltTopic);
        return outcome;
    }

    public ReplayPlan draftReplayPlan(DraftPlanRequest request) {
        ActorContext actor = ActorContext.currentOrSystem();
        if (!actor.role().canOperate() && actor.role() != ActorRole.MCP_AGENT) {
            throw new ForbiddenActionException(
                    "DRAFT_FORBIDDEN", "Actor role " + actor.role() + " cannot draft replay plans");
        }
        if (request.name() == null || request.name().isBlank()) {
            throw new ValidationDomainException("INVALID_PLAN_NAME", "Replay plan name must not be blank");
        }
        if (request.targetTopic() == null || request.targetTopic().isBlank()) {
            throw new ValidationDomainException("INVALID_TARGET_TOPIC", "Replay targetTopic must not be blank");
        }
        String trimmedTargetTopic = request.targetTopic().trim();
        targetTopicValidator.validateReplayTarget(trimmedTargetTopic);

        // Enforce Topic RBAC fail-closed on both source DLT topic (including DB-resolved targetMessageId) and replay target topic
        UUID targetMessageId = request.targetMessageId();
        String effectiveDltTopicFilter =
                request.dltTopicFilter() == null || request.dltTopicFilter().isBlank()
                        ? null
                        : request.dltTopicFilter().trim();

        if (targetMessageId != null) {
            DltMessageDetail targetMsg = messageRepository
                    .findDetailById(targetMessageId)
                    .orElseThrow(() -> new NotFoundException(
                            "MESSAGE_NOT_FOUND", "Target message not found: " + targetMessageId));
            String actualTopic = targetMsg.summary().dltTopic();
            if (effectiveDltTopicFilter != null && !effectiveDltTopicFilter.equals(actualTopic)) {
                throw new ValidationDomainException(
                        "TARGET_MESSAGE_TOPIC_MISMATCH",
                        "targetMessageId belongs to topic '" + actualTopic + "' which does not match dltTopicFilter '"
                                + effectiveDltTopicFilter + "'");
            }
            requireTopicPermission(actor, actualTopic, TopicPermission.OPERATE);
            effectiveDltTopicFilter = actualTopic;
        } else if (!isUnrestrictedActor(actor)) {
            if (effectiveDltTopicFilter == null) {
                throw new ForbiddenActionException(
                        "TOPIC_FILTER_REQUIRED_FOR_SCOPED_ACTOR",
                        "Topic-scoped actors must specify an explicit dltTopicFilter when drafting a replay plan");
            }
            requireTopicPermission(actor, effectiveDltTopicFilter, TopicPermission.OPERATE);
        } else if (effectiveDltTopicFilter != null) {
            requireTopicPermission(actor, effectiveDltTopicFilter, TopicPermission.OPERATE);
        }
        requireTopicPermission(actor, trimmedTargetTopic, TopicPermission.REPLAY_TARGET);

        int rateLimit = request.rateLimitPerSec() != null && request.rateLimitPerSec() > 0
                ? request.rateLimitPerSec()
                : properties.getReplay().getDefaultRateLimitPerSec();
        int maxRecords = request.maxRecords() != null && request.maxRecords() > 0
                ? request.maxRecords()
                : properties.getReplay().getDefaultMaxRecords();
        ReplayOrderingMode orderingMode = request.orderingMode() != null
                ? request.orderingMode()
                : ReplayOrderingMode.PRESERVE_KEY_ORDER;
        int stripeCount = Math.max(1, properties.getReplay().getStripeCount());

        int canaryCount = request.canaryCount() == null ? 0 : request.canaryCount();
        int canarySoakSeconds = request.canarySoakSeconds() == null ? 0 : request.canarySoakSeconds();
        int canaryMaxFailures = request.canaryMaxFailures() == null ? 0 : request.canaryMaxFailures();
        if (canaryCount < 0 || canarySoakSeconds < 0 || canaryMaxFailures < 0) {
            throw new ValidationDomainException(
                    "INVALID_CANARY_CONFIG", "Canary count, soak seconds, and max failures must be >= 0");
        }
        if (canarySoakSeconds > MAX_CANARY_SOAK_SECONDS) {
            throw new ValidationDomainException(
                    "INVALID_CANARY_CONFIG", "canarySoakSeconds must not exceed " + MAX_CANARY_SOAK_SECONDS);
        }
        if (canaryCount == 0 && (canarySoakSeconds > 0 || canaryMaxFailures > 0)) {
            throw new ValidationDomainException(
                    "INVALID_CANARY_CONFIG", "canaryCount must be > 0 when canarySoakSeconds or canaryMaxFailures is set");
        }

        if (request.payloadPatchJson() != null && !request.payloadPatchJson().isBlank()) {
            try {
                jsonMapper.readTree(request.payloadPatchJson());
            } catch (JacksonException ex) {
                throw new ValidationDomainException("INVALID_PATCH_JSON", "Invalid RFC 7396 merge patch JSON", ex);
            }
        }

        String keyFingerprintFilter = resolveKeyFingerprintFilter(request);
        int snapshotCount = messageRepository.countEligibleForPlan(
                effectiveDltTopicFilter,
                request.fingerprintFilter(),
                targetMessageId,
                keyFingerprintFilter,
                maxRecords);
        String specHash = makerCheckerPolicy.computePlanSpecHash(
                request.name().trim(),
                request.fingerprintFilter(),
                effectiveDltTopicFilter,
                trimmedTargetTopic,
                orderingMode,
                request.payloadPatchJson(),
                rateLimit,
                maxRecords,
                snapshotCount,
                targetMessageId,
                keyFingerprintFilter,
                canaryCount,
                canarySoakSeconds,
                canaryMaxFailures);

        boolean requiresApproval = properties.getReplay().isRequireFourEyesApproval()
                || actor.role() == ActorRole.MCP_AGENT;
        ReplayPlanStatus initialStatus =
                requiresApproval ? ReplayPlanStatus.PENDING_APPROVAL : ReplayPlanStatus.APPROVED;

        UUID planId = UUID.randomUUID();
        Instant now = Instant.now(clock);
        int canaryTargetClaimed = canaryCount > 0 ? Math.min(canaryCount, maxRecords) : 0;
        ReplayPlan plan = new ReplayPlan(
                planId,
                request.name().trim(),
                request.fingerprintFilter(),
                effectiveDltTopicFilter,
                trimmedTargetTopic,
                orderingMode,
                request.payloadPatchJson(),
                rateLimit,
                maxRecords,
                snapshotCount,
                specHash,
                initialStatus,
                requiresApproval,
                actor.actorId(),
                requiresApproval ? null : actor.actorId(),
                null,
                0,
                0,
                0,
                0,
                0,
                0,
                now,
                requiresApproval ? null : now,
                null,
                stripeCount,
                targetMessageId,
                keyFingerprintFilter,
                canaryCount,
                canarySoakSeconds,
                canaryMaxFailures,
                null,
                0,
                canaryTargetClaimed,
                false);
        planRepository.save(plan);

        Map<String, Object> auditDetails = new LinkedHashMap<>();
        auditDetails.put("targetTopic", plan.targetTopic());
        auditDetails.put("orderingMode", plan.orderingMode().name());
        auditDetails.put("snapshotCount", snapshotCount);
        auditDetails.put("planSpecHash", specHash);
        auditDetails.put("requiresApproval", requiresApproval);
        auditDetails.put("stripeCount", stripeCount);
        if (targetMessageId != null) {
            auditDetails.put("targetMessageId", targetMessageId.toString());
        }
        if (keyFingerprintFilter != null) {
            auditDetails.put("keyFingerprintFilter", keyFingerprintFilter);
        }
        if (canaryCount > 0) {
            auditDetails.put("canaryCount", canaryCount);
            auditDetails.put("canarySoakSeconds", canarySoakSeconds);
            auditDetails.put("canaryMaxFailures", canaryMaxFailures);
        }
        audit("DRAFT_REPLAY_PLAN", "REPLAY_PLAN", planId.toString(), auditDetails, effectiveDltTopicFilter);
        if (requiresApproval) {
            emitAlert(new DltAlertEvent(
                    UUID.randomUUID(),
                    DltAlertEvent.AlertType.PLAN_PENDING_APPROVAL,
                    DltAlertEvent.AlertSeverity.INFO,
                    "plan-pending:" + planId,
                    "Replay plan '" + plan.name() + "' awaiting four-eyes approval",
                    "Actor '" + actor.actorId() + "' drafted plan targeting '" + plan.targetTopic()
                            + "' (snapshotCount=" + snapshotCount + ", canaryCount=" + canaryCount + ").",
                    effectiveDltTopicFilter,
                    planId,
                    Map.of(
                            "planName", plan.name(),
                            "createdBy", actor.actorId(),
                            "targetTopic", plan.targetTopic(),
                            "snapshotCount", Integer.toString(snapshotCount)),
                    now));
        }
        invalidateAndNotify();
        return plan;
    }

    public ReplayPlan approveReplayPlan(UUID planId, @Nullable String expectedSpecHash, boolean executeAsync) {
        ActorContext approver = ActorContext.currentOrSystem();
        ReplayPlan plan = planRepository
                .findById(planId)
                .orElseThrow(() -> new NotFoundException("PLAN_NOT_FOUND", "Replay plan not found: " + planId));
        requirePlanTopicPermission(approver, plan, TopicPermission.APPROVE);

        makerCheckerPolicy.verifyApprovalAllowed(plan, approver, expectedSpecHash);
        boolean approved = planRepository.approve(planId, approver.actorId(), Instant.now(clock));
        if (!approved) {
            throw new PlanConflictException("PLAN_APPROVAL_RACE", "Replay plan state changed concurrently");
        }

        audit(
                "APPROVE_REPLAY_PLAN",
                "REPLAY_PLAN",
                planId.toString(),
                Map.of("planSpecHash", plan.planSpecHash(), "createdBy", plan.createdBy()),
                plan.dltTopicFilter());
        invalidateAndNotify();

        ReplayPlan updated = planRepository.findById(planId).orElseThrow();
        if (executeAsync) {
            var _ = asyncPlanRunner.submit(() -> replayExecutor.executePlan(planId, properties.getPodId()));
            return updated;
        }
        return replayExecutor.executePlan(planId, properties.getPodId());
    }

    public ReplayPlan rejectReplayPlan(UUID planId, String reason) {
        ActorContext approver = ActorContext.currentOrSystem();
        if (!approver.role().canApprove()) {
            throw new ForbiddenActionException("APPROVER_ROLE_REQUIRED", "Only APPROVER actors can reject replay plans");
        }
        ReplayPlan plan = planRepository
                .findById(planId)
                .orElseThrow(() -> new NotFoundException("PLAN_NOT_FOUND", "Replay plan not found: " + planId));
        requirePlanTopicPermission(approver, plan, TopicPermission.APPROVE);

        if (!planRepository.reject(planId, approver.actorId(), reason, Instant.now(clock))) {
            throw new PlanConflictException("PLAN_NOT_PENDING_APPROVAL", "Plan is not pending approval: " + plan.status());
        }
        audit("REJECT_REPLAY_PLAN", "REPLAY_PLAN", planId.toString(), Map.of("reason", reason), plan.dltTopicFilter());
        invalidateAndNotify();
        return planRepository.findById(planId).orElseThrow();
    }

    public ReplayPlan pauseReplayPlan(UUID planId, String reason) {
        requireOperator();
        ActorContext actor = ActorContext.currentOrSystem();
        ReplayPlan plan = planRepository
                .findById(planId)
                .orElseThrow(() -> new NotFoundException("PLAN_NOT_FOUND", "Replay plan not found: " + planId));
        requirePlanTopicPermission(actor, plan, TopicPermission.OPERATE);
        if (!plan.status().isPausable()) {
            throw new PlanConflictException(
                    "PLAN_NOT_PAUSABLE",
                    "Replay plan " + planId + " is in status " + plan.status() + " and cannot be paused");
        }
        stripeLeaseStore.pauseAllStripes(planId);
        if (!planRepository.updateStatus(planId, plan.status(), ReplayPlanStatus.PAUSED, null)) {
            throw new PlanConflictException("PLAN_PAUSE_RACE", "Replay plan state changed concurrently");
        }
        audit(
                "PAUSE_REPLAY_PLAN",
                "REPLAY_PLAN",
                planId.toString(),
                Map.of("previousStatus", plan.status().name(), "reason", reason),
                plan.dltTopicFilter());
        invalidateAndNotify();
        return planRepository.findById(planId).orElseThrow();
    }

    public ReplayPlan resumeReplayPlan(
            UUID planId,
            @Nullable String expectedSpecHash,
            @Nullable String justification,
            boolean executeAsync) {
        return resumeReplayPlan(planId, expectedSpecHash, justification, executeAsync, false);
    }

    public ReplayPlan resumeReplayPlan(
            UUID planId,
            @Nullable String expectedSpecHash,
            @Nullable String justification,
            boolean executeAsync,
            boolean skipCanary) {
        ActorContext actor = ActorContext.currentOrSystem();
        ReplayPlan plan = planRepository
                .findById(planId)
                .orElseThrow(() -> new NotFoundException("PLAN_NOT_FOUND", "Replay plan not found: " + planId));
        ReplayPlanStatus previousStatus = plan.status();
        if (!previousStatus.isResumable()) {
            throw new PlanConflictException(
                    "PLAN_NOT_RESUMABLE",
                    "Replay plan " + planId + " is in status " + previousStatus + " and cannot be resumed");
        }
        boolean requiresApprover = previousStatus == ReplayPlanStatus.PAUSED_BLAST_RADIUS || skipCanary;
        if (requiresApprover) {
            if (!actor.role().canApprove()) {
                throw new ForbiddenActionException(
                        "APPROVER_ROLE_REQUIRED",
                        "Resuming a PAUSED_BLAST_RADIUS plan or skipping canary requires APPROVER role");
            }
            if (justification == null || justification.isBlank()) {
                throw new ValidationDomainException(
                        "JUSTIFICATION_REQUIRED",
                        "A non-blank justification is required when resuming from PAUSED_BLAST_RADIUS or with skipCanary=true");
            }
            requirePlanTopicPermission(actor, plan, TopicPermission.APPROVE);
        } else {
            requireOperator();
            requirePlanTopicPermission(actor, plan, TopicPermission.OPERATE);
        }

        makerCheckerPolicy.verifyPlanSpecIntegrity(plan, expectedSpecHash);
        if (plan.requiresApproval() && (plan.approvedBy() == null || plan.approvedBy().isBlank())) {
            throw new ForbiddenActionException(
                    "APPROVAL_REQUIRED", "Replay plan " + planId + " requires independent approval before resuming");
        }

        if (previousStatus == ReplayPlanStatus.PAUSED_BLAST_RADIUS) {
            blastRadiusCoordinator.reset(planId);
        }

        boolean rerunCanary = plan.hasCanaryStage() && !plan.canaryPassed() && !skipCanary;
        ReplayPlanStatus targetStatus = rerunCanary ? ReplayPlanStatus.CANARY_RUNNING : ReplayPlanStatus.RUNNING;
        boolean markCanaryPassed = skipCanary && plan.hasCanaryStage();

        if (!plan.canaryPassed() && plan.hasCanaryStage()) {
            // Reset all stripes (including those completed under the previous canary cap) so no partition is skipped
            stripeLeaseStore.resetAllStripesToPending(planId);
        } else {
            stripeLeaseStore.resumePausedStripes(planId);
        }
        if (!planRepository.resumeToStatus(planId, previousStatus, targetStatus, markCanaryPassed)) {
            throw new PlanConflictException("PLAN_RESUME_RACE", "Replay plan state changed concurrently");
        }

        String action = previousStatus == ReplayPlanStatus.PAUSED_BLAST_RADIUS
                ? "RESUME_BLAST_RADIUS_PLAN"
                : "RESUME_REPLAY_PLAN";
        audit(
                action,
                "REPLAY_PLAN",
                planId.toString(),
                Map.of(
                        "previousStatus", previousStatus.name(),
                        "targetStatus", targetStatus.name(),
                        "skipCanary", skipCanary,
                        "planSpecHash", plan.planSpecHash(),
                        "justification", justification == null ? "" : justification),
                plan.dltTopicFilter());
        invalidateAndNotify();

        ReplayPlan updated = planRepository.findById(planId).orElseThrow();
        if (executeAsync) {
            var _ = asyncPlanRunner.submit(() -> replayExecutor.executePlan(planId, properties.getPodId()));
            return updated;
        }
        return replayExecutor.executePlan(planId, properties.getPodId());
    }

    public ReplayPlan cancelReplayPlan(UUID planId, String reason) {
        requireOperator();
        ActorContext actor = ActorContext.currentOrSystem();
        ReplayPlan plan = planRepository
                .findById(planId)
                .orElseThrow(() -> new NotFoundException("PLAN_NOT_FOUND", "Replay plan not found: " + planId));
        requirePlanTopicPermission(actor, plan, TopicPermission.OPERATE);
        ReplayPlanStatus previousStatus = plan.status();
        if (!previousStatus.isCancellable()) {
            throw new PlanConflictException(
                    "PLAN_NOT_CANCELLABLE",
                    "Replay plan " + planId + " is in status " + previousStatus + " and cannot be cancelled");
        }
        stripeLeaseStore.pauseAllStripes(planId);
        if (!planRepository.cancel(planId, actor.actorId(), reason, Instant.now(clock))) {
            throw new PlanConflictException("PLAN_CANCEL_RACE", "Replay plan state changed concurrently");
        }
        audit(
                "CANCEL_REPLAY_PLAN",
                "REPLAY_PLAN",
                planId.toString(),
                Map.of("previousStatus", previousStatus.name(), "reason", reason),
                plan.dltTopicFilter());
        invalidateAndNotify();
        return planRepository.findById(planId).orElseThrow();
    }

    public ReplayPlan executeApprovedPlan(UUID planId) {
        requireOperator();
        ActorContext actor = ActorContext.currentOrSystem();
        ReplayPlan plan = planRepository
                .findById(planId)
                .orElseThrow(() -> new NotFoundException("PLAN_NOT_FOUND", "Replay plan not found: " + planId));
        requirePlanTopicPermission(actor, plan, TopicPermission.OPERATE);
        ReplayPlan result = replayExecutor.executePlan(planId, properties.getPodId());
        invalidateAndNotify();
        return result;
    }

    public List<ReplayPlan> listPlans(int limit) {
        ActorContext actor = ActorContext.currentOrSystem();
        Set<String> allowedTopics = resolveAllowedReadableTopics(actor);
        if (allowedTopics != null) {
            return planRepository.listRecentForTopics(allowedTopics, limit);
        }
        return planRepository.listRecent(limit);
    }

    public ReplayPlan getPlan(UUID planId) {
        ActorContext actor = ActorContext.currentOrSystem();
        ReplayPlan plan = planRepository
                .findById(planId)
                .orElseThrow(() -> new NotFoundException("PLAN_NOT_FOUND", "Replay plan not found: " + planId));
        requirePlanTopicPermission(actor, plan, TopicPermission.READ);
        return plan;
    }

    public void discardMessage(UUID messageId, String reason) {
        requireOperator();
        ActorContext actor = ActorContext.currentOrSystem();
        DltMessageDetail detail = messageRepository
                .findDetailById(messageId)
                .orElseThrow(() -> new NotFoundException("MESSAGE_NOT_FOUND", "Message not found: " + messageId));
        String dltTopic = detail.summary().dltTopic();
        requireTopicPermission(actor, dltTopic, TopicPermission.OPERATE);
        if (!messageRepository.discardMessage(messageId, Instant.now(clock))) {
            throw new PlanConflictException("DISCARD_NOT_ALLOWED", "Message cannot be discarded in its current status");
        }
        audit("DISCARD_MESSAGE", "MESSAGE", messageId.toString(), Map.of("reason", reason), dltTopic);
        invalidateAndNotify();
    }

    public void resolveIndeterminate(UUID messageId, MessageStatus targetStatus, String justification) {
        ActorContext actor = ActorContext.currentOrSystem();
        if (!actor.role().canApprove()) {
            throw new ForbiddenActionException(
                    "APPROVER_ROLE_REQUIRED",
                    "Resolving INDETERMINATE/BLOCKED/QUARANTINED records requires APPROVER role");
        }
        DltMessageDetail detail = messageRepository
                .findDetailById(messageId)
                .orElseThrow(() -> new NotFoundException("MESSAGE_NOT_FOUND", "Message not found: " + messageId));
        String dltTopic = detail.summary().dltTopic();
        requireTopicPermission(actor, dltTopic, TopicPermission.APPROVE);
        if (!messageRepository.resolveIndeterminate(messageId, targetStatus, Instant.now(clock))) {
            throw new PlanConflictException(
                    "RESOLUTION_NOT_ALLOWED",
                    "Message is not in INDETERMINATE, BLOCKED_BY_PRIOR_KEY_FAILURE, or QUARANTINED state");
        }
        audit(
                "RESOLVE_MANUAL_STATE",
                "MESSAGE",
                messageId.toString(),
                Map.of("targetStatus", targetStatus.name(), "justification", justification),
                dltTopic);
        invalidateAndNotify();
    }

    /**
     * Merkle-audited bulk discard (OPERATOR | APPROVER, max 500 records, fail-closed per-topic RBAC).
     */
    public BulkActionResult bulkDiscardMessages(BulkDiscardRequest request) {
        requireOperator();
        ActorContext actor = ActorContext.currentOrSystem();
        if (request.reason() == null || request.reason().isBlank()) {
            throw new ValidationDomainException("REASON_REQUIRED", "A non-blank reason is required for bulk discard");
        }
        List<DltMessageRepository.BulkCandidate> candidates = resolveBulkCandidates(
                actor,
                request.messageIds(),
                request.dltTopic(),
                request.fingerprint(),
                BULK_DISCARD_FROM,
                request.limit() == null ? MAX_BULK_DISCARD : request.limit(),
                MAX_BULK_DISCARD,
                TopicPermission.OPERATE);

        List<UUID> eligibleIds = new ArrayList<>(candidates.size());
        Set<String> affectedTopics = new LinkedHashSet<>();
        for (DltMessageRepository.BulkCandidate c : candidates) {
            if (BULK_DISCARD_FROM.contains(c.status())) {
                eligibleIds.add(c.id());
                affectedTopics.add(c.dltTopic());
            }
        }
        if (eligibleIds.isEmpty()) {
            return new BulkActionResult("BULK_DISCARD", 0, 0, null, Set.of());
        }

        Instant now = Instant.now(clock);
        int updated = messageRepository.bulkUpdateStatus(
                eligibleIds, BULK_DISCARD_FROM, MessageStatus.DISCARDED, request.reason().trim(), now);
        String merkleRoot = auditHashChain.computeMerkleRoot(eligibleIds);
        String singleTopic = affectedTopics.size() == 1 ? affectedTopics.iterator().next() : null;

        auditWithMerkle(
                "BULK_DISCARD",
                "MESSAGE_BATCH",
                singleTopic == null ? "multi-topic" : singleTopic,
                merkleRoot,
                Map.of(
                        "requestedCount", eligibleIds.size(),
                        "updatedCount", updated,
                        "topics", affectedTopics,
                        "reason", request.reason().trim()),
                singleTopic);
        emitAlert(new DltAlertEvent(
                UUID.randomUUID(),
                DltAlertEvent.AlertType.BULK_ACTION_EXECUTED,
                DltAlertEvent.AlertSeverity.INFO,
                "bulk-discard:" + merkleRoot.substring(0, 16),
                "Bulk discard executed by " + actor.actorId(),
                "Discarded " + updated + " DLT record(s) across " + affectedTopics + " (reason: "
                        + request.reason().trim() + ").",
                singleTopic,
                null,
                Map.of("actor", actor.actorId(), "updatedCount", Integer.toString(updated), "merkleRoot", merkleRoot),
                now));
        invalidateAndNotify();
        return new BulkActionResult("BULK_DISCARD", updated, eligibleIds.size(), merkleRoot, Set.copyOf(affectedTopics));
    }

    /**
     * Merkle-audited bulk resolution of INDETERMINATE / BLOCKED / QUARANTINED records
     * (strictly APPROVER, max 200 records, fail-closed per-topic APPROVE RBAC).
     */
    public BulkActionResult bulkResolveIndeterminate(BulkResolveRequest request) {
        ActorContext actor = ActorContext.currentOrSystem();
        if (!actor.role().canApprove()) {
            throw new ForbiddenActionException(
                    "APPROVER_ROLE_REQUIRED", "Bulk resolving INDETERMINATE records requires APPROVER role");
        }
        if (request.justification() == null || request.justification().isBlank()) {
            throw new ValidationDomainException(
                    "JUSTIFICATION_REQUIRED", "A non-blank justification is required for bulk resolve");
        }
        if (request.targetStatus() != MessageStatus.NEW && request.targetStatus() != MessageStatus.DISCARDED) {
            throw new ValidationDomainException(
                    "INVALID_TARGET_STATUS", "Bulk resolve targetStatus must be NEW or DISCARDED");
        }
        List<DltMessageRepository.BulkCandidate> candidates = resolveBulkCandidates(
                actor,
                request.messageIds(),
                request.dltTopic(),
                request.fingerprint(),
                BULK_RESOLVE_FROM,
                request.limit() == null ? MAX_BULK_RESOLVE : request.limit(),
                MAX_BULK_RESOLVE,
                TopicPermission.APPROVE);

        List<UUID> eligibleIds = new ArrayList<>(candidates.size());
        Set<String> affectedTopics = new LinkedHashSet<>();
        for (DltMessageRepository.BulkCandidate c : candidates) {
            if (BULK_RESOLVE_FROM.contains(c.status())) {
                eligibleIds.add(c.id());
                affectedTopics.add(c.dltTopic());
            }
        }
        if (eligibleIds.isEmpty()) {
            return new BulkActionResult("BULK_RESOLVE_INDETERMINATE", 0, 0, null, Set.of());
        }

        Instant now = Instant.now(clock);
        int updated = messageRepository.bulkUpdateStatus(
                eligibleIds,
                BULK_RESOLVE_FROM,
                request.targetStatus(),
                request.targetStatus() == MessageStatus.NEW ? null : request.justification().trim(),
                now);
        String merkleRoot = auditHashChain.computeMerkleRoot(eligibleIds);
        String singleTopic = affectedTopics.size() == 1 ? affectedTopics.iterator().next() : null;

        auditWithMerkle(
                "BULK_RESOLVE_INDETERMINATE",
                "MESSAGE_BATCH",
                singleTopic == null ? "multi-topic" : singleTopic,
                merkleRoot,
                Map.of(
                        "requestedCount", eligibleIds.size(),
                        "updatedCount", updated,
                        "targetStatus", request.targetStatus().name(),
                        "topics", affectedTopics,
                        "justification", request.justification().trim()),
                singleTopic);
        emitAlert(new DltAlertEvent(
                UUID.randomUUID(),
                DltAlertEvent.AlertType.BULK_ACTION_EXECUTED,
                DltAlertEvent.AlertSeverity.WARN,
                "bulk-resolve:" + merkleRoot.substring(0, 16),
                "Bulk resolve executed by " + actor.actorId(),
                "Resolved " + updated + " INDETERMINATE/BLOCKED/QUARANTINED record(s) to "
                        + request.targetStatus().name() + " across " + affectedTopics + ".",
                singleTopic,
                null,
                Map.of(
                        "actor", actor.actorId(),
                        "targetStatus", request.targetStatus().name(),
                        "updatedCount", Integer.toString(updated),
                        "merkleRoot", merkleRoot),
                now));
        invalidateAndNotify();
        return new BulkActionResult(
                "BULK_RESOLVE_INDETERMINATE", updated, eligibleIds.size(), merkleRoot, Set.copyOf(affectedTopics));
    }

    /**
     * Dispatches a synthetic {@code TEST_ALERT} directly to all configured channels (APPROVER only, bypasses dedup).
     */
    public TestAlertResult sendTestAlert() {
        ActorContext actor = ActorContext.currentOrSystem();
        if (!actor.role().canApprove()) {
            throw new ForbiddenActionException("APPROVER_ROLE_REQUIRED", "Only APPROVER actors can send test alerts");
        }
        Instant now = Instant.now(clock);
        DltAlertEvent event = new DltAlertEvent(
                UUID.randomUUID(),
                DltAlertEvent.AlertType.TEST_ALERT,
                DltAlertEvent.AlertSeverity.INFO,
                "test-alert:" + actor.actorId() + ":" + now.toEpochMilli(),
                "spring-dlt-deck test alert",
                "Synthetic verification alert triggered by '" + actor.actorId() + "' from pod '" + properties.getPodId() + "'.",
                null,
                null,
                Map.of("triggeredBy", actor.actorId(), "podId", properties.getPodId()),
                now);
        audit("SEND_TEST_ALERT", "ALERTS", properties.getPodId(), Map.of("eventId", event.eventId().toString()), null);

        if (alertNotifier instanceof AsyncDeduplicatingAlertDispatcher dispatcher) {
            List<AsyncDeduplicatingAlertDispatcher.DeliveryResult> deliveries = dispatcher.dispatchDirect(event);
            return new TestAlertResult(dispatcher.hasConfiguredChannels(), deliveries);
        }
        if (!Objects.equals(alertNotifier, DltDeckAlertNotifier.NO_OP)) {
            alertNotifier.notify(event);
            return new TestAlertResult(true, List.of());
        }
        return new TestAlertResult(false, List.of());
    }

    public String exportMessagesCsv(@Nullable String dltTopic, @Nullable String fingerprint, int limit) {
        ActorContext actor = ActorContext.currentOrSystem();
        if (dltTopic != null && !dltTopic.isBlank() && !isUnrestrictedActor(actor)) {
            requireTopicPermission(actor, dltTopic.trim(), TopicPermission.READ);
        }
        Set<String> allowedTopics = resolveAllowedReadableTopics(actor);
        MessageSearchCriteria criteria = new MessageSearchCriteria(
                dltTopic, fingerprint, null, null, null, null, null, null, null, null);
        KeysetPage<DltMessageSummary> page = messageRepository.searchMessages(criteria, allowedTopics, null, limit);

        StringBuilder csv = new StringBuilder(1024);
        csv.append("id,dlt_topic,dlt_partition,dlt_offset,original_topic,status,failure_category,payload_format,replay_hops,ingested_at\n");
        for (DltMessageSummary m : page.items()) {
            csv.append(CsvExportSanitizer.sanitizeCell(m.id().toString())).append(',')
                    .append(CsvExportSanitizer.sanitizeCell(m.dltTopic())).append(',')
                    .append(m.dltPartition()).append(',')
                    .append(m.dltOffset()).append(',')
                    .append(CsvExportSanitizer.sanitizeCell(m.originalTopic())).append(',')
                    .append(m.status().name()).append(',')
                    .append(m.failureCategory().name()).append(',')
                    .append(m.payloadFormat().name()).append(',')
                    .append(m.replayHops()).append(',')
                    .append(m.ingestedAt()).append('\n');
        }
        audit(
                "EXPORT_CSV",
                "TOPIC",
                dltTopic == null ? "*" : dltTopic,
                Map.of("rowCount", page.items().size()),
                dltTopic);
        return csv.toString();
    }

    public List<AuditEntry> listAuditEntries(int limit) {
        ActorContext actor = ActorContext.currentOrSystem();
        Set<String> allowedTopics = resolveAllowedReadableTopics(actor);
        if (allowedTopics != null) {
            return auditRepository.listRecentForTopics(allowedTopics, limit);
        }
        return auditRepository.listRecent(limit);
    }

    public AuditChainVerification verifyAuditChain() {
        return auditRepository.verifyIntegrity();
    }

    private List<DltMessageRepository.BulkCandidate> resolveBulkCandidates(
            ActorContext actor,
            @Nullable List<UUID> explicitIds,
            @Nullable String dltTopic,
            @Nullable String fingerprint,
            Set<MessageStatus> allowedStatuses,
            int requestedLimit,
            int hardMax,
            TopicPermission requiredPerm) {
        if (explicitIds != null && !explicitIds.isEmpty()) {
            if (explicitIds.size() > hardMax) {
                throw new ValidationDomainException(
                        "BULK_LIMIT_EXCEEDED", "Bulk request exceeds maximum allowed limit of " + hardMax + " records");
            }
            List<DltMessageRepository.BulkCandidate> found = messageRepository.findBulkCandidatesByIds(explicitIds);
            for (DltMessageRepository.BulkCandidate c : found) {
                requireTopicPermission(actor, c.dltTopic(), requiredPerm);
            }
            return found;
        }
        String trimmedTopic = dltTopic == null || dltTopic.isBlank() ? null : dltTopic.trim();
        String trimmedFp = fingerprint == null || fingerprint.isBlank() ? null : fingerprint.trim();
        if (trimmedTopic == null && trimmedFp == null) {
            throw new ValidationDomainException(
                    "BULK_SELECTOR_REQUIRED",
                    "Bulk action requires either explicit messageIds or at least a dltTopic / fingerprint filter");
        }
        if (trimmedTopic != null) {
            requireTopicPermission(actor, trimmedTopic, requiredPerm);
        }
        int safeLimit = Math.clamp(requestedLimit, 1, hardMax);
        Set<String> allowedTopics = resolveAllowedTopicsForPermission(actor, requiredPerm);
        List<DltMessageRepository.BulkCandidate> found = messageRepository.findBulkCandidatesByFilter(
                trimmedTopic, trimmedFp, allowedTopics, allowedStatuses, safeLimit);
        for (DltMessageRepository.BulkCandidate c : found) {
            requireTopicPermission(actor, c.dltTopic(), requiredPerm);
        }
        return found;
    }

    private @Nullable SchemaInspectionResult redactSchemaInspectionIfNeeded(
            @Nullable SchemaInspectionResult raw, boolean unmaskPii) {
        if (raw == null || unmaskPii || raw.decodedJson() == null) {
            return raw;
        }
        return new SchemaInspectionResult(
                raw.registryType(),
                raw.schemaType(),
                raw.schemaId(),
                raw.subject(),
                raw.version(),
                raw.latestSchemaId(),
                raw.latestVersion(),
                raw.drifted(),
                raw.breakingDrift(),
                raw.driftDiagnostics(),
                piiRedactor.redactText(raw.decodedJson()),
                raw.decodeWarning());
    }

    private boolean isUnrestrictedActor(ActorContext actor) {
        if (!topicAccessPolicy.isRestricted() || actor.role() == ActorRole.SYSTEM) {
            return true;
        }
        if (topicAccessPolicy instanceof RuleBasedTopicAccessPolicy ruleBased) {
            for (String g : actor.groups()) {
                if (ruleBased.bypassGroups().contains(g)) {
                    return true;
                }
            }
        }
        return false;
    }

    private @Nullable Set<String> resolveAllowedReadableTopics(ActorContext actor) {
        return resolveAllowedTopicsForPermission(actor, TopicPermission.READ);
    }

    private @Nullable Set<String> resolveAllowedTopicsForPermission(ActorContext actor, TopicPermission perm) {
        if (isUnrestrictedActor(actor)) {
            return null;
        }
        Set<String> allKnown = getDistinctTopicsCached();
        LinkedHashSet<String> allowed = new LinkedHashSet<>();
        for (String topic : allKnown) {
            if (topicAccessPolicy.isAllowed(actor, topic, perm)) {
                allowed.add(topic);
            }
        }
        return Set.copyOf(allowed);
    }

    private Set<String> getDistinctTopicsCached() {
        Instant now = Instant.now(clock);
        CachedTopics cached = topicsCache.get();
        if (cached != null && Duration.between(cached.fetchedAt(), now).compareTo(DISTINCT_TOPICS_CACHE_TTL) < 0) {
            return cached.topics();
        }
        LinkedHashSet<String> merged = new LinkedHashSet<>(messageRepository.listDistinctTopics());
        merged.addAll(ingestionEngine.subscribedTopics());
        Set<String> snapshot = Set.copyOf(merged);
        topicsCache.set(new CachedTopics(snapshot, now));
        return snapshot;
    }

    private void requireTopicPermission(ActorContext actor, String topic, TopicPermission perm) {
        if (!topicAccessPolicy.isAllowed(actor, topic, perm)) {
            throw new ForbiddenActionException(
                    "TOPIC_ACCESS_DENIED",
                    "Actor '" + actor.actorId() + "' lacks " + perm.name() + " permission on topic '" + topic + "'");
        }
    }

    private void requirePlanTopicPermission(ActorContext actor, ReplayPlan plan, TopicPermission perm) {
        if (isUnrestrictedActor(actor)) {
            return;
        }
        String topic = plan.dltTopicFilter();
        if (topic == null || topic.isBlank()) {
            throw new ForbiddenActionException(
                    "TOPIC_ACCESS_DENIED",
                    "Plan '" + plan.id() + "' is unscoped and cannot be accessed by topic-scoped actor '"
                            + actor.actorId() + "'");
        }
        requireTopicPermission(actor, topic, perm);
    }

    private boolean isAlertingActive() {
        if (!properties.getAlerts().isEnabled()) {
            return false;
        }
        if (alertNotifier instanceof AsyncDeduplicatingAlertDispatcher dispatcher) {
            return dispatcher.hasConfiguredChannels();
        }
        return !Objects.equals(alertNotifier, DltDeckAlertNotifier.NO_OP);
    }

    private void emitAlert(DltAlertEvent event) {
        try {
            alertNotifier.notify(event);
        } catch (Exception ignored) {
            // Never fail control-plane transaction on alert dispatch error
        }
    }

    private static @Nullable String resolveKeyFingerprintFilter(DraftPlanRequest request) {
        if (request.keyFingerprintFilter() != null && !request.keyFingerprintFilter().isBlank()) {
            return request.keyFingerprintFilter().trim();
        }
        if (request.messageKeyFilter() != null && !request.messageKeyFilter().isBlank()) {
            return MessageSearchCriteria.hashKeyForLookup(request.messageKeyFilter());
        }
        return null;
    }

    private void invalidateAndNotify() {
        overviewCache.set(null);
        topicsCache.set(null);
        Runnable callback = onStateChanged;
        if (callback != null) {
            try {
                callback.run();
            } catch (RuntimeException ignored) {
                // Best-effort live stream notification must never break transactional control-plane calls
            }
        }
    }

    private void requireOperator() {
        ActorContext actor = ActorContext.currentOrSystem();
        if (!actor.role().canOperate()) {
            throw new ForbiddenActionException(
                    "OPERATOR_ROLE_REQUIRED", "Actor '" + actor.actorId() + "' lacks OPERATOR privileges");
        }
    }

    private void audit(
            String action,
            String targetType,
            String targetId,
            Map<String, Object> details,
            @Nullable String dltTopic) {
        auditWithMerkle(action, targetType, targetId, null, details, dltTopic);
    }

    private void auditWithMerkle(
            String action,
            String targetType,
            String targetId,
            @Nullable String merkleRoot,
            Map<String, Object> details,
            @Nullable String dltTopic) {
        ActorContext actor = ActorContext.currentOrSystem();
        String detailsJson;
        try {
            detailsJson = piiRedactor.redactText(jsonMapper.writeValueAsString(details));
        } catch (JacksonException ex) {
            detailsJson = "{}";
        }
        auditRepository.append(
                UUID.randomUUID(),
                actor.actorId(),
                actor.role().name(),
                action,
                targetType,
                targetId,
                merkleRoot,
                detailsJson,
                Instant.now(clock),
                dltTopic);
    }

    private record CachedDbOverview(
            MessageAggregateStats stats, Map<ReplayPlanStatus, Long> planCounts, Instant fetchedAt) {}

    private record CachedTopics(Set<String> topics, Instant fetchedAt) {}

    public record OverviewSnapshot(
            String podId,
            String actorId,
            String actorRole,
            boolean ingestionRunning,
            long totalIngestionLag,
            Map<String, Long> ingestionLagByTopic,
            Set<String> subscribedTopics,
            int clusterCount,
            long totalMessages,
            long actionableMessages,
            long indeterminateCount,
            long blockedHolCount,
            long quarantinedCount,
            long pendingApprovalPlans,
            long pausedPlans,
            long pausedBlastRadiusPlans,
            double oldestUnprocessedAgeSeconds,
            int ingestionConsecutiveErrors,
            Instant generatedAt,
            Set<String> actorGroups,
            boolean topicRbacRestricted,
            boolean alertsEnabled) {

        public OverviewSnapshot(
                String podId,
                String actorId,
                String actorRole,
                boolean ingestionRunning,
                long totalIngestionLag,
                Map<String, Long> ingestionLagByTopic,
                Set<String> subscribedTopics,
                int clusterCount,
                long totalMessages,
                long actionableMessages,
                long indeterminateCount,
                long blockedHolCount,
                long quarantinedCount,
                long pendingApprovalPlans,
                long pausedPlans,
                long pausedBlastRadiusPlans,
                double oldestUnprocessedAgeSeconds,
                int ingestionConsecutiveErrors,
                Instant generatedAt) {
            this(
                    podId,
                    actorId,
                    actorRole,
                    ingestionRunning,
                    totalIngestionLag,
                    ingestionLagByTopic,
                    subscribedTopics,
                    clusterCount,
                    totalMessages,
                    actionableMessages,
                    indeterminateCount,
                    blockedHolCount,
                    quarantinedCount,
                    pendingApprovalPlans,
                    pausedPlans,
                    pausedBlastRadiusPlans,
                    oldestUnprocessedAgeSeconds,
                    ingestionConsecutiveErrors,
                    generatedAt,
                    Set.of(),
                    false,
                    false);
        }
    }

    public record InspectedMessage(
            DltMessageSummary summary,
            @Nullable String exceptionFqcn,
            @Nullable String rootCauseFqcn,
            @Nullable String sampleMessage,
            @Nullable String canonicalStacktrace,
            String recommendation,
            io.github.duhanguler.dltdeck.core.model.PayloadFormat payloadFormat,
            boolean patchable,
            @Nullable Integer schemaId,
            @Nullable String messageKey,
            String payloadPreview,
            Map<String, String> headers,
            @Nullable String cloudEventType,
            @Nullable String cloudEventId,
            @Nullable String cloudEventSource,
            boolean piiRedacted,
            @Nullable SchemaInspectionResult schemaInspection) {

        public InspectedMessage(
                DltMessageSummary summary,
                @Nullable String exceptionFqcn,
                @Nullable String rootCauseFqcn,
                @Nullable String sampleMessage,
                @Nullable String canonicalStacktrace,
                String recommendation,
                io.github.duhanguler.dltdeck.core.model.PayloadFormat payloadFormat,
                boolean patchable,
                @Nullable Integer schemaId,
                @Nullable String messageKey,
                String payloadPreview,
                Map<String, String> headers,
                @Nullable String cloudEventType,
                @Nullable String cloudEventId,
                @Nullable String cloudEventSource,
                boolean piiRedacted) {
            this(
                    summary,
                    exceptionFqcn,
                    rootCauseFqcn,
                    sampleMessage,
                    canonicalStacktrace,
                    recommendation,
                    payloadFormat,
                    patchable,
                    schemaId,
                    messageKey,
                    payloadPreview,
                    headers,
                    cloudEventType,
                    cloudEventId,
                    cloudEventSource,
                    piiRedacted,
                    null);
        }
    }

    public record DraftPlanRequest(
            String name,
            @Nullable String fingerprintFilter,
            @Nullable String dltTopicFilter,
            String targetTopic,
            @Nullable ReplayOrderingMode orderingMode,
            @Nullable String payloadPatchJson,
            @Nullable Integer rateLimitPerSec,
            @Nullable Integer maxRecords,
            @Nullable UUID targetMessageId,
            @Nullable String messageKeyFilter,
            @Nullable String keyFingerprintFilter,
            @Nullable Integer canaryCount,
            @Nullable Integer canarySoakSeconds,
            @Nullable Integer canaryMaxFailures) {

        public DraftPlanRequest(
                String name,
                @Nullable String fingerprintFilter,
                @Nullable String dltTopicFilter,
                String targetTopic,
                @Nullable ReplayOrderingMode orderingMode,
                @Nullable String payloadPatchJson,
                @Nullable Integer rateLimitPerSec,
                @Nullable Integer maxRecords) {
            this(
                    name,
                    fingerprintFilter,
                    dltTopicFilter,
                    targetTopic,
                    orderingMode,
                    payloadPatchJson,
                    rateLimitPerSec,
                    maxRecords,
                    null,
                    null,
                    null,
                    null,
                    null,
                    null);
        }

        public DraftPlanRequest(
                String name,
                @Nullable String fingerprintFilter,
                @Nullable String dltTopicFilter,
                String targetTopic,
                @Nullable ReplayOrderingMode orderingMode,
                @Nullable String payloadPatchJson,
                @Nullable Integer rateLimitPerSec,
                @Nullable Integer maxRecords,
                @Nullable UUID targetMessageId,
                @Nullable String messageKeyFilter) {
            this(
                    name,
                    fingerprintFilter,
                    dltTopicFilter,
                    targetTopic,
                    orderingMode,
                    payloadPatchJson,
                    rateLimitPerSec,
                    maxRecords,
                    targetMessageId,
                    messageKeyFilter,
                    null,
                    null,
                    null,
                    null);
        }

        public DraftPlanRequest(
                String name,
                @Nullable String fingerprintFilter,
                @Nullable String dltTopicFilter,
                String targetTopic,
                @Nullable ReplayOrderingMode orderingMode,
                @Nullable String payloadPatchJson,
                @Nullable Integer rateLimitPerSec,
                @Nullable Integer maxRecords,
                @Nullable UUID targetMessageId,
                @Nullable String messageKeyFilter,
                @Nullable String keyFingerprintFilter) {
            this(
                    name,
                    fingerprintFilter,
                    dltTopicFilter,
                    targetTopic,
                    orderingMode,
                    payloadPatchJson,
                    rateLimitPerSec,
                    maxRecords,
                    targetMessageId,
                    messageKeyFilter,
                    keyFingerprintFilter,
                    null,
                    null,
                    null);
        }
    }

    public record BulkDiscardRequest(
            @Nullable List<UUID> messageIds,
            @Nullable String dltTopic,
            @Nullable String fingerprint,
            @Nullable Integer limit,
            @Nullable String reason) {}

    public record BulkResolveRequest(
            @Nullable List<UUID> messageIds,
            @Nullable String dltTopic,
            @Nullable String fingerprint,
            @Nullable Integer limit,
            @Nullable MessageStatus targetStatus,
            @Nullable String justification) {}

    public record BulkActionResult(
            String action,
            int updatedCount,
            int eligibleCount,
            @Nullable String merkleRoot,
            Set<String> affectedTopics) {}

    public record TestAlertResult(
            boolean alertingConfigured,
            List<AsyncDeduplicatingAlertDispatcher.DeliveryResult> deliveries) {}
}
