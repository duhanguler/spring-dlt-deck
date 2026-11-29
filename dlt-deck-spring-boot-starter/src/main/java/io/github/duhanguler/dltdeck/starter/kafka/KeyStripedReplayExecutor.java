package io.github.duhanguler.dltdeck.starter.kafka;

import io.github.duhanguler.dltdeck.core.jfr.DltIndeterminateRecoveryEvent;
import io.github.duhanguler.dltdeck.core.jfr.DltReplayRecordEvent;
import io.github.duhanguler.dltdeck.core.model.DltMessageDetail;
import io.github.duhanguler.dltdeck.core.model.DltMessageSummary;
import io.github.duhanguler.dltdeck.core.model.PlanStripeLease;
import io.github.duhanguler.dltdeck.core.model.ReplayOrderingMode;
import io.github.duhanguler.dltdeck.core.model.ReplayPlan;
import io.github.duhanguler.dltdeck.core.model.ReplayPlanStatus;
import io.github.duhanguler.dltdeck.core.patch.JsonPayloadPatcher;
import io.github.duhanguler.dltdeck.core.policy.AuditHashChain;
import io.github.duhanguler.dltdeck.core.policy.MakerCheckerPolicy;
import io.github.duhanguler.dltdeck.core.policy.ReplayHeaderSanitizer;
import io.github.duhanguler.dltdeck.core.spi.AuditLedgerRepository;
import io.github.duhanguler.dltdeck.core.spi.BlastRadiusCoordinator;
import io.github.duhanguler.dltdeck.core.spi.DltMessageRepository;
import io.github.duhanguler.dltdeck.core.spi.ReplayPlanRepository;
import io.github.duhanguler.dltdeck.core.spi.ReplayRateLimitCoordinator;
import io.github.duhanguler.dltdeck.core.spi.StripeLeaseStore;
import io.github.duhanguler.dltdeck.starter.config.DltDeckProperties;
import java.nio.charset.StandardCharsets;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.apache.kafka.common.header.internals.RecordHeader;
import org.jspecify.annotations.Nullable;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.context.SmartLifecycle;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;
import org.springframework.resilience.annotation.ConcurrencyLimit;

/**
 * Multi-pod Key-Striped Virtual-Thread Replay Executor.
 *
 * <p>Implements every production invariant (ADR-001, ADR-002, ADR-006):
 * <ol>
 *   <li>Distributed plan coordinator poller: any idle pod joins {@code RUNNING}/{@code APPROVED} plans
 *       and recovers expired stripes automatically on pod crashes.</li>
 *   <li>Deterministic stripe leasing ({@code dlt_deck_plan_stripes}) using frozen {@code plan.stripeCount()}.</li>
 *   <li>Two short DB transactions separated by Kafka I/O: TX1 atomically reserves plan {@code max_records} budget,
 *       claims the record, and increments {@code fencing_token}; Kafka publish runs with ZERO DB connection held;
 *       TX2 marks {@code PUBLISHED} / {@code FAILED_PUBLISH} / {@code INDETERMINATE} fenced by {@code fencing_token}.</li>
 *   <li>Ambiguous Kafka send timeouts &amp; network drops transition strictly to {@code INDETERMINATE}
 *       (never silently double-replayed).</li>
 *   <li>Per-Key Head-of-Line Barrier ({@code BLOCKED_BY_PRIOR_KEY_FAILURE}) enforced both on failure
 *       and in SQL eligibility queries.</li>
 *   <li>Periodic SHA-256 Batch Merkle-Root Audit Checkpoints.</li>
 * </ol>
 */
public class KeyStripedReplayExecutor implements SmartLifecycle {

    private static final Logger log = LoggerFactory.getLogger(KeyStripedReplayExecutor.class);

    private final KafkaTemplate<byte[], byte[]> kafkaTemplate;
    private final DltMessageRepository messageRepository;
    private final ReplayPlanRepository planRepository;
    private final StripeLeaseStore stripeLeaseStore;
    private final AuditLedgerRepository auditRepository;
    private final ReplayRateLimitCoordinator rateLimitCoordinator;
    private final TargetTopicValidator targetTopicValidator;
    private final JsonPayloadPatcher payloadPatcher;
    private final ReplayHeaderSanitizer headerSanitizer;
    private final MakerCheckerPolicy makerCheckerPolicy;
    private final BlastRadiusCoordinator blastRadiusCoordinator;
    private final AuditHashChain auditHashChain;
    private final DltDeckProperties properties;
    private final Clock clock;

    private final AtomicBoolean running = new AtomicBoolean(false);
    private final Set<UUID> inFlightPlans = ConcurrentHashMap.newKeySet();
    private final ExecutorService stripeVirtualExecutor = Executors.newVirtualThreadPerTaskExecutor();
    private final ExecutorService planCoordinatorExecutor = Executors.newVirtualThreadPerTaskExecutor();
    private final ScheduledExecutorService sweeperScheduler =
            Executors.newSingleThreadScheduledExecutor(r -> Thread.ofVirtual().name("dlt-deck-sweeper").unstarted(r));
    private final ScheduledExecutorService planPollerScheduler =
            Executors.newSingleThreadScheduledExecutor(r -> Thread.ofVirtual().name("dlt-deck-plan-poller").unstarted(r));

    private volatile @Nullable FaultInjectionHook faultHook;
    private volatile @Nullable Runnable onPlanProgressed;

    public KeyStripedReplayExecutor(
            KafkaTemplate<byte[], byte[]> kafkaTemplate,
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
            Clock clock) {
        this.kafkaTemplate = kafkaTemplate;
        this.messageRepository = messageRepository;
        this.planRepository = planRepository;
        this.stripeLeaseStore = stripeLeaseStore;
        this.auditRepository = auditRepository;
        this.rateLimitCoordinator = rateLimitCoordinator;
        this.targetTopicValidator = targetTopicValidator;
        this.payloadPatcher = payloadPatcher;
        this.headerSanitizer = headerSanitizer;
        this.makerCheckerPolicy = makerCheckerPolicy;
        this.blastRadiusCoordinator = blastRadiusCoordinator;
        this.auditHashChain = auditHashChain;
        this.properties = properties;
        this.clock = clock;
    }

    public void setFaultHook(@Nullable FaultInjectionHook faultHook) {
        this.faultHook = faultHook;
    }

    public void setOnPlanProgressed(@Nullable Runnable onPlanProgressed) {
        this.onPlanProgressed = onPlanProgressed;
    }

    @Override
    public void start() {
        if (!running.compareAndSet(false, true)) {
            return;
        }
        long sweepMs = Math.max(1000L, properties.getReplay().getIndeterminateSweepInterval().toMillis());
        var _ = sweeperScheduler.scheduleWithFixedDelay(this::sweepExpiredLeasesSafely, sweepMs, sweepMs, TimeUnit.MILLISECONDS);
        long pollMs = Math.max(250L, properties.getReplay().getPlanPollInterval().toMillis());
        var _ = planPollerScheduler.scheduleWithFixedDelay(this::pollActivePlansSafely, pollMs, pollMs, TimeUnit.MILLISECONDS);
    }

    @Override
    public void stop() {
        if (!running.compareAndSet(true, false)) {
            return;
        }
        sweeperScheduler.shutdownNow();
        planPollerScheduler.shutdownNow();
        planCoordinatorExecutor.shutdown();
        stripeVirtualExecutor.shutdown();
        try {
            if (!stripeVirtualExecutor.awaitTermination(15, TimeUnit.SECONDS)) {
                stripeVirtualExecutor.shutdownNow();
            }
            if (!planCoordinatorExecutor.awaitTermination(5, TimeUnit.SECONDS)) {
                planCoordinatorExecutor.shutdownNow();
            }
        } catch (InterruptedException ex) {
            Thread.currentThread().interrupt();
            stripeVirtualExecutor.shutdownNow();
            planCoordinatorExecutor.shutdownNow();
        }
    }

    @Override
    public boolean isRunning() {
        return running.get();
    }

    @Override
    public int getPhase() {
        return Integer.MAX_VALUE - 50;
    }

    /**
     * Discovers {@code RUNNING} and {@code APPROVED} plans with workable (PENDING or expired-lease ACTIVE)
     * stripes so any pod in the cluster collaborates on stripe execution and automatically recovers pod crashes.
     */
    public int pollActivePlansOnce() {
        Instant now = Instant.now(clock);
        List<ReplayPlan> candidates = new ArrayList<>();
        candidates.addAll(planRepository.findByStatus(ReplayPlanStatus.RUNNING));
        candidates.addAll(planRepository.findByStatus(ReplayPlanStatus.APPROVED));

        int dispatched = 0;
        for (ReplayPlan plan : candidates) {
            UUID planId = plan.id();
            if (inFlightPlans.contains(planId)) {
                continue;
            }
            boolean workable = plan.status() == ReplayPlanStatus.APPROVED
                    || stripeLeaseStore.hasWorkableStripes(planId, now);
            if (!workable) {
                continue;
            }
            if (inFlightPlans.add(planId)) {
                dispatched++;
                var _ = planCoordinatorExecutor.submit(() -> {
                    try {
                        executePlanInternal(planId, properties.getPodId());
                    } catch (Exception ex) {
                        log.warn("Background execution for plan {} exited with error: {}", planId, ex.getMessage());
                    } finally {
                        inFlightPlans.remove(planId);
                    }
                });
            }
        }
        return dispatched;
    }

    /**
     * Executes an approved or running replay plan using deterministic multi-pod stripe leasing and Virtual Threads.
     */
    @ConcurrencyLimit(4)
    public ReplayPlan executePlan(UUID planId, String workerPodId) {
        inFlightPlans.add(planId);
        try {
            return executePlanInternal(planId, workerPodId);
        } finally {
            inFlightPlans.remove(planId);
        }
    }

    private ReplayPlan executePlanInternal(UUID planId, String workerPodId) {
        ReplayPlan plan = planRepository
                .findById(planId)
                .orElseThrow(() -> new io.github.duhanguler.dltdeck.core.exception.NotFoundException(
                        "PLAN_NOT_FOUND", "Replay plan not found: " + planId));

        makerCheckerPolicy.verifyExecutionIntegrity(plan);
        targetTopicValidator.validateReplayTarget(plan.targetTopic());

        int stripeCount = Math.max(1, plan.stripeCount());
        stripeLeaseStore.initializeStripes(planId, stripeCount);
        planRepository.updateStatus(planId, ReplayPlanStatus.APPROVED, ReplayPlanStatus.RUNNING, null);

        int concurrency = Math.min(stripeCount, Math.max(1, properties.getReplay().getMaxConcurrentStripes()));
        List<Future<?>> futures = new ArrayList<>(concurrency);
        for (int i = 0; i < concurrency; i++) {
            int workerIdx = i;
            futures.add(stripeVirtualExecutor.submit(
                    () -> runStripeWorkerLoop(plan, workerPodId + "-w" + workerIdx, stripeCount)));
        }
        for (Future<?> f : futures) {
            try {
                f.get();
            } catch (Exception ex) {
                if (ex instanceof InterruptedException) {
                    Thread.currentThread().interrupt();
                }
                log.error("Stripe worker failed for plan {}", planId, ex);
            }
        }

        ReplayPlan result = finalizePlanIfAllStripesDone(planId);
        notifyPlanProgressed();
        return result;
    }

    private void runStripeWorkerLoop(ReplayPlan plan, String leaseOwner, int stripeCount) {
        UUID planId = plan.id();
        while (true) {
            ReplayPlan latest = planRepository.findById(planId).orElse(null);
            if (latest == null || latest.status() != ReplayPlanStatus.RUNNING) {
                return;
            }
            if (latest.totalClaimed() >= latest.maxRecords()) {
                return;
            }
            Instant now = Instant.now(clock);
            Instant expiry = now.plus(properties.getReplay().getStripeLeaseDuration());
            Optional<PlanStripeLease> leaseOpt =
                    stripeLeaseStore.acquireNextStripe(planId, leaseOwner, expiry, now);
            if (leaseOpt.isEmpty()) {
                return;
            }
            PlanStripeLease lease = leaseOpt.get();
            processStripe(plan, lease, stripeCount);
        }
    }

    private void processStripe(ReplayPlan plan, PlanStripeLease lease, int stripeCount) {
        UUID planId = plan.id();
        Set<String> blockedKeysInStripe = ConcurrentHashMap.newKeySet();
        Set<UUID> attemptedInRun = ConcurrentHashMap.newKeySet();
        List<UUID> merkleBatch = new ArrayList<>();
        int merkleBatchSize = Math.max(1, properties.getReplay().getMerkleCheckpointBatchSize());
        boolean preserveKeyOrder = plan.orderingMode() == ReplayOrderingMode.PRESERVE_KEY_ORDER;
        boolean stripePaused = false;
        boolean completedNormally = false;

        try {
            while (true) {
                ReplayPlan latest = planRepository.findById(planId).orElse(null);
                if (latest == null || latest.status() != ReplayPlanStatus.RUNNING) {
                    stripePaused = true;
                    break;
                }
                int remainingBudget = Math.max(0, latest.maxRecords() - latest.totalClaimed());
                if (remainingBudget <= 0) {
                    break;
                }
                if (blastRadiusCoordinator.evaluate(planId).tripped()) {
                    planRepository.updateStatus(
                            planId, ReplayPlanStatus.RUNNING, ReplayPlanStatus.PAUSED_BLAST_RADIUS, null);
                    stripeLeaseStore.pauseAllStripes(planId);
                    stripePaused = true;
                    notifyPlanProgressed();
                    break;
                }

                List<DltMessageSummary> candidates = messageRepository.findEligibleForStripe(
                        plan.dltTopicFilter(),
                        plan.fingerprintFilter(),
                        plan.targetMessageId(),
                        plan.keyFingerprintFilter(),
                        preserveKeyOrder,
                        stripeCount,
                        lease.stripeId(),
                        Math.min(50, remainingBudget));
                if (candidates.isEmpty()) {
                    break;
                }

                boolean madeProgress = false;
                for (DltMessageSummary candidate : candidates) {
                    if (!attemptedInRun.add(candidate.id())) {
                        continue;
                    }
                    String keyFp = candidate.keyFingerprint();
                    if (preserveKeyOrder && keyFp != null && blockedKeysInStripe.contains(keyFp)) {
                        int blocked = messageRepository.blockSubsequentForKey(
                                planId, candidate.dltTopic(), keyFp, null, Instant.now(clock));
                        if (blocked > 0) {
                            planRepository.incrementCounters(planId, 0, 0, 0, 0, blocked, 0);
                            madeProgress = true;
                        }
                        continue;
                    }
                    madeProgress = true;

                    // Renew stripe lease proactively
                    boolean renewed = stripeLeaseStore.renewLease(
                            planId,
                            lease.stripeId(),
                            lease.leaseOwner() == null ? "" : lease.leaseOwner(),
                            lease.fencingToken(),
                            Instant.now(clock).plus(properties.getReplay().getStripeLeaseDuration()));
                    if (!renewed) {
                        stripePaused = true;
                        break;
                    }

                    // Acquire global/local rate-limit permit
                    acquireRateLimitPermit(planId, plan.rateLimitPerSec());

                    // Short TX1: atomically reserve plan budget + claim record + fencing_token++ (commits BEFORE Kafka I/O!)
                    Instant claimNow = Instant.now(clock);
                    Instant msgExpiry = claimNow.plus(properties.getReplay().getMessageLeaseDuration());
                    Optional<DltMessageRepository.ClaimedMessage> claimedOpt =
                            messageRepository.claimForReplayWithBudget(
                                    candidate.id(),
                                    planId,
                                    lease.leaseOwner() == null ? properties.getPodId() : lease.leaseOwner(),
                                    msgExpiry,
                                    claimNow);
                    if (claimedOpt.isEmpty()) {
                        ReplayPlan check = planRepository.findById(planId).orElse(null);
                        if (check == null || check.status() != ReplayPlanStatus.RUNNING) {
                            stripePaused = true;
                            break;
                        }
                        if (check.totalClaimed() >= check.maxRecords()) {
                            break;
                        }
                        continue;
                    }

                    DltMessageRepository.ClaimedMessage claimed = claimedOpt.get();
                    DltMessageDetail detail = claimed.detail();
                    long fencingToken = claimed.fencingToken();

                    ReplayOutcome outcome = publishAndFinalizeTx2(plan, detail, fencingToken, lease.stripeId());
                    if (outcome == ReplayOutcome.PUBLISHED) {
                        merkleBatch.add(detail.summary().id());
                        blastRadiusCoordinator.recordPublished(planId);
                        if (merkleBatch.size() >= merkleBatchSize) {
                            flushMerkleCheckpoint(planId, merkleBatch);
                            merkleBatch.clear();
                        }
                    } else if (outcome == ReplayOutcome.FAILED_PUBLISH || outcome == ReplayOutcome.INDETERMINATE_CRASH) {
                        if (preserveKeyOrder && keyFp != null) {
                            blockedKeysInStripe.add(keyFp);
                            int blocked = messageRepository.blockSubsequentForKey(
                                    planId,
                                    detail.summary().dltTopic(),
                                    keyFp,
                                    detail.summary().id(),
                                    Instant.now(clock));
                            if (blocked > 0) {
                                planRepository.incrementCounters(planId, 0, 0, 0, 0, blocked, 0);
                            }
                        }
                    }
                }
                if (stripePaused || !madeProgress) {
                    break;
                }
            }
            completedNormally = true;
        } finally {
            if (!merkleBatch.isEmpty()) {
                flushMerkleCheckpoint(planId, merkleBatch);
            }
            if (completedNormally && !stripePaused && lease.leaseOwner() != null) {
                stripeLeaseStore.markCompleted(planId, lease.stripeId(), lease.leaseOwner(), lease.fencingToken());
            }
        }
    }

    private ReplayOutcome publishAndFinalizeTx2(
            ReplayPlan plan, DltMessageDetail detail, long fencingToken, int stripeId) {
        DltMessageSummary summary = detail.summary();
        UUID planId = plan.id();
        String outcomeLabel = "FAILED_PUBLISH";
        boolean brokerAckReceived = false;
        try {
            byte[] payloadToSend = detail.payload();
            if (plan.payloadPatchJson() != null && !plan.payloadPatchJson().isBlank()) {
                payloadToSend = payloadPatcher
                        .applyMergePatch(summary.payloadFormat(), payloadToSend, plan.payloadPatchJson())
                        .patchedBytes();
            }

            Map<String, String> stampedHeaders = headerSanitizer.sanitizeAndStamp(
                    detail.headers(), planId, summary.dltCoordinates(), fencingToken, summary.replayHops());

            ProducerRecord<byte[], byte[]> producerRecord =
                    new ProducerRecord<>(plan.targetTopic(), detail.messageKey(), payloadToSend);
            for (Map.Entry<String, String> h : stampedHeaders.entrySet()) {
                producerRecord.headers().add(new RecordHeader(h.getKey(), h.getValue().getBytes(StandardCharsets.UTF_8)));
            }

            FaultInjectionHook hook = faultHook;
            if (hook != null) {
                hook.beforeKafkaSend(detail, fencingToken);
            }

            // Kafka I/O executes strictly OUTSIDE any database transaction!
            long timeoutMs = Math.max(1000L, properties.getReplay().getPublishTimeout().toMillis());
            SendResult<byte[], byte[]> sendResult =
                    kafkaTemplate.send(producerRecord).get(timeoutMs, TimeUnit.MILLISECONDS);
            RecordMetadata metadata = sendResult.getRecordMetadata();
            brokerAckReceived = true;

            if (hook != null && hook.simulateCrashAfterBrokerAckBeforeTx2(detail, fencingToken)) {
                // Simulated pod crash after broker ACK and before TX2 DB commit:
                // Leave row CLAIMED so expired lease sweeper transitions it to INDETERMINATE!
                outcomeLabel = "CRASHED_BEFORE_TX2";
                return ReplayOutcome.INDETERMINATE_CRASH;
            }

            // Short TX2: fenced commit by fencing_token
            boolean marked = messageRepository.markPublished(
                    summary.id(), fencingToken, metadata.partition(), metadata.offset(), Instant.now(clock));
            if (marked) {
                planRepository.incrementCounters(planId, 0, 1, 0, 0, 0, 0);
                outcomeLabel = "PUBLISHED";
                return ReplayOutcome.PUBLISHED;
            }
            outcomeLabel = "FENCE_LOST";
            return ReplayOutcome.INDETERMINATE_CRASH;
        } catch (Exception ex) {
            if (ex instanceof InterruptedException) {
                Thread.currentThread().interrupt();
            }
            KafkaPublishErrorClassifier.ClassifiedError classified =
                    KafkaPublishErrorClassifier.classify(ex, brokerAckReceived);
            if (classified.classification() == KafkaPublishErrorClassifier.Classification.DEFINITE_NOT_PUBLISHED) {
                log.warn(
                        "Definite pre-commit publish failure for message {} (plan {}): {}",
                        summary.id(),
                        planId,
                        classified.reason());
                messageRepository.markFailedPublish(
                        summary.id(), fencingToken, classified.reason(), Instant.now(clock));
                planRepository.incrementCounters(planId, 0, 0, 1, 0, 0, 0);
                outcomeLabel = "FAILED_PUBLISH";
                return ReplayOutcome.FAILED_PUBLISH;
            }
            log.warn(
                    "Ambiguous publish failure for message {} (plan {}) — transitioning fail-closed to INDETERMINATE: {}",
                    summary.id(),
                    planId,
                    classified.reason());
            if (messageRepository.markIndeterminate(
                    summary.id(), fencingToken, classified.reason(), Instant.now(clock))) {
                planRepository.incrementCounters(planId, 0, 0, 0, 1, 0, 0);
            }
            outcomeLabel = "INDETERMINATE";
            return ReplayOutcome.INDETERMINATE_CRASH;
        } finally {
            DltReplayRecordEvent jfr = new DltReplayRecordEvent();
            if (jfr.isEnabled()) {
                jfr.planId = planId.toString();
                jfr.messageId = summary.id().toString();
                jfr.stripeId = stripeId;
                jfr.targetTopic = plan.targetTopic();
                jfr.fencingToken = fencingToken;
                jfr.outcomeStatus = outcomeLabel;
                jfr.commit();
            }
        }
    }

    private void flushMerkleCheckpoint(UUID planId, List<UUID> publishedIds) {
        String merkleRoot = auditHashChain.computeMerkleRoot(publishedIds);
        String details = "{\"batchSize\":" + publishedIds.size() + ",\"firstId\":\"" + publishedIds.getFirst()
                + "\",\"lastId\":\"" + publishedIds.getLast() + "\"}";
        auditRepository.append(
                UUID.randomUUID(),
                properties.getPodId(),
                "SYSTEM",
                "BATCH_MERKLE_CHECKPOINT",
                "REPLAY_PLAN",
                planId.toString(),
                merkleRoot,
                details,
                Instant.now(clock));
    }

    private ReplayPlan finalizePlanIfAllStripesDone(UUID planId) {
        List<PlanStripeLease> stripes = stripeLeaseStore.findStripes(planId);
        boolean noActiveStripes = !stripes.isEmpty()
                && stripes.stream().noneMatch(s -> s.status() == PlanStripeLease.StripeStatus.ACTIVE);
        boolean allCompleted = !stripes.isEmpty()
                && stripes.stream().allMatch(s -> s.status() == PlanStripeLease.StripeStatus.COMPLETED);
        ReplayPlan current = planRepository.findById(planId).orElseThrow();
        boolean budgetExhausted = current.totalClaimed() >= current.maxRecords();
        if (noActiveStripes && (allCompleted || budgetExhausted) && current.status() == ReplayPlanStatus.RUNNING) {
            ReplayPlanStatus terminal = (current.totalFailed() > 0
                            || current.totalIndeterminate() > 0
                            || current.totalBlockedHol() > 0)
                    ? ReplayPlanStatus.COMPLETED_WITH_FAILURES
                    : ReplayPlanStatus.COMPLETED;
            planRepository.updateStatus(planId, ReplayPlanStatus.RUNNING, terminal, Instant.now(clock));
            return planRepository.findById(planId).orElse(current);
        }
        return current;
    }

    /**
     * Sweeps expired {@code CLAIMED} leases strictly to {@code INDETERMINATE} (never silently re-publishing!).
     */
    public List<DltMessageSummary> sweepExpiredLeases() {
        Instant now = Instant.now(clock);
        List<DltMessageSummary> swept = messageRepository.sweepExpiredLeasesToIndeterminate(now, 200);
        for (DltMessageSummary msg : swept) {
            if (msg.activePlanId() != null) {
                planRepository.incrementCounters(msg.activePlanId(), 0, 0, 0, 1, 0, 0);
            }
            DltIndeterminateRecoveryEvent jfr = new DltIndeterminateRecoveryEvent();
            if (jfr.isEnabled()) {
                jfr.messageId = msg.id().toString();
                jfr.previousLeaseOwner = msg.leaseOwner();
                jfr.fencingToken = msg.fencingToken();
                jfr.action = "SWEPT_TO_INDETERMINATE";
                jfr.commit();
            }
        }
        if (!swept.isEmpty()) {
            notifyPlanProgressed();
        }
        return swept;
    }

    private void sweepExpiredLeasesSafely() {
        try {
            sweepExpiredLeases();
        } catch (Exception ex) {
            log.debug("Indeterminate lease sweep error: {}", ex.getMessage());
        }
    }

    private void pollActivePlansSafely() {
        try {
            pollActivePlansOnce();
        } catch (Exception ex) {
            log.debug("Distributed plan poller error: {}", ex.getMessage());
        }
    }

    private void notifyPlanProgressed() {
        Runnable hook = onPlanProgressed;
        if (hook != null) {
            try {
                hook.run();
            } catch (Exception ignored) {
                // Never fail replay execution on UI SSE notification error
            }
        }
    }

    private void acquireRateLimitPermit(UUID planId, int rateLimitPerSec) {
        if (rateLimitPerSec <= 0) {
            return;
        }
        int attempts = 0;
        while (!rateLimitCoordinator.tryAcquire(planId, rateLimitPerSec) && attempts < 200) {
            attempts++;
            Duration wait = rateLimitCoordinator.suggestedWait(planId, rateLimitPerSec);
            try {
                Thread.sleep(Math.min(wait.toMillis(), 250L));
            } catch (InterruptedException ex) {
                Thread.currentThread().interrupt();
                return;
            }
        }
    }

    private enum ReplayOutcome {
        PUBLISHED,
        FAILED_PUBLISH,
        INDETERMINATE_CRASH
    }

    /**
     * Fault-injection hook used exclusively by fault-injection integration tests to deterministically
     * simulate broker failures, timeouts, or pod crashes between Kafka broker ACK and TX2 DB commit.
     */
    public interface FaultInjectionHook {
        default void beforeKafkaSend(DltMessageDetail detail, long fencingToken) {}

        default boolean simulateCrashAfterBrokerAckBeforeTx2(DltMessageDetail detail, long fencingToken) {
            return false;
        }
    }
}
