package io.github.duhanguler.dltdeck.starter.kafka;

import io.github.duhanguler.dltdeck.core.jfr.DltIndeterminateRecoveryEvent;
import io.github.duhanguler.dltdeck.core.jfr.DltReplayRecordEvent;
import io.github.duhanguler.dltdeck.core.model.DltAlertEvent;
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
import io.github.duhanguler.dltdeck.core.spi.DltDeckAlertNotifier;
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
 * Multi-pod Key-Striped Virtual-Thread Replay Executor with Crash-Safe Progressive Canary Staging.
 *
 * <p>Implements every production invariant (ADR-001, ADR-002, ADR-006, ADR-008):
 * <ol>
 *   <li>Distributed plan coordinator poller: any idle pod joins {@code CANARY_RUNNING}/{@code RUNNING}/{@code APPROVED} plans,
 *       evaluates {@code CANARY_SOAKING} soak windows, and recovers expired stripes automatically on pod crashes.</li>
 *   <li>Deterministic stripe leasing ({@code dlt_deck_plan_stripes}) using frozen {@code plan.stripeCount()},
 *       with atomic single-transaction stripe reset upon canary promotion.</li>
 *   <li>Two short DB transactions separated by Kafka I/O: TX1 atomically reserves plan {@code max_records} / canary budget,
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
    private volatile DltDeckAlertNotifier alertNotifier = DltDeckAlertNotifier.NO_OP;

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

    public void setAlertNotifier(@Nullable DltDeckAlertNotifier alertNotifier) {
        this.alertNotifier = alertNotifier == null ? DltDeckAlertNotifier.NO_OP : alertNotifier;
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
     * Evaluates {@code CANARY_SOAKING} plans (zero-tolerance canary gate + atomic single-TX promotion)
     * and discovers {@code CANARY_RUNNING}, {@code RUNNING}, and {@code APPROVED} plans with workable stripes
     * so any pod in the cluster collaborates on execution and recovers pod crashes automatically.
     */
    public int pollActivePlansOnce() {
        Instant now = Instant.now(clock);
        // 1. Evaluate soaking canary plans first so newly promoted plans are immediately picked up below.
        for (ReplayPlan soaking : planRepository.findByStatus(ReplayPlanStatus.CANARY_SOAKING)) {
            if (!inFlightPlans.contains(soaking.id())) {
                evaluateCanarySoakingPlan(soaking.id(), now);
            }
        }

        List<ReplayPlan> candidates = new ArrayList<>();
        candidates.addAll(planRepository.findByStatus(ReplayPlanStatus.CANARY_RUNNING));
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
                // Recover plans whose stripes completed just before a pod crash prior to state transition
                if (plan.status() == ReplayPlanStatus.CANARY_RUNNING || plan.status() == ReplayPlanStatus.RUNNING) {
                    finalizePlanIfAllStripesDone(planId);
                }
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
     * Executes an approved, canary-running, soaking, or running replay plan using deterministic multi-pod
     * stripe leasing and Virtual Threads.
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

        if (plan.status() == ReplayPlanStatus.CANARY_SOAKING) {
            makerCheckerPolicy.verifyPlanSpecIntegrity(plan, null);
            ReplayPlan evaluated = evaluateCanarySoakingPlan(planId, Instant.now(clock));
            if (evaluated.status() != ReplayPlanStatus.RUNNING) {
                return evaluated;
            }
            plan = evaluated;
        }

        makerCheckerPolicy.verifyExecutionIntegrity(plan);
        targetTopicValidator.validateReplayTarget(plan.targetTopic());

        int stripeCount = Math.max(1, plan.stripeCount());
        stripeLeaseStore.initializeStripes(planId, stripeCount);
        if (plan.status() == ReplayPlanStatus.APPROVED) {
            ReplayPlanStatus initialExecStatus =
                    (plan.hasCanaryStage() && !plan.canaryPassed())
                            ? ReplayPlanStatus.CANARY_RUNNING
                            : ReplayPlanStatus.RUNNING;
            planRepository.updateStatus(planId, ReplayPlanStatus.APPROVED, initialExecStatus, null);
        }

        final ReplayPlan execPlan = plan;
        int concurrency = Math.min(stripeCount, Math.max(1, properties.getReplay().getMaxConcurrentStripes()));
        List<Future<?>> futures = new ArrayList<>(concurrency);
        for (int i = 0; i < concurrency; i++) {
            int workerIdx = i;
            futures.add(stripeVirtualExecutor.submit(
                    () -> runStripeWorkerLoop(execPlan, workerPodId + "-w" + workerIdx, stripeCount)));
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
            if (latest == null
                    || (latest.status() != ReplayPlanStatus.RUNNING
                            && latest.status() != ReplayPlanStatus.CANARY_RUNNING)) {
                return;
            }
            int effectiveCap = latest.status() == ReplayPlanStatus.CANARY_RUNNING
                    ? latest.effectiveCanaryTargetClaimed()
                    : latest.maxRecords();
            if (latest.totalClaimed() >= effectiveCap) {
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
                if (latest == null
                        || (latest.status() != ReplayPlanStatus.RUNNING
                                && latest.status() != ReplayPlanStatus.CANARY_RUNNING)) {
                    stripePaused = true;
                    break;
                }
                boolean canaryPhase = latest.status() == ReplayPlanStatus.CANARY_RUNNING;
                int effectiveCap = canaryPhase ? latest.effectiveCanaryTargetClaimed() : latest.maxRecords();
                int remainingBudget = Math.max(0, effectiveCap - latest.totalClaimed());
                if (remainingBudget <= 0) {
                    break;
                }

                if (canaryPhase) {
                    int canaryErrors = computeCanaryErrors(latest);
                    if (canaryErrors > latest.canaryMaxFailures()) {
                        tripCanaryFailure(latest, canaryErrors);
                        stripePaused = true;
                        break;
                    }
                } else if (blastRadiusCoordinator.evaluate(planId).tripped()) {
                    if (planRepository.updateStatus(
                            planId, ReplayPlanStatus.RUNNING, ReplayPlanStatus.PAUSED_BLAST_RADIUS, null)) {
                        stripeLeaseStore.pauseAllStripes(planId);
                        emitBlastRadiusAlert(latest);
                    }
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

                    // Short TX1: atomically reserve plan/canary budget + claim record + fencing_token++ (commits BEFORE Kafka I/O!)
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
                        if (check == null
                                || (check.status() != ReplayPlanStatus.RUNNING
                                        && check.status() != ReplayPlanStatus.CANARY_RUNNING)) {
                            stripePaused = true;
                            break;
                        }
                        int cap = check.status() == ReplayPlanStatus.CANARY_RUNNING
                                ? check.effectiveCanaryTargetClaimed()
                                : check.maxRecords();
                        if (check.totalClaimed() >= cap) {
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
                            flushMerkleCheckpoint(plan, merkleBatch);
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
                        if (canaryPhase) {
                            ReplayPlan refreshed = planRepository.findById(planId).orElse(null);
                            if (refreshed != null && refreshed.status() == ReplayPlanStatus.CANARY_RUNNING) {
                                int canaryErrors = computeCanaryErrors(refreshed);
                                if (canaryErrors > refreshed.canaryMaxFailures()) {
                                    tripCanaryFailure(refreshed, canaryErrors);
                                    stripePaused = true;
                                    break;
                                }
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
                flushMerkleCheckpoint(plan, merkleBatch);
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
                emitIndeterminateAlert(summary, planId, classified.reason());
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

    private void flushMerkleCheckpoint(ReplayPlan plan, List<UUID> publishedIds) {
        String merkleRoot = auditHashChain.computeMerkleRoot(publishedIds);
        String details = "{\"batchSize\":" + publishedIds.size() + ",\"firstId\":\"" + publishedIds.getFirst()
                + "\",\"lastId\":\"" + publishedIds.getLast() + "\"}";
        auditRepository.append(
                UUID.randomUUID(),
                properties.getPodId(),
                "SYSTEM",
                "BATCH_MERKLE_CHECKPOINT",
                "REPLAY_PLAN",
                plan.id().toString(),
                merkleRoot,
                details,
                Instant.now(clock),
                plan.dltTopicFilter());
    }

    private ReplayPlan finalizePlanIfAllStripesDone(UUID planId) {
        List<PlanStripeLease> stripes = stripeLeaseStore.findStripes(planId);
        boolean noActiveStripes = !stripes.isEmpty()
                && stripes.stream().noneMatch(s -> s.status() == PlanStripeLease.StripeStatus.ACTIVE);
        boolean allCompleted = !stripes.isEmpty()
                && stripes.stream().allMatch(s -> s.status() == PlanStripeLease.StripeStatus.COMPLETED);
        ReplayPlan current = planRepository.findById(planId).orElseThrow();

        if (current.status() == ReplayPlanStatus.CANARY_RUNNING) {
            int canaryErrors = computeCanaryErrors(current);
            if (canaryErrors > current.canaryMaxFailures()) {
                tripCanaryFailure(current, canaryErrors);
                return planRepository.findById(planId).orElse(current);
            }
            boolean canaryCapReached = current.totalClaimed() >= current.effectiveCanaryTargetClaimed();
            if (noActiveStripes && (allCompleted || canaryCapReached)) {
                Instant now = Instant.now(clock);
                Instant soakUntil = now.plusSeconds(Math.max(0, current.canarySoakSeconds()));
                if (planRepository.enterCanarySoaking(planId, soakUntil, current.canaryBaselineReDlt())) {
                    auditCanaryTransition(
                            current,
                            "CANARY_SOAKING_STARTED",
                            "{\"canaryClaimed\":" + current.totalClaimed() + ",\"soakSeconds\":"
                                    + current.canarySoakSeconds() + ",\"soakUntil\":\"" + soakUntil + "\"}");
                    if (current.canarySoakSeconds() == 0) {
                        return evaluateCanarySoakingPlan(planId, now);
                    }
                }
                return planRepository.findById(planId).orElse(current);
            }
            return current;
        }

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
     * Evaluates a soaking canary plan under the zero-tolerance canary gate; promotes atomically
     * (with single-TX reset of all stripes back to PENDING) once {@code now >= canarySoakUntil}.
     */
    public ReplayPlan evaluateCanarySoakingPlan(UUID planId, Instant now) {
        ReplayPlan latest = planRepository.findById(planId).orElseThrow();
        if (latest.status() != ReplayPlanStatus.CANARY_SOAKING) {
            return latest;
        }
        int canaryErrors = computeCanaryErrors(latest);
        if (canaryErrors > latest.canaryMaxFailures()) {
            tripCanaryFailure(latest, canaryErrors);
            return planRepository.findById(planId).orElse(latest);
        }
        Instant soakUntil = latest.canarySoakUntil();
        if (soakUntil == null || !now.isBefore(soakUntil)) {
            boolean promoted = planRepository.promoteCanaryToRunningAndResetStripes(planId, now);
            if (promoted) {
                auditCanaryTransition(
                        latest,
                        "CANARY_PROMOTED",
                        "{\"canaryClaimed\":" + latest.totalClaimed() + ",\"canaryMaxFailures\":"
                                + latest.canaryMaxFailures() + "}");
                emitAlert(new DltAlertEvent(
                        UUID.randomUUID(),
                        DltAlertEvent.AlertType.PLAN_CANARY_PROMOTED,
                        DltAlertEvent.AlertSeverity.INFO,
                        "canary-promoted:" + planId,
                        "Canary passed for replay plan '" + latest.name() + "'",
                        "Canary soak completed cleanly (" + latest.totalClaimed()
                                + " canary records, 0 excess errors). Full batch replay promoted.",
                        latest.dltTopicFilter(),
                        planId,
                        Map.of(
                                "planName", latest.name(),
                                "targetTopic", latest.targetTopic(),
                                "canaryClaimed", Integer.toString(latest.totalClaimed())),
                        now));
                notifyPlanProgressed();
            }
        }
        return planRepository.findById(planId).orElse(latest);
    }

    private int computeCanaryErrors(ReplayPlan plan) {
        int reDltDelta = Math.max(0, plan.totalReDlt() - plan.canaryBaselineReDlt());
        return reDltDelta + plan.totalFailed() + plan.totalIndeterminate();
    }

    private void tripCanaryFailure(ReplayPlan plan, int observedErrors) {
        boolean paused = planRepository.updateStatus(
                plan.id(), plan.status(), ReplayPlanStatus.PAUSED_BLAST_RADIUS, null);
        if (!paused) {
            return;
        }
        stripeLeaseStore.pauseAllStripes(plan.id());
        auditCanaryTransition(
                plan,
                "CANARY_FAILED",
                "{\"observedErrors\":" + observedErrors + ",\"canaryMaxFailures\":" + plan.canaryMaxFailures()
                        + ",\"previousStatus\":\"" + plan.status().name() + "\"}");
        emitAlert(new DltAlertEvent(
                UUID.randomUUID(),
                DltAlertEvent.AlertType.PLAN_CANARY_FAILED,
                DltAlertEvent.AlertSeverity.CRITICAL,
                "canary-failed:" + plan.id(),
                "Canary failed for replay plan '" + plan.name() + "'",
                "Observed " + observedErrors + " canary error(s) (max allowed: " + plan.canaryMaxFailures()
                        + "). Plan paused fail-closed in PAUSED_BLAST_RADIUS.",
                plan.dltTopicFilter(),
                plan.id(),
                Map.of(
                        "planName", plan.name(),
                        "targetTopic", plan.targetTopic(),
                        "observedErrors", Integer.toString(observedErrors),
                        "maxAllowed", Integer.toString(plan.canaryMaxFailures())),
                Instant.now(clock)));
        notifyPlanProgressed();
    }

    private void auditCanaryTransition(ReplayPlan plan, String action, String detailsJson) {
        auditRepository.append(
                UUID.randomUUID(),
                properties.getPodId(),
                "SYSTEM",
                action,
                "REPLAY_PLAN",
                plan.id().toString(),
                null,
                detailsJson,
                Instant.now(clock),
                plan.dltTopicFilter());
    }

    private void emitBlastRadiusAlert(ReplayPlan plan) {
        emitAlert(new DltAlertEvent(
                UUID.randomUUID(),
                DltAlertEvent.AlertType.BLAST_RADIUS_TRIPPED,
                DltAlertEvent.AlertSeverity.CRITICAL,
                "blast-radius:" + plan.id(),
                "Blast-radius circuit breaker tripped for plan '" + plan.name() + "'",
                "Replay plan paused automatically after excessive correlated re-DLTs (reDlt=" + plan.totalReDlt()
                        + ", published=" + plan.totalPublished() + ").",
                plan.dltTopicFilter(),
                plan.id(),
                Map.of(
                        "planName", plan.name(),
                        "targetTopic", plan.targetTopic(),
                        "totalReDlt", Integer.toString(plan.totalReDlt()),
                        "totalPublished", Integer.toString(plan.totalPublished())),
                Instant.now(clock)));
    }

    private void emitIndeterminateAlert(DltMessageSummary summary, @Nullable UUID planId, String reason) {
        emitAlert(new DltAlertEvent(
                UUID.randomUUID(),
                DltAlertEvent.AlertType.INDETERMINATE_DETECTED,
                DltAlertEvent.AlertSeverity.CRITICAL,
                "indeterminate:" + summary.dltTopic() + ":" + (planId == null ? summary.id() : planId),
                "INDETERMINATE replay record detected on " + summary.dltTopic(),
                "Message " + summary.id() + " transitioned fail-closed to INDETERMINATE: " + reason,
                summary.dltTopic(),
                planId,
                Map.of("messageId", summary.id().toString(), "coordinates", summary.dltCoordinates().toString()),
                Instant.now(clock)));
    }

    private void emitAlert(DltAlertEvent event) {
        try {
            alertNotifier.notify(event);
        } catch (Exception ex) {
            log.debug("Alert dispatch skipped: {}", ex.getMessage());
        }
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
            emitIndeterminateAlert(msg, msg.activePlanId(), "Expired CLAIMED lease swept fail-closed");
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
