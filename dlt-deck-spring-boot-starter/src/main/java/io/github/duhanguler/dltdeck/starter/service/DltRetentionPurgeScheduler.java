package io.github.duhanguler.dltdeck.starter.service;

import io.github.duhanguler.dltdeck.core.model.MessageStatus;
import io.github.duhanguler.dltdeck.core.spi.DltMessageRepository;
import io.github.duhanguler.dltdeck.core.spi.IdempotencyKeyStore;
import io.github.duhanguler.dltdeck.starter.config.DltDeckProperties;
import io.github.duhanguler.dltdeck.storage.jdbc.repository.JdbcBlastRadiusCoordinator;
import io.github.duhanguler.dltdeck.storage.jdbc.repository.JdbcRetentionLock;
import java.time.Clock;
import java.time.Instant;
import java.util.EnumSet;
import java.util.Set;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import org.jspecify.annotations.Nullable;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.context.SmartLifecycle;

/**
 * Advisory-locked background retention purge scheduler.
 *
 * <p>Guarantees:
 * <ul>
 *   <li>At most one pod purges at a time via {@link JdbcRetentionLock} ({@code pg_try_advisory_lock}).</li>
 *   <li>When {@code retentionPurgeTerminalOnly=true} (default), NEVER deletes active {@code CLAIMED}
 *       or unresolved {@code INDETERMINATE} / {@code NEW} / {@code FAILED_PUBLISH} / {@code BLOCKED_BY_PRIOR_KEY_FAILURE} records.</li>
 *   <li>Also cleans up expired {@link IdempotencyKeyStore} rows and old JDBC blast-radius event rows in bounded batches.</li>
 * </ul>
 */
public final class DltRetentionPurgeScheduler implements SmartLifecycle {

    private static final Logger log = LoggerFactory.getLogger(DltRetentionPurgeScheduler.class);
    private static final int MAX_BATCHES_PER_TICK = 10;
    public static final Set<MessageStatus> TERMINAL_PURGE_STATUSES =
            Set.copyOf(EnumSet.of(MessageStatus.PUBLISHED, MessageStatus.DISCARDED, MessageStatus.QUARANTINED));

    private final DltMessageRepository messageRepository;
    private final JdbcRetentionLock retentionLock;
    private final @Nullable IdempotencyKeyStore idempotencyKeyStore;
    private final @Nullable JdbcBlastRadiusCoordinator jdbcBlastRadiusCoordinator;
    private final DltDeckProperties properties;
    private final Clock clock;

    private final AtomicBoolean running = new AtomicBoolean(false);
    private final AtomicLong totalMessagesPurged = new AtomicLong(0L);
    private final ScheduledExecutorService scheduler =
            Executors.newSingleThreadScheduledExecutor(r -> Thread.ofVirtual().name("dlt-deck-retention").unstarted(r));

    public DltRetentionPurgeScheduler(
            DltMessageRepository messageRepository,
            JdbcRetentionLock retentionLock,
            @Nullable IdempotencyKeyStore idempotencyKeyStore,
            @Nullable JdbcBlastRadiusCoordinator jdbcBlastRadiusCoordinator,
            DltDeckProperties properties,
            Clock clock) {
        this.messageRepository = messageRepository;
        this.retentionLock = retentionLock;
        this.idempotencyKeyStore = idempotencyKeyStore;
        this.jdbcBlastRadiusCoordinator = jdbcBlastRadiusCoordinator;
        this.properties = properties;
        this.clock = clock;
    }

    @Override
    public void start() {
        if (!properties.getStorage().isRetentionPurgeEnabled()) {
            log.info("spring-dlt-deck scheduled retention purge is disabled");
            return;
        }
        if (!running.compareAndSet(false, true)) {
            return;
        }
        long intervalMs = Math.max(10_000L, properties.getStorage().getRetentionPurgeInterval().toMillis());
        var _ = scheduler.scheduleWithFixedDelay(this::runPurgeCycleSafely, intervalMs, intervalMs, TimeUnit.MILLISECONDS);
        log.info(
                "Started spring-dlt-deck retention purge scheduler (ttl={}, interval={}, terminalOnly={})",
                properties.getStorage().getRetentionTtl(),
                properties.getStorage().getRetentionPurgeInterval(),
                properties.getStorage().isRetentionPurgeTerminalOnly());
    }

    @Override
    public void stop() {
        if (!running.compareAndSet(true, false)) {
            return;
        }
        scheduler.shutdownNow();
    }

    @Override
    public boolean isRunning() {
        return running.get();
    }

    @Override
    public int getPhase() {
        return Integer.MAX_VALUE - 20;
    }

    public long totalMessagesPurged() {
        return totalMessagesPurged.get();
    }

    /**
     * Executes a single advisory-locked retention purge cycle and returns the total number of messages deleted.
     */
    public int runPurgeCycle() {
        int[] purgedCount = {0};
        boolean ran = retentionLock.tryExecuteLocked(() -> {
            Instant now = Instant.now(clock);
            var storage = properties.getStorage();
            Instant msgCutoff = now.minus(storage.getRetentionTtl());
            int batchSize = Math.clamp(storage.getRetentionPurgeBatchSize(), 1, 5000);
            boolean terminalOnly = storage.isRetentionPurgeTerminalOnly();

            int msgDeletedTotal = 0;
            for (int b = 0; b < MAX_BATCHES_PER_TICK; b++) {
                int deleted = terminalOnly
                        ? messageRepository.purgeOlderThan(msgCutoff, TERMINAL_PURGE_STATUSES, batchSize)
                        : messageRepository.purgeOlderThan(msgCutoff, batchSize);
                msgDeletedTotal += deleted;
                if (deleted < batchSize) {
                    break;
                }
            }
            purgedCount[0] = msgDeletedTotal;
            totalMessagesPurged.addAndGet(msgDeletedTotal);

            int idemDeleted = 0;
            if (idempotencyKeyStore != null) {
                for (int b = 0; b < MAX_BATCHES_PER_TICK; b++) {
                    int d = idempotencyKeyStore.purgeExpired(now, batchSize);
                    idemDeleted += d;
                    if (d < batchSize) {
                        break;
                    }
                }
            }

            int brDeleted = 0;
            if (jdbcBlastRadiusCoordinator != null) {
                Instant brCutoff = now.minus(properties.getReplay().getBlastRadiusRetentionWindow().multipliedBy(2));
                brDeleted = jdbcBlastRadiusCoordinator.purgeOlderThan(brCutoff, batchSize);
            }

            if (msgDeletedTotal > 0 || idemDeleted > 0 || brDeleted > 0) {
                log.info(
                        "spring-dlt-deck retention purge completed: messages={}, idempotencyKeys={}, blastRadiusEvents={}",
                        msgDeletedTotal,
                        idemDeleted,
                        brDeleted);
            }
        });
        return ran ? purgedCount[0] : 0;
    }

    private void runPurgeCycleSafely() {
        try {
            runPurgeCycle();
        } catch (Exception ex) {
            log.warn("spring-dlt-deck retention purge cycle failed: {}", ex.getMessage());
        }
    }
}
