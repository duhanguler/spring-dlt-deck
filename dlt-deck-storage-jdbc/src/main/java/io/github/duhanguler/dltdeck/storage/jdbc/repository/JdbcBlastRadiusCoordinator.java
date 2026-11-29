package io.github.duhanguler.dltdeck.storage.jdbc.repository;

import io.github.duhanguler.dltdeck.core.policy.AuditHashChain;
import io.github.duhanguler.dltdeck.core.policy.BlastRadiusGuard;
import io.github.duhanguler.dltdeck.core.spi.BlastRadiusCoordinator;
import java.sql.Timestamp;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.UUID;
import javax.sql.DataSource;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.jdbc.datasource.DataSourceTransactionManager;
import org.springframework.transaction.support.TransactionTemplate;

/**
 * JDBC-backed cluster-wide sliding-window blast-radius coordinator.
 * Enables multi-pod re-DLT correlation even in deployments without Redis.
 */
public final class JdbcBlastRadiusCoordinator implements BlastRadiusCoordinator {

    private final JdbcClient jdbcClient;
    private final TransactionTemplate txTemplate;
    private final Clock clock;
    private final int windowSize;
    private final double maxReDltRatio;
    private final Duration retentionWindow;

    public JdbcBlastRadiusCoordinator(
            DataSource dataSource,
            Clock clock,
            int windowSize,
            double maxReDltRatio,
            Duration retentionWindow) {
        BlastRadiusGuard.validateConfig(windowSize, maxReDltRatio, retentionWindow);
        this.jdbcClient = JdbcClient.create(dataSource);
        this.txTemplate = new TransactionTemplate(new DataSourceTransactionManager(dataSource));
        this.clock = clock;
        this.windowSize = windowSize;
        this.maxReDltRatio = maxReDltRatio;
        this.retentionWindow = retentionWindow;
    }

    @Override
    public BlastRadiusGuard.BlastRadiusDecision recordPublished(UUID planId) {
        return recordAndEvaluate(planId, false);
    }

    @Override
    public BlastRadiusGuard.BlastRadiusDecision recordCorrelatedReDlt(UUID planId) {
        return recordAndEvaluate(planId, true);
    }

    @Override
    public BlastRadiusGuard.BlastRadiusDecision evaluate(UUID planId) {
        Instant now = AuditHashChain.normalizeTimestamp(Instant.now(clock));
        List<Boolean> ordered = fetchRecentFlags(planId, now.minus(retentionWindow));
        return BlastRadiusGuard.evaluateFlags(planId, ordered, windowSize, maxReDltRatio);
    }

    @Override
    public void reset(UUID planId) {
        txTemplate.executeWithoutResult(_ -> jdbcClient
                .sql("DELETE FROM dlt_deck_blast_radius_events WHERE plan_id = :planId")
                .param("planId", planId)
                .update());
    }

    public int purgeOlderThan(Instant cutoff, int batchLimit) {
        Integer deleted = txTemplate.execute(_ -> jdbcClient
                .sql("""
                        DELETE FROM dlt_deck_blast_radius_events
                        WHERE id IN (
                            SELECT id FROM dlt_deck_blast_radius_events
                            WHERE recorded_at < :cutoff
                            ORDER BY recorded_at ASC, id ASC
                            LIMIT :limit
                        )
                        """)
                .param("cutoff", Timestamp.from(AuditHashChain.normalizeTimestamp(cutoff)))
                .param("limit", Math.clamp(batchLimit, 1, 5000))
                .update());
        return deleted == null ? 0 : deleted;
    }

    private BlastRadiusGuard.BlastRadiusDecision recordAndEvaluate(UUID planId, boolean isReDlt) {
        Instant now = AuditHashChain.normalizeTimestamp(Instant.now(clock));
        txTemplate.executeWithoutResult(_ -> jdbcClient
                .sql("""
                        INSERT INTO dlt_deck_blast_radius_events (plan_id, is_re_dlt, recorded_at)
                        VALUES (:planId, :reDlt, :recordedAt)
                        """)
                .param("planId", planId)
                .param("reDlt", isReDlt)
                .param("recordedAt", Timestamp.from(now))
                .update());
        List<Boolean> ordered = fetchRecentFlags(planId, now.minus(retentionWindow));
        return BlastRadiusGuard.evaluateFlags(planId, ordered, windowSize, maxReDltRatio);
    }

    private List<Boolean> fetchRecentFlags(UUID planId, Instant cutoff) {
        int maxHistory = windowSize * 4;
        List<Boolean> newestFirst = jdbcClient
                .sql("""
                        SELECT is_re_dlt FROM dlt_deck_blast_radius_events
                        WHERE plan_id = :planId AND recorded_at >= :cutoff
                        ORDER BY recorded_at DESC, id DESC
                        LIMIT :limit
                        """)
                .param("planId", planId)
                .param("cutoff", Timestamp.from(AuditHashChain.normalizeTimestamp(cutoff)))
                .param("limit", maxHistory)
                .query((rs, _) -> rs.getBoolean("is_re_dlt"))
                .list();
        List<Boolean> oldestFirst = new ArrayList<>(newestFirst);
        Collections.reverse(oldestFirst);
        return oldestFirst;
    }
}
