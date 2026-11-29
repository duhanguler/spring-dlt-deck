package io.github.duhanguler.dltdeck.storage.jdbc.repository;

import io.github.duhanguler.dltdeck.core.policy.AuditHashChain;
import io.github.duhanguler.dltdeck.core.spi.IdempotencyKeyStore;
import io.github.duhanguler.dltdeck.storage.jdbc.migration.DltDeckDatabaseDialect;
import java.sql.Timestamp;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import javax.sql.DataSource;
import org.springframework.dao.DuplicateKeyException;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.jdbc.datasource.DataSourceTransactionManager;
import org.springframework.transaction.support.TransactionTemplate;

/**
 * Persistent JDBC {@link IdempotencyKeyStore} backed by {@code dlt_deck_idempotency_keys}.
 * Survives pod restarts and coordinates consumer-side deduplication across multi-pod deployments.
 */
public final class JdbcIdempotencyKeyStore implements IdempotencyKeyStore {

    private final JdbcClient jdbcClient;
    private final TransactionTemplate txTemplate;
    private final DltDeckDatabaseDialect dialect;
    private final Clock clock;
    private final Duration keyTtl;

    public JdbcIdempotencyKeyStore(
            DataSource dataSource, DltDeckDatabaseDialect dialect, Clock clock, Duration keyTtl) {
        if (keyTtl.isNegative() || keyTtl.isZero()) {
            throw new IllegalArgumentException("keyTtl must be positive");
        }
        this.jdbcClient = JdbcClient.create(dataSource);
        this.txTemplate = new TransactionTemplate(new DataSourceTransactionManager(dataSource));
        this.dialect = dialect;
        this.clock = clock;
        this.keyTtl = keyTtl;
    }

    @Override
    public boolean markIfAbsent(String idempotencyKey) {
        Instant now = AuditHashChain.normalizeTimestamp(Instant.now(clock));
        Instant expiresAt = AuditHashChain.normalizeTimestamp(now.plus(keyTtl));
        Timestamp nowTs = Timestamp.from(now);
        Timestamp expTs = Timestamp.from(expiresAt);

        if (dialect == DltDeckDatabaseDialect.POSTGRESQL) {
            Boolean inserted = txTemplate.execute(_ -> jdbcClient
                            .sql("""
                                    INSERT INTO dlt_deck_idempotency_keys (idempotency_key, created_at, expires_at)
                                    VALUES (:key, :createdAt, :expiresAt)
                                    ON CONFLICT (idempotency_key) DO NOTHING
                                    """)
                            .param("key", idempotencyKey)
                            .param("createdAt", nowTs)
                            .param("expiresAt", expTs)
                            .update()
                    > 0);
            return Boolean.TRUE.equals(inserted);
        }

        try {
            Boolean inserted = txTemplate.execute(_ -> jdbcClient
                            .sql("""
                                    INSERT INTO dlt_deck_idempotency_keys (idempotency_key, created_at, expires_at)
                                    VALUES (:key, :createdAt, :expiresAt)
                                    """)
                            .param("key", idempotencyKey)
                            .param("createdAt", nowTs)
                            .param("expiresAt", expTs)
                            .update()
                    > 0);
            return Boolean.TRUE.equals(inserted);
        } catch (DuplicateKeyException duplicate) {
            return false;
        }
    }

    @Override
    public int purgeExpired(Instant now, int batchLimit) {
        Integer deleted = txTemplate.execute(_ -> jdbcClient
                .sql("""
                        DELETE FROM dlt_deck_idempotency_keys
                        WHERE idempotency_key IN (
                            SELECT idempotency_key FROM dlt_deck_idempotency_keys
                            WHERE expires_at < :now
                            ORDER BY expires_at ASC
                            LIMIT :limit
                        )
                        """)
                .param("now", Timestamp.from(AuditHashChain.normalizeTimestamp(now)))
                .param("limit", Math.clamp(batchLimit, 1, 5000))
                .update());
        return deleted == null ? 0 : deleted;
    }
}
