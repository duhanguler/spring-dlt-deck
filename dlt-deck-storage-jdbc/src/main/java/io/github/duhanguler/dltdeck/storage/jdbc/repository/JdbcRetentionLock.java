package io.github.duhanguler.dltdeck.storage.jdbc.repository;

import io.github.duhanguler.dltdeck.storage.jdbc.migration.DltDeckDatabaseDialect;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.Supplier;
import javax.sql.DataSource;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Non-blocking cluster-wide lock for background maintenance jobs (such as batched retention purge).
 * Uses {@code pg_try_advisory_lock(hashtext(?))} on PostgreSQL so at most one pod runs cleanup at a time.
 */
public final class JdbcRetentionLock {

    private static final Logger log = LoggerFactory.getLogger(JdbcRetentionLock.class);
    private static final ReentrantLock IN_JVM_LOCK = new ReentrantLock();

    private final DataSource dataSource;
    private final DltDeckDatabaseDialect dialect;
    private final String lockKey;

    public JdbcRetentionLock(DataSource dataSource, DltDeckDatabaseDialect dialect) {
        this(dataSource, dialect, "dlt_deck_retention_purge");
    }

    public JdbcRetentionLock(DataSource dataSource, DltDeckDatabaseDialect dialect, String lockKey) {
        this.dataSource = dataSource;
        this.dialect = dialect;
        this.lockKey = lockKey;
    }

    /**
     * Attempts to acquire the cluster lock without blocking and runs {@code action} if acquired.
     *
     * @return {@code true} if the lock was acquired and {@code action} ran, {@code false} if another pod holds it.
     */
    public boolean tryExecuteLocked(Runnable action) {
        return tryExecuteLocked(() -> {
            action.run();
            return Boolean.TRUE;
        });
    }

    public boolean tryExecuteLocked(Supplier<Boolean> action) {
        if (dialect != DltDeckDatabaseDialect.POSTGRESQL) {
            if (!IN_JVM_LOCK.tryLock()) {
                return false;
            }
            try {
                return Boolean.TRUE.equals(action.get());
            } finally {
                IN_JVM_LOCK.unlock();
            }
        }

        try (Connection conn = dataSource.getConnection()) {
            boolean acquired = false;
            try (PreparedStatement ps = conn.prepareStatement("SELECT pg_try_advisory_lock(hashtext(?))")) {
                ps.setString(1, lockKey);
                try (ResultSet rs = ps.executeQuery()) {
                    if (rs.next()) {
                        acquired = rs.getBoolean(1);
                    }
                }
            }
            if (!acquired) {
                return false;
            }
            try {
                return Boolean.TRUE.equals(action.get());
            } finally {
                try (PreparedStatement unlock = conn.prepareStatement("SELECT pg_advisory_unlock(hashtext(?))")) {
                    unlock.setString(1, lockKey);
                    unlock.execute();
                } catch (SQLException ex) {
                    log.warn("Failed to release PostgreSQL advisory lock '{}'", lockKey, ex);
                }
            }
        } catch (SQLException ex) {
            log.warn("Could not acquire PostgreSQL advisory lock '{}': {}", lockKey, ex.getMessage());
            return false;
        }
    }
}
