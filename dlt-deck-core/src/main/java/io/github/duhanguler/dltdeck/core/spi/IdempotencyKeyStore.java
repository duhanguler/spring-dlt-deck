package io.github.duhanguler.dltdeck.core.spi;

import java.time.Instant;

/**
 * Hexagonal SPI for consumer-side replay deduplication keyed by {@code x-dlt-deck-idempotency-key}.
 * Implementations may be in-memory, JDBC-backed, or Redis-backed.
 */
@FunctionalInterface
public interface IdempotencyKeyStore {

    /**
     * Atomically records {@code idempotencyKey} if absent.
     *
     * @return {@code true} if the key was newly recorded (caller should process), or {@code false} if already seen.
     */
    boolean markIfAbsent(String idempotencyKey);

    /**
     * Optional periodic cleanup of expired idempotency entries.
     */
    default int purgeExpired(Instant now, int batchLimit) {
        return 0;
    }
}
