package io.github.duhanguler.dltdeck.core.model;

import java.time.Duration;
import java.time.Instant;
import org.jspecify.annotations.Nullable;

/**
 * Single-query aggregate counters and SLO age telemetry for the DLT hot index.
 */
public record MessageAggregateStats(
        long totalMessages,
        long actionableMessages,
        long indeterminateCount,
        long blockedHolCount,
        long quarantinedCount,
        int distinctClusterCount,
        @Nullable Instant oldestUnprocessedIngestedAt) {

    public static MessageAggregateStats empty() {
        return new MessageAggregateStats(0L, 0L, 0L, 0L, 0L, 0, null);
    }

    public double oldestUnprocessedAgeSeconds(Instant now) {
        if (oldestUnprocessedIngestedAt == null) {
            return 0.0;
        }
        long millis = Duration.between(oldestUnprocessedIngestedAt, now).toMillis();
        return millis <= 0L ? 0.0 : millis / 1000.0;
    }
}
