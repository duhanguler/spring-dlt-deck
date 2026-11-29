package io.github.duhanguler.dltdeck.core.model;

import java.time.Instant;
import java.util.Map;
import java.util.Objects;
import java.util.UUID;
import org.jspecify.annotations.Nullable;

/**
 * Immutable incident &amp; governance alert event dispatched through {@link io.github.duhanguler.dltdeck.core.spi.DltDeckAlertNotifier}.
 */
public record DltAlertEvent(
        UUID eventId,
        AlertType type,
        AlertSeverity severity,
        String dedupKey,
        String title,
        String summary,
        @Nullable String dltTopic,
        @Nullable UUID planId,
        Map<String, String> metadata,
        Instant occurredAt) {

    public enum AlertType {
        CLUSTER_SPIKE,
        PLAN_PENDING_APPROVAL,
        PLAN_CANARY_PROMOTED,
        PLAN_CANARY_FAILED,
        BLAST_RADIUS_TRIPPED,
        INDETERMINATE_DETECTED,
        INGESTION_DEGRADED,
        BULK_ACTION_EXECUTED,
        TEST_ALERT
    }

    public enum AlertSeverity {
        INFO(0),
        WARN(1),
        CRITICAL(2);

        private final int rank;

        AlertSeverity(int rank) {
            this.rank = rank;
        }

        public boolean isAtLeast(AlertSeverity minSeverity) {
            return this.rank >= minSeverity.rank;
        }
    }

    public DltAlertEvent {
        Objects.requireNonNull(eventId, "eventId must not be null");
        Objects.requireNonNull(type, "type must not be null");
        Objects.requireNonNull(severity, "severity must not be null");
        if (dedupKey == null || dedupKey.isBlank()) {
            throw new IllegalArgumentException("dedupKey must not be blank");
        }
        if (title == null || title.isBlank()) {
            throw new IllegalArgumentException("title must not be blank");
        }
        if (summary == null || summary.isBlank()) {
            throw new IllegalArgumentException("summary must not be blank");
        }
        Objects.requireNonNull(occurredAt, "occurredAt must not be null");
        metadata = metadata == null ? Map.of() : Map.copyOf(metadata);
    }
}
