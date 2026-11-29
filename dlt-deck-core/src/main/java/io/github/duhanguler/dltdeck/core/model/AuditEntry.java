package io.github.duhanguler.dltdeck.core.model;

import java.time.Instant;
import java.util.UUID;
import org.jspecify.annotations.Nullable;

public record AuditEntry(
        long sequenceNo,
        UUID eventId,
        String actor,
        String actorRole,
        String action,
        String targetType,
        String targetId,
        @Nullable String merkleRoot,
        String detailsJson,
        String prevHash,
        String entryHash,
        Instant createdAt,
        @Nullable String dltTopic) {

    public AuditEntry(
            long sequenceNo,
            UUID eventId,
            String actor,
            String actorRole,
            String action,
            String targetType,
            String targetId,
            @Nullable String merkleRoot,
            String detailsJson,
            String prevHash,
            String entryHash,
            Instant createdAt) {
        this(
                sequenceNo,
                eventId,
                actor,
                actorRole,
                action,
                targetType,
                targetId,
                merkleRoot,
                detailsJson,
                prevHash,
                entryHash,
                createdAt,
                null);
    }
}
