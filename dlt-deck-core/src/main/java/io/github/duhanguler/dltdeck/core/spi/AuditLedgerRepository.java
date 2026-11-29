package io.github.duhanguler.dltdeck.core.spi;

import io.github.duhanguler.dltdeck.core.model.AuditChainVerification;
import io.github.duhanguler.dltdeck.core.model.AuditEntry;
import java.time.Instant;
import java.util.List;
import java.util.Set;
import java.util.UUID;
import org.jspecify.annotations.Nullable;

public interface AuditLedgerRepository {

    AuditEntry append(
            UUID eventId,
            String actor,
            String actorRole,
            String action,
            String targetType,
            String targetId,
            @Nullable String merkleRoot,
            String detailsJson,
            Instant createdAt);

    default AuditEntry append(
            UUID eventId,
            String actor,
            String actorRole,
            String action,
            String targetType,
            String targetId,
            @Nullable String merkleRoot,
            String detailsJson,
            Instant createdAt,
            @Nullable String dltTopic) {
        return append(eventId, actor, actorRole, action, targetType, targetId, merkleRoot, detailsJson, createdAt);
    }

    List<AuditEntry> listRecent(int limit);

    default List<AuditEntry> listRecentForTopics(Set<String> allowedTopics, int limit) {
        return allowedTopics.isEmpty() ? List.of() : listRecent(limit);
    }

    List<AuditEntry> findAllOrdered();

    AuditChainVerification verifyIntegrity();
}
