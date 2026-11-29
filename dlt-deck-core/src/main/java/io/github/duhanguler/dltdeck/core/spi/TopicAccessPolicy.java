package io.github.duhanguler.dltdeck.core.spi;

import io.github.duhanguler.dltdeck.core.context.ActorContext;
import java.util.Collection;
import java.util.LinkedHashSet;
import java.util.Set;

/**
 * Hexagonal SPI for fail-closed topic-scoped RBAC enforcement across REST, UI, CSV export, SSE, and MCP.
 */
public interface TopicAccessPolicy {

    enum TopicPermission {
        READ,
        OPERATE,
        APPROVE,
        UNMASK_PII,
        REPLAY_TARGET
    }

    TopicAccessPolicy ALLOW_ALL = (actor, topic, permission) -> true;

    boolean isAllowed(ActorContext actor, String topic, TopicPermission permission);

    /**
     * Returns {@code true} when topic-scoped restrictions are active (requiring SQL-pushdown filtering
     * and per-actor overview/audit isolation rather than shared global caches).
     */
    default boolean isRestricted() {
        return false;
    }

    default Set<String> filterReadableTopics(ActorContext actor, Collection<String> candidateTopics) {
        if (!isRestricted()) {
            return Set.copyOf(candidateTopics);
        }
        LinkedHashSet<String> allowed = new LinkedHashSet<>();
        for (String topic : candidateTopics) {
            if (topic != null && !topic.isBlank() && isAllowed(actor, topic, TopicPermission.READ)) {
                allowed.add(topic);
            }
        }
        return Set.copyOf(allowed);
    }
}
