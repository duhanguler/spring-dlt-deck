package io.github.duhanguler.dltdeck.core.spi;

import io.github.duhanguler.dltdeck.core.model.DltMessageDetail;
import io.github.duhanguler.dltdeck.core.model.DltMessageSummary;
import io.github.duhanguler.dltdeck.core.model.FingerprintCluster;
import io.github.duhanguler.dltdeck.core.model.IngestedDltMessage;
import io.github.duhanguler.dltdeck.core.model.KeysetPage;
import io.github.duhanguler.dltdeck.core.model.MessageAggregateStats;
import io.github.duhanguler.dltdeck.core.model.MessageSearchCriteria;
import io.github.duhanguler.dltdeck.core.model.MessageStatus;
import java.time.Instant;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import org.jspecify.annotations.Nullable;

/**
 * Hexagonal storage port for hot metadata, deduplicated fingerprints, and cold payload projections.
 */
public interface DltMessageRepository {

    int ingestBatch(List<IngestedDltMessage> messages);

    /**
     * Persists a batch idempotently and returns the exact IDs of newly inserted rows
     * (excluding duplicate {@code (dlt_topic, dlt_partition, dlt_offset)} conflicts).
     */
    default Set<UUID> ingestBatchReturningInsertedIds(List<IngestedDltMessage> messages) {
        ingestBatch(messages);
        return messages.stream().map(IngestedDltMessage::id).collect(java.util.stream.Collectors.toSet());
    }

    List<FingerprintCluster> listClusters(@Nullable String dltTopic, int limit);

    KeysetPage<DltMessageSummary> listMessages(
            @Nullable String dltTopic,
            @Nullable String fingerprint,
            @Nullable MessageStatus status,
            @Nullable String cursor,
            int limit);

    default KeysetPage<DltMessageSummary> searchMessages(
            MessageSearchCriteria criteria, @Nullable String cursor, int limit) {
        return listMessages(criteria.dltTopic(), criteria.fingerprint(), criteria.status(), cursor, limit);
    }

    default MessageAggregateStats aggregateStats() {
        return MessageAggregateStats.empty();
    }

    Optional<DltMessageDetail> findDetailById(UUID messageId);

    int countEligibleForPlan(@Nullable String dltTopicFilter, @Nullable String fingerprintFilter, int maxRecords);

    default int countEligibleForPlan(
            @Nullable String dltTopicFilter,
            @Nullable String fingerprintFilter,
            @Nullable UUID targetMessageId,
            @Nullable String keyFingerprintFilter,
            int maxRecords) {
        return countEligibleForPlan(dltTopicFilter, fingerprintFilter, maxRecords);
    }

    List<DltMessageSummary> findEligibleForStripe(
            @Nullable String dltTopicFilter,
            @Nullable String fingerprintFilter,
            int stripeCount,
            int stripeId,
            int limit);

    default List<DltMessageSummary> findEligibleForStripe(
            @Nullable String dltTopicFilter,
            @Nullable String fingerprintFilter,
            @Nullable UUID targetMessageId,
            @Nullable String keyFingerprintFilter,
            boolean preserveKeyOrder,
            int stripeCount,
            int stripeId,
            int limit) {
        return findEligibleForStripe(dltTopicFilter, fingerprintFilter, stripeCount, stripeId, limit);
    }

    /**
     * Short TX1: atomically claims a single record for replay, incrementing {@code fencing_token} and setting lease expiry.
     */
    Optional<ClaimedMessage> claimForReplay(
            UUID messageId, UUID planId, String leaseOwner, Instant leaseExpiresAt, Instant now);

    /**
     * Short TX1 with atomic multi-pod plan budget reservation ({@code total_claimed < max_records} and {@code status = 'RUNNING'}).
     */
    default Optional<ClaimedMessage> claimForReplayWithBudget(
            UUID messageId, UUID planId, String leaseOwner, Instant leaseExpiresAt, Instant now) {
        return claimForReplay(messageId, planId, leaseOwner, leaseExpiresAt, now);
    }

    /**
     * Short TX2: transitions a claimed record to {@code PUBLISHED}, strictly fenced by {@code fencing_token}.
     */
    boolean markPublished(
            UUID messageId,
            long expectedFencingToken,
            int publishedPartition,
            long publishedOffset,
            Instant now);

    /**
     * Short TX2 (definite pre-commit error path): error known NOT to have committed on broker.
     */
    boolean markFailedPublish(UUID messageId, long expectedFencingToken, Instant now);

    default boolean markFailedPublish(
            UUID messageId, long expectedFencingToken, @Nullable String errorReason, Instant now) {
        return markFailedPublish(messageId, expectedFencingToken, now);
    }

    /**
     * Short TX2 (ambiguous send timeout / network error path): broker commit status unknown -> fail-closed {@code INDETERMINATE}.
     */
    default boolean markIndeterminate(
            UUID messageId, long expectedFencingToken, @Nullable String errorReason, Instant now) {
        return false;
    }

    /**
     * Marks remaining eligible messages for the same {@code keyFingerprint} as {@code BLOCKED_BY_PRIOR_KEY_FAILURE}
     * to prevent head-of-line state corruption, preserving the root failing record's status.
     */
    int blockSubsequentForKey(
            UUID planId, String dltTopic, String keyFingerprint, @Nullable UUID excludeMessageId, Instant now);

    /**
     * Transitions expired {@code CLAIMED} leases strictly to {@code INDETERMINATE} (never silently re-publishing).
     */
    List<DltMessageSummary> sweepExpiredLeasesToIndeterminate(Instant now, int limit);

    boolean resolveIndeterminate(UUID messageId, MessageStatus targetStatus, Instant now);

    boolean discardMessage(UUID messageId, Instant now);

    boolean markCorrelatedReDlt(String dltTopic, int dltPartition, long dltOffset, Instant now);

    int purgeOlderThan(Instant cutoff, int batchLimit);

    default int purgeOlderThan(Instant cutoff, Set<MessageStatus> eligibleStatuses, int batchLimit) {
        return purgeOlderThan(cutoff, batchLimit);
    }

    record ClaimedMessage(DltMessageDetail detail, long fencingToken) {}
}
