package io.github.duhanguler.dltdeck.core.model;

import io.github.duhanguler.dltdeck.core.fingerprint.ExceptionFingerprinter;
import java.time.Instant;
import org.jspecify.annotations.Nullable;

/**
 * Indexed, PII-safe search criteria for browsing {@code dlt_deck_messages}.
 * Exact key queries hash to {@code keyFingerprint = SHA-256(key)} so no raw PII is indexed or scanned.
 */
public record MessageSearchCriteria(
        @Nullable String dltTopic,
        @Nullable String fingerprint,
        @Nullable MessageStatus status,
        @Nullable FailureCategory failureCategory,
        @Nullable String keyFingerprint,
        @Nullable String originalConsumerGroup,
        @Nullable Long minOffset,
        @Nullable Long maxOffset,
        @Nullable Instant ingestedFrom,
        @Nullable Instant ingestedTo) {

    public static MessageSearchCriteria empty() {
        return new MessageSearchCriteria(null, null, null, null, null, null, null, null, null, null);
    }

    public static MessageSearchCriteria basic(
            @Nullable String dltTopic, @Nullable String fingerprint, @Nullable MessageStatus status) {
        return new MessageSearchCriteria(dltTopic, fingerprint, status, null, null, null, null, null, null, null);
    }

    public static @Nullable String hashKeyForLookup(@Nullable String rawKey) {
        if (rawKey == null || rawKey.isEmpty()) {
            return null;
        }
        return ExceptionFingerprinter.sha256Hex(rawKey);
    }
}
