package io.github.duhanguler.dltdeck.starter.kafka;

import io.github.duhanguler.dltdeck.core.exception.ValidationDomainException;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeoutException;
import org.apache.kafka.common.errors.AuthenticationException;
import org.apache.kafka.common.errors.AuthorizationException;
import org.apache.kafka.common.errors.InvalidRequiredAcksException;
import org.apache.kafka.common.errors.InvalidTopicException;
import org.apache.kafka.common.errors.PolicyViolationException;
import org.apache.kafka.common.errors.RecordTooLargeException;
import org.apache.kafka.common.errors.SerializationException;
import org.apache.kafka.common.errors.UnknownTopicOrPartitionException;
import org.springframework.kafka.KafkaException;

/**
 * Classifies replay publish failures according to honest ADR-001 crash semantics:
 * <ul>
 *   <li>{@link Classification#DEFINITE_NOT_PUBLISHED}: pre-broker or deterministic broker rejection
 *       known NOT to have committed — safe to mark {@code FAILED_PUBLISH}.</li>
 *   <li>{@link Classification#AMBIGUOUS_INDETERMINATE}: timeouts, network drops, interruptions,
 *       or unknown broker/TX2 outcomes — MUST fail closed to {@code INDETERMINATE} to prevent silent double-replays.</li>
 * </ul>
 */
public final class KafkaPublishErrorClassifier {

    private KafkaPublishErrorClassifier() {}

    public static ClassifiedError classify(Throwable error, boolean brokerAckReceived) {
        if (brokerAckReceived) {
            return new ClassifiedError(
                    Classification.AMBIGUOUS_INDETERMINATE,
                    "TX2_COMMIT_ERROR_AFTER_ACK: " + safeSummary(error));
        }
        Throwable root = unwrap(error);
        if (root instanceof ValidationDomainException vde) {
            return new ClassifiedError(
                    Classification.DEFINITE_NOT_PUBLISHED,
                    "PATCH_OR_VALIDATION_ERROR[" + vde.errorCode() + "]: " + safeSummary(vde));
        }
        if (root instanceof SerializationException
                || root instanceof RecordTooLargeException
                || root instanceof InvalidTopicException
                || root instanceof UnknownTopicOrPartitionException
                || root instanceof AuthorizationException
                || root instanceof AuthenticationException
                || root instanceof PolicyViolationException
                || root instanceof InvalidRequiredAcksException
                || root instanceof IllegalArgumentException) {
            return new ClassifiedError(
                    Classification.DEFINITE_NOT_PUBLISHED,
                    root.getClass().getSimpleName() + ": " + safeSummary(root));
        }
        if (root instanceof TimeoutException
                || root instanceof org.apache.kafka.common.errors.TimeoutException) {
            return new ClassifiedError(
                    Classification.AMBIGUOUS_INDETERMINATE,
                    "KAFKA_SEND_TIMEOUT: " + safeSummary(root));
        }
        if (root instanceof InterruptedException) {
            return new ClassifiedError(
                    Classification.AMBIGUOUS_INDETERMINATE,
                    "KAFKA_SEND_INTERRUPTED: " + safeSummary(root));
        }
        return new ClassifiedError(
                Classification.AMBIGUOUS_INDETERMINATE,
                "AMBIGUOUS_PUBLISH_ERROR[" + root.getClass().getSimpleName() + "]: " + safeSummary(root));
    }

    private static Throwable unwrap(Throwable error) {
        Throwable cur = error;
        int depth = 0;
        while (depth < 8 && (cur instanceof ExecutionException || cur instanceof KafkaException) && cur.getCause() != null) {
            cur = cur.getCause();
            depth++;
        }
        return cur;
    }

    private static String safeSummary(Throwable t) {
        String msg = t.getMessage();
        return (msg == null || msg.isBlank()) ? t.getClass().getSimpleName() : msg;
    }

    public enum Classification {
        DEFINITE_NOT_PUBLISHED,
        AMBIGUOUS_INDETERMINATE
    }

    public record ClassifiedError(Classification classification, String reason) {}
}
