package io.github.duhanguler.dltdeck.core.spi;

import io.github.duhanguler.dltdeck.core.model.SchemaInspectionResult;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import org.jspecify.annotations.Nullable;

/**
 * Optional hexagonal SPI for read-only Schema Registry payload decoding, drift detection,
 * and schema-aware Tier-1 dry-run validation.
 */
public interface SchemaRegistryInspector {

    SchemaRegistryInspector NO_OP = new SchemaRegistryInspector() {
        @Override
        public Optional<SchemaInspectionResult> inspect(
                byte @Nullable [] payload, Map<String, String> headers, @Nullable String originalTopic) {
            return Optional.empty();
        }

        @Override
        public Optional<SchemaValidationResult> validateForTarget(
                byte @Nullable [] payload, Map<String, String> headers, @Nullable String targetTopic) {
            return Optional.empty();
        }
    };

    Optional<SchemaInspectionResult> inspect(
            byte @Nullable [] payload, Map<String, String> headers, @Nullable String originalTopic);

    Optional<SchemaValidationResult> validateForTarget(
            byte @Nullable [] payload, Map<String, String> headers, @Nullable String targetTopic);

    record SchemaValidationResult(
            boolean compatible,
            String summary,
            List<String> diagnostics,
            @Nullable SchemaInspectionResult inspection) {

        public SchemaValidationResult {
            diagnostics = diagnostics == null ? List.of() : List.copyOf(diagnostics);
        }
    }
}
