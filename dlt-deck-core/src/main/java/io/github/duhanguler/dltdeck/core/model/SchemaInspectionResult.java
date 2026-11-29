package io.github.duhanguler.dltdeck.core.model;

import java.util.List;
import org.jspecify.annotations.Nullable;

/**
 * Pure-domain Schema Registry inspection &amp; drift analysis result produced by optional
 * {@code dlt-deck-schema-registry} adapters without introducing third-party registry dependencies into core.
 */
public record SchemaInspectionResult(
        RegistryType registryType,
        SchemaType schemaType,
        long schemaId,
        @Nullable String subject,
        @Nullable Integer version,
        @Nullable Long latestSchemaId,
        @Nullable Integer latestVersion,
        boolean drifted,
        boolean breakingDrift,
        List<String> driftDiagnostics,
        @Nullable String decodedJson,
        @Nullable String decodeWarning) {

    public enum RegistryType {
        CONFLUENT,
        APICURIO
    }

    public enum SchemaType {
        AVRO,
        PROTOBUF,
        JSON_SCHEMA
    }

    public SchemaInspectionResult {
        driftDiagnostics = driftDiagnostics == null ? List.of() : List.copyOf(driftDiagnostics);
    }
}
