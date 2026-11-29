package io.github.duhanguler.dltdeck.schemaregistry;

import io.github.duhanguler.dltdeck.core.model.SchemaInspectionResult;
import io.github.duhanguler.dltdeck.core.model.SchemaInspectionResult.RegistryType;
import io.github.duhanguler.dltdeck.core.model.SchemaInspectionResult.SchemaType;
import io.github.duhanguler.dltdeck.core.spi.SchemaRegistryInspector;
import io.github.duhanguler.dltdeck.schemaregistry.SchemaRegistryHttpClient.FetchedSchema;
import io.github.duhanguler.dltdeck.schemaregistry.SchemaRegistryProperties.WireIdHandler;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Optional;
import org.apache.avro.Schema;
import org.jspecify.annotations.Nullable;
import tools.jackson.databind.json.JsonMapper;

/**
 * Default {@link SchemaRegistryInspector} implementation supporting Confluent &amp; Apicurio wire formats
 * (Avro, Protobuf, and JSON Schema), schema drift detection, and schema-aware Tier-1 dry-run validation.
 */
public final class DefaultSchemaRegistryInspector implements SchemaRegistryInspector {

    private final SchemaRegistryHttpClient httpClient;
    private final SchemaRegistryProperties properties;
    private final AvroWirePayloadDecoder avroDecoder;
    private final ProtobufWirePayloadDecoder protobufDecoder;
    private final JsonSchemaWirePayloadDecoder jsonSchemaDecoder;

    public DefaultSchemaRegistryInspector(
            SchemaRegistryHttpClient httpClient, SchemaRegistryProperties properties, JsonMapper jsonMapper) {
        this.httpClient = httpClient;
        this.properties = properties;
        this.avroDecoder = new AvroWirePayloadDecoder(jsonMapper);
        this.protobufDecoder = new ProtobufWirePayloadDecoder(jsonMapper);
        this.jsonSchemaDecoder = new JsonSchemaWirePayloadDecoder(jsonMapper);
    }

    @Override
    public Optional<SchemaInspectionResult> inspect(
            byte @Nullable [] payload, Map<String, String> headers, @Nullable String originalTopic) {
        if (payload == null || payload.length == 0) {
            return Optional.empty();
        }
        Optional<WireFrame> frameOpt = extractWireFrame(payload, headers);
        if (frameOpt.isEmpty()) {
            return Optional.empty();
        }
        WireFrame frame = frameOpt.get();
        Optional<FetchedSchema> writerOpt = httpClient.fetchById(frame.schemaId(), frame.contentIdLookup());
        if (writerOpt.isEmpty()) {
            return Optional.of(new SchemaInspectionResult(
                    httpClient.registryType(),
                    SchemaType.AVRO,
                    frame.schemaId(),
                    inferSubject(originalTopic),
                    null,
                    null,
                    null,
                    false,
                    false,
                    List.of(),
                    null,
                    "Schema #" + frame.schemaId() + " could not be fetched from Schema Registry (unreachable or 404)"));
        }

        FetchedSchema writer = writerOpt.get();
        String subject = writer.subject() != null ? writer.subject() : inferSubject(originalTopic);
        Optional<FetchedSchema> latestOpt = subject != null ? httpClient.fetchLatestBySubject(subject) : Optional.empty();
        FetchedSchema latest = latestOpt.orElse(null);

        return switch (writer.schemaType()) {
            case AVRO -> Optional.of(inspectAvro(payload, frame, writer, latest, subject));
            case PROTOBUF -> Optional.of(inspectProtobuf(payload, frame, writer, latest, subject));
            case JSON_SCHEMA -> Optional.of(inspectJsonSchema(payload, frame, writer, latest, subject));
        };
    }

    @Override
    public Optional<SchemaValidationResult> validateForTarget(
            byte @Nullable [] payload, Map<String, String> headers, @Nullable String targetTopic) {
        if (payload == null || payload.length == 0) {
            return Optional.empty();
        }
        Optional<WireFrame> frameOpt = extractWireFrame(payload, headers);
        if (frameOpt.isPresent()) {
            Optional<SchemaInspectionResult> inspectedOpt = inspect(payload, headers, targetTopic);
            if (inspectedOpt.isEmpty()) {
                return Optional.empty();
            }
            SchemaInspectionResult sr = inspectedOpt.get();
            List<String> diags = new ArrayList<>();
            diags.add("Schema Registry [" + sr.registryType() + "/" + sr.schemaType() + "] schemaId=#" + sr.schemaId()
                    + (sr.subject() != null ? " subject=" + sr.subject() : ""));
            if (sr.decodeWarning() != null) {
                diags.add("Decode warning: " + sr.decodeWarning());
                return Optional.of(new SchemaValidationResult(
                        false,
                        "Schema Registry binary payload decode failed for #" + sr.schemaId(),
                        List.copyOf(diags),
                        sr));
            }
            diags.addAll(sr.driftDiagnostics());
            if (sr.breakingDrift()) {
                return Optional.of(new SchemaValidationResult(
                        false,
                        "Breaking schema drift detected against latest " + sr.subject() + " (v" + sr.latestVersion() + ")",
                        List.copyOf(diags),
                        sr));
            }
            diags.add("Payload cleanly decoded & verified compatible with latest subject schema");
            return Optional.of(new SchemaValidationResult(
                    true,
                    "Schema Registry Tier-1 validation passed (" + sr.schemaType() + " #" + sr.schemaId() + ")",
                    List.copyOf(diags),
                    sr));
        }

        // Plain JSON payload without wire magic byte: validate against <targetTopic>-value JSON Schema if registered
        String subject = inferSubject(targetTopic);
        if (subject == null) {
            return Optional.empty();
        }
        Optional<FetchedSchema> latestOpt = httpClient.fetchLatestBySubject(subject);
        if (latestOpt.isEmpty() || latestOpt.get().schemaType() != SchemaType.JSON_SCHEMA) {
            return Optional.empty();
        }
        FetchedSchema latest = latestOpt.get();
        JsonSchemaWirePayloadDecoder.ValidationOutcome outcome =
                jsonSchemaDecoder.decodeAndValidate(payload, 0, latest.rawSchema());
        List<String> diags = new ArrayList<>();
        diags.add("Validated JSON payload against registered JSON Schema subject '" + subject
                + "' (v" + latest.version() + ", #" + latest.id() + ")");
        diags.addAll(outcome.violations());
        return Optional.of(new SchemaValidationResult(
                outcome.valid(),
                outcome.valid()
                        ? "JSON Schema validation passed for " + subject
                        : "JSON Schema validation failed with " + outcome.violations().size() + " violation(s)",
                List.copyOf(diags),
                null));
    }

    private SchemaInspectionResult inspectAvro(
            byte[] payload, WireFrame frame, FetchedSchema writer, @Nullable FetchedSchema latest, @Nullable String subject) {
        try {
            Map<String, String> writerRefs = httpClient.resolveReferences(writer);
            Schema writerSchema = avroDecoder.parseSchema(writer.rawSchema(), writerRefs);
            AvroWirePayloadDecoder.DecodeOutcome decoded = avroDecoder.decode(payload, frame.payloadOffset(), writerSchema);

            boolean drifted = false;
            boolean breaking = false;
            List<String> driftDiags = List.of();
            if (latest != null && latest.schemaType() == SchemaType.AVRO) {
                Map<String, String> latestRefs = httpClient.resolveReferences(latest);
                Schema latestSchema = avroDecoder.parseSchema(latest.rawSchema(), latestRefs);
                AvroWirePayloadDecoder.DriftAnalysis drift =
                        avroDecoder.analyzeDrift(writerSchema, latestSchema, writer.id(), latest.id());
                drifted = drift.drifted();
                breaking = drift.breakingDrift();
                driftDiags = drift.diagnostics();
            }
            return new SchemaInspectionResult(
                    httpClient.registryType(),
                    SchemaType.AVRO,
                    frame.schemaId(),
                    subject,
                    writer.version(),
                    latest != null && latest.id() > 0 ? latest.id() : null,
                    latest != null ? latest.version() : null,
                    drifted,
                    breaking,
                    driftDiags,
                    decoded.decodedJson(),
                    decoded.warning());
        } catch (Exception ex) {
            return new SchemaInspectionResult(
                    httpClient.registryType(),
                    SchemaType.AVRO,
                    frame.schemaId(),
                    subject,
                    writer.version(),
                    latest != null && latest.id() > 0 ? latest.id() : null,
                    latest != null ? latest.version() : null,
                    false,
                    false,
                    List.of(),
                    null,
                    "Avro schema parsing failed: " + ex.getMessage());
        }
    }

    private SchemaInspectionResult inspectProtobuf(
            byte[] payload, WireFrame frame, FetchedSchema writer, @Nullable FetchedSchema latest, @Nullable String subject) {
        try {
            Map<String, String> writerRefs = httpClient.resolveReferences(writer);
            ProtobufWirePayloadDecoder.ProtoSchemaSet writerSet =
                    protobufDecoder.parseSchema(writer.rawSchema(), writerRefs);
            boolean hasConfluentIndexes = !frame.headerBased() && httpClient.registryType() == RegistryType.CONFLUENT;
            ProtobufWirePayloadDecoder.DecodeOutcome decoded =
                    protobufDecoder.decode(payload, frame.payloadOffset(), hasConfluentIndexes, writerSet);

            boolean drifted = false;
            boolean breaking = false;
            List<String> driftDiags = List.of();
            if (latest != null && latest.schemaType() == SchemaType.PROTOBUF) {
                Map<String, String> latestRefs = httpClient.resolveReferences(latest);
                ProtobufWirePayloadDecoder.ProtoSchemaSet latestSet =
                        protobufDecoder.parseSchema(latest.rawSchema(), latestRefs);
                ProtobufWirePayloadDecoder.DriftAnalysis drift =
                        protobufDecoder.analyzeDrift(writerSet, latestSet, writer.id(), latest.id());
                drifted = drift.drifted();
                breaking = drift.breakingDrift();
                driftDiags = drift.diagnostics();
            }
            return new SchemaInspectionResult(
                    httpClient.registryType(),
                    SchemaType.PROTOBUF,
                    frame.schemaId(),
                    subject,
                    writer.version(),
                    latest != null && latest.id() > 0 ? latest.id() : null,
                    latest != null ? latest.version() : null,
                    drifted,
                    breaking,
                    driftDiags,
                    decoded.decodedJson(),
                    decoded.warning());
        } catch (Exception ex) {
            return new SchemaInspectionResult(
                    httpClient.registryType(),
                    SchemaType.PROTOBUF,
                    frame.schemaId(),
                    subject,
                    writer.version(),
                    latest != null && latest.id() > 0 ? latest.id() : null,
                    latest != null ? latest.version() : null,
                    false,
                    false,
                    List.of(),
                    null,
                    "Protobuf schema parsing failed: " + ex.getMessage());
        }
    }

    private SchemaInspectionResult inspectJsonSchema(
            byte[] payload, WireFrame frame, FetchedSchema writer, @Nullable FetchedSchema latest, @Nullable String subject) {
        JsonSchemaWirePayloadDecoder.ValidationOutcome outcome =
                jsonSchemaDecoder.decodeAndValidate(payload, frame.payloadOffset(), writer.rawSchema());
        boolean drifted = false;
        boolean breaking = false;
        List<String> diags = new ArrayList<>();
        if (!outcome.valid()) {
            diags.addAll(outcome.violations());
        }
        if (latest != null && latest.schemaType() == SchemaType.JSON_SCHEMA) {
            JsonSchemaWirePayloadDecoder.DriftAnalysis drift =
                    jsonSchemaDecoder.analyzeDrift(writer.rawSchema(), latest.rawSchema(), writer.id(), latest.id());
            drifted = drift.drifted();
            breaking = drift.breakingDrift();
            diags.addAll(drift.diagnostics());
        }
        String warning = outcome.valid()
                ? null
                : ("JSON Schema validation failed (" + outcome.violations().size() + " violation(s))");
        return new SchemaInspectionResult(
                httpClient.registryType(),
                SchemaType.JSON_SCHEMA,
                frame.schemaId(),
                subject,
                writer.version(),
                latest != null && latest.id() > 0 ? latest.id() : null,
                latest != null ? latest.version() : null,
                drifted,
                breaking,
                List.copyOf(diags),
                outcome.prettyJson(),
                warning);
    }

    private Optional<WireFrame> extractWireFrame(byte[] payload, Map<String, String> headers) {
        // 1. Check Apicurio header-based schema IDs first when configured for Apicurio
        if (properties.getType() == RegistryType.APICURIO) {
            Long globalId = parseHeaderLong(headers, "apicurio.value.globalId");
            if (globalId != null && globalId > 0) {
                return Optional.of(new WireFrame(globalId, 0, false, true));
            }
            Long contentId = parseHeaderLong(headers, "apicurio.value.contentId");
            if (contentId != null && contentId > 0) {
                return Optional.of(new WireFrame(contentId, 0, true, true));
            }
        }

        // 2. Wire-format magic byte 0x00 + 4-byte (Confluent / Apicurio legacy) or 8-byte (Apicurio default) ID
        if (payload[0] != 0x00) {
            return Optional.empty();
        }
        if (properties.getType() == RegistryType.APICURIO
                && properties.getWireIdHandler() == WireIdHandler.APICURIO_8BYTE) {
            if (payload.length < 9) {
                return Optional.empty();
            }
            long id = ByteBuffer.wrap(payload, 1, 8).getLong();
            return id > 0 ? Optional.of(new WireFrame(id, 9, false, false)) : Optional.empty();
        }
        if (payload.length < 5) {
            return Optional.empty();
        }
        int id = ByteBuffer.wrap(payload, 1, 4).getInt();
        return id > 0 ? Optional.of(new WireFrame(id, 5, false, false)) : Optional.empty();
    }

    private static @Nullable String inferSubject(@Nullable String topic) {
        if (topic == null || topic.isBlank()) {
            return null;
        }
        return topic.trim() + "-value";
    }

    private static @Nullable Long parseHeaderLong(Map<String, String> headers, String key) {
        String lower = key.toLowerCase(Locale.ROOT);
        for (Map.Entry<String, String> e : headers.entrySet()) {
            if (e.getKey().toLowerCase(Locale.ROOT).equals(lower)) {
                try {
                    return Long.parseLong(e.getValue().trim());
                } catch (NumberFormatException ignored) {
                    return null;
                }
            }
        }
        return null;
    }

    private record WireFrame(long schemaId, int payloadOffset, boolean contentIdLookup, boolean headerBased) {}
}
