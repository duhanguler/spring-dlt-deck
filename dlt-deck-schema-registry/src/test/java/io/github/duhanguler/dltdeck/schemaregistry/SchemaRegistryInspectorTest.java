package io.github.duhanguler.dltdeck.schemaregistry;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.google.protobuf.CodedOutputStream;
import com.sun.net.httpserver.HttpServer;
import io.github.duhanguler.dltdeck.core.model.SchemaInspectionResult;
import io.github.duhanguler.dltdeck.core.model.SchemaInspectionResult.RegistryType;
import io.github.duhanguler.dltdeck.core.model.SchemaInspectionResult.SchemaType;
import io.github.duhanguler.dltdeck.core.spi.SchemaRegistryInspector;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.time.Clock;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;
import org.apache.avro.Schema;
import org.apache.avro.generic.GenericData;
import org.apache.avro.generic.GenericDatumWriter;
import org.apache.avro.generic.GenericRecord;
import org.apache.avro.io.BinaryEncoder;
import org.apache.avro.io.EncoderFactory;
import org.junit.jupiter.api.Test;
import tools.jackson.databind.json.JsonMapper;

class SchemaRegistryInspectorTest {

    private static final String AVRO_V1 = """
            {
              "type": "record",
              "name": "OrderEvent",
              "namespace": "com.acme",
              "fields": [
                {"name": "orderId", "type": "string"},
                {"name": "email", "type": "string"},
                {"name": "createdAt", "type": {"type": "long", "logicalType": "timestamp-millis"}}
              ]
            }
            """;

    private static final String AVRO_V2_BREAKING = """
            {
              "type": "record",
              "name": "OrderEvent",
              "namespace": "com.acme",
              "fields": [
                {"name": "orderId", "type": "string"},
                {"name": "email", "type": "string"},
                {"name": "createdAt", "type": {"type": "long", "logicalType": "timestamp-millis"}},
                {"name": "currencyCode", "type": "string"}
              ]
            }
            """;

    private static final String PROTO_REF_COMMON = """
            syntax = "proto3";
            package acme.common;
            message Money {
              string currency = 1;
              int64 units = 2;
            }
            """;

    private static final String PROTO_V1 = """
            syntax = "proto3";
            package acme.orders;
            import "common.proto";
            import "google/protobuf/timestamp.proto";
            enum Status {
              UNKNOWN = 0;
              PAID = 1;
            }
            message PaymentEvent {
              string payment_id = 1;
              acme.common.Money total = 2;
              Status status = 3;
              google.protobuf.Timestamp occurred_at = 4;
            }
            """;

    private static final String PROTO_V2_BREAKING = """
            syntax = "proto3";
            package acme.orders;
            message PaymentEvent {
              string payment_id = 1;
              string status = 3;
            }
            """;

    private static final String JSON_SCHEMA_V1 = """
            {
              "$schema": "https://json-schema.org/draft/2020-12/schema",
              "type": "object",
              "required": ["id", "amount"],
              "properties": {
                "id": {"type": "string"},
                "amount": {"type": "number"}
              },
              "additionalProperties": false
            }
            """;

    @Test
    void decodesConfluentAvroProtobufAndJsonSchemaDetectsBreakingDriftAndDefeatsDosPayloads() throws Exception {
        JsonMapper mapper = JsonMapper.builder().build();
        AtomicInteger id1Hits = new AtomicInteger();

        HttpServer server = HttpServer.create(new InetSocketAddress(java.net.InetAddress.getLoopbackAddress(), 0), 0);
        try {
            server.createContext("/schemas/ids/1", ex -> {
                id1Hits.incrementAndGet();
                respondJson(ex, 200, mapper.writeValueAsString(Map.of("schema", AVRO_V1, "schemaType", "AVRO")));
            });
            server.createContext("/subjects/orders-value/versions/latest", ex -> respondJson(
                    ex,
                    200,
                    mapper.writeValueAsString(Map.of(
                            "id", 2, "version", 2, "subject", "orders-value",
                            "schema", AVRO_V2_BREAKING, "schemaType", "AVRO"))));

            server.createContext("/schemas/ids/10", ex -> respondJson(
                    ex,
                    200,
                    mapper.writeValueAsString(Map.of(
                            "schema", PROTO_V1,
                            "schemaType", "PROTOBUF",
                            "references", List.of(Map.of("name", "common.proto", "subject", "common.proto", "version", 1))))));
            server.createContext("/subjects/common.proto/versions/1", ex -> respondJson(
                    ex,
                    200,
                    mapper.writeValueAsString(Map.of(
                            "id", 9, "version", 1, "subject", "common.proto",
                            "schema", PROTO_REF_COMMON, "schemaType", "PROTOBUF"))));
            server.createContext("/subjects/payments-value/versions/latest", ex -> respondJson(
                    ex,
                    200,
                    mapper.writeValueAsString(Map.of(
                            "id", 11, "version", 2, "subject", "payments-value",
                            "schema", PROTO_V2_BREAKING, "schemaType", "PROTOBUF"))));

            server.createContext("/subjects/invoices-value/versions/latest", ex -> respondJson(
                    ex,
                    200,
                    mapper.writeValueAsString(Map.of(
                            "id", 20, "version", 1, "subject", "invoices-value",
                            "schema", JSON_SCHEMA_V1, "schemaType", "JSON"))));
            server.start();

            String baseUrl = "http://127.0.0.1:" + server.getAddress().getPort();
            SchemaRegistryProperties props = new SchemaRegistryProperties();
            props.setEnabled(true);
            props.setType(RegistryType.CONFLUENT);
            props.setUrls(List.of(baseUrl));
            props.setCacheTtl(Duration.ofMinutes(5));
            props.setNegativeCacheTtl(Duration.ofSeconds(30));

            var client = new SchemaRegistryHttpClient(props, mapper, Clock.systemUTC());
            var inspector = new DefaultSchemaRegistryInspector(client, props, mapper);

            // 1. Avro wire decode + logical timestamp-millis + authentic Avro SchemaCompatibility breaking drift!
            byte[] avroWire = encodeConfluentAvro(1, AVRO_V1);
            SchemaInspectionResult avroRes = inspector.inspect(avroWire, Map.of(), "orders").orElseThrow();
            assertThat(avroRes.schemaType()).isEqualTo(SchemaType.AVRO);
            assertThat(avroRes.schemaId()).isEqualTo(1L);
            assertThat(avroRes.decodedJson()).contains("ORD-99").contains("2026-11-29T10:00:00Z");
            assertThat(avroRes.drifted()).isTrue();
            assertThat(avroRes.breakingDrift()).isTrue();
            assertThat(avroRes.driftDiagnostics()).anyMatch(d -> d.contains("READER_FIELD_MISSING_DEFAULT_VALUE"));

            // Tier-1 Dry-Run flags breaking Avro drift!
            SchemaRegistryInspector.SchemaValidationResult avroVal =
                    inspector.validateForTarget(avroWire, Map.of(), "orders").orElseThrow();
            assertThat(avroVal.compatible()).isFalse();
            assertThat(avroVal.summary()).contains("Breaking schema drift");
            // Positive LRU cache prevented a second HTTP fetch for schema #1
            assertThat(id1Hits.get()).isEqualTo(1);

            // 2. Adversarial Avro OOM-DoS poison pill declaring ~1 GB string length -> safely rejected without OOM!
            ByteArrayOutputStream dosOut = new ByteArrayOutputStream();
            dosOut.write(0x00);
            dosOut.write(ByteBuffer.allocate(4).putInt(1).array());
            BinaryEncoder dosEnc = EncoderFactory.get().binaryEncoder(dosOut, null);
            dosEnc.writeLong(1_000_000_000L); // bogus 1GB string length!
            dosEnc.flush();
            SchemaInspectionResult dosRes = inspector.inspect(dosOut.toByteArray(), Map.of(), "orders").orElseThrow();
            assertThat(dosRes.decodedJson()).isNull();
            assertThat(dosRes.decodeWarning()).contains("safety limit");

            // 3. Confluent Protobuf wire decode (0x00 shorthand index [0] + nested imported Money + Enum + Timestamp + drift!)
            byte[] protoWire = encodeConfluentProtobuf(10);
            SchemaInspectionResult protoRes = inspector.inspect(protoWire, Map.of(), "payments").orElseThrow();
            assertThat(protoRes.schemaType()).isEqualTo(SchemaType.PROTOBUF);
            assertThat(protoRes.decodeWarning()).isNull();
            assertThat(protoRes.decodedJson())
                    .contains("PAY-42")
                    .contains("USD")
                    .contains("PAID")
                    .contains("2026-11-29T10:00:00Z");
            assertThat(protoRes.drifted()).isTrue();
            assertThat(protoRes.breakingDrift()).isTrue();
            assertThat(protoRes.driftDiagnostics()).anyMatch(d -> d.contains("FIELD_REMOVED"));

            // 4. Plain JSON payload validated against registered JSON Schema subject <targetTopic>-value
            byte[] validJson = "{\"id\":\"INV-1\",\"amount\":42.5}".getBytes(StandardCharsets.UTF_8);
            byte[] invalidJson = "{\"id\":\"INV-1\",\"extra\":true}".getBytes(StandardCharsets.UTF_8);
            assertThat(inspector.validateForTarget(validJson, Map.of(), "invoices").orElseThrow().compatible()).isTrue();
            var badJsonVal = inspector.validateForTarget(invalidJson, Map.of(), "invoices").orElseThrow();
            assertThat(badJsonVal.compatible()).isFalse();
            assertThat(badJsonVal.diagnostics()).anyMatch(d -> d.contains("Missing required property") || d.contains("Additional property forbidden"));

            // 5. Missing schema ID gracefully returns decodeWarning + negative cache (never throws!)
            byte[] missingIdWire = new byte[] {0x00, 0x00, 0x00, 0x03, (byte) 0xE7, 0x01};
            SchemaInspectionResult missingRes = inspector.inspect(missingIdWire, Map.of(), "unknown").orElseThrow();
            assertThat(missingRes.decodedJson()).isNull();
            assertThat(missingRes.decodeWarning()).contains("could not be fetched");
        } finally {
            server.stop(0);
        }
    }

    @Test
    void supportsApicurioV3HeaderBasedSchemaLookupAndRejectsNonHttpSchemes() throws Exception {
        JsonMapper mapper = JsonMapper.builder().build();
        HttpServer server = HttpServer.create(new InetSocketAddress(java.net.InetAddress.getLoopbackAddress(), 0), 0);
        try {
            server.createContext("/apis/registry/v3/ids/globalIds/77", ex -> respondJson(ex, 200, AVRO_V1));
            server.start();

            SchemaRegistryProperties props = new SchemaRegistryProperties();
            props.setEnabled(true);
            props.setType(RegistryType.APICURIO);
            props.setUrls(List.of("http://127.0.0.1:" + server.getAddress().getPort()));

            var client = new SchemaRegistryHttpClient(props, mapper, Clock.systemUTC());
            var inspector = new DefaultSchemaRegistryInspector(client, props, mapper);

            byte[] rawAvroWithoutMagic = encodeRawAvro(AVRO_V1);
            SchemaInspectionResult res = inspector
                    .inspect(rawAvroWithoutMagic, Map.of("apicurio.value.globalId", "77"), null)
                    .orElseThrow();
            assertThat(res.registryType()).isEqualTo(RegistryType.APICURIO);
            assertThat(res.schemaId()).isEqualTo(77L);
            assertThat(res.decodedJson()).contains("ORD-99");

            // Reject non-HTTP SSRF schemes (e.g. file://)
            SchemaRegistryProperties evil = new SchemaRegistryProperties();
            evil.setUrls(List.of("file:///etc/passwd"));
            assertThatThrownBy(() -> new SchemaRegistryHttpClient(evil, mapper, Clock.systemUTC()))
                    .isInstanceOf(IllegalArgumentException.class)
                    .hasMessageContaining("http or https");
        } finally {
            server.stop(0);
        }
    }

    private static byte[] encodeConfluentAvro(int schemaId, String rawSchema) throws IOException {
        byte[] raw = encodeRawAvro(rawSchema);
        ByteArrayOutputStream out = new ByteArrayOutputStream(5 + raw.length);
        out.write(0x00);
        out.write(ByteBuffer.allocate(4).putInt(schemaId).array());
        out.write(raw);
        return out.toByteArray();
    }

    private static byte[] encodeRawAvro(String rawSchema) throws IOException {
        Schema schema = new Schema.Parser().parse(rawSchema);
        GenericRecord rec = new GenericData.Record(schema);
        rec.put("orderId", "ORD-99");
        rec.put("email", "alice@acme.com");
        rec.put("createdAt", java.time.Instant.parse("2026-11-29T10:00:00Z").toEpochMilli());
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        BinaryEncoder enc = EncoderFactory.get().binaryEncoder(out, null);
        new GenericDatumWriter<GenericRecord>(schema).write(rec, enc);
        enc.flush();
        return out.toByteArray();
    }

    private static byte[] encodeConfluentProtobuf(int schemaId) throws IOException {
        // Nested Money { currency="USD", units=250 }
        ByteArrayOutputStream moneyBytes = new ByteArrayOutputStream();
        CodedOutputStream moneyOut = CodedOutputStream.newInstance(moneyBytes);
        moneyOut.writeString(1, "USD");
        moneyOut.writeInt64(2, 250L);
        moneyOut.flush();

        // Timestamp { seconds = 2026-11-29T10:00:00Z, nanos = 0 }
        ByteArrayOutputStream tsBytes = new ByteArrayOutputStream();
        CodedOutputStream tsOut = CodedOutputStream.newInstance(tsBytes);
        tsOut.writeInt64(1, java.time.Instant.parse("2026-11-29T10:00:00Z").getEpochSecond());
        tsOut.flush();

        ByteArrayOutputStream wire = new ByteArrayOutputStream();
        wire.write(0x00);
        wire.write(ByteBuffer.allocate(4).putInt(schemaId).array());
        wire.write(0x00); // Confluent ZigZag shorthand for message index [0]
        CodedOutputStream out = CodedOutputStream.newInstance(wire);
        out.writeString(1, "PAY-42");
        out.writeByteArray(2, moneyBytes.toByteArray());
        out.writeEnum(3, 1); // PAID
        out.writeByteArray(4, tsBytes.toByteArray());
        out.flush();
        return wire.toByteArray();
    }

    private static void respondJson(com.sun.net.httpserver.HttpExchange ex, int status, String body)
            throws IOException {
        byte[] bytes = body.getBytes(StandardCharsets.UTF_8);
        ex.getResponseHeaders().add("Content-Type", "application/json");
        ex.sendResponseHeaders(status, bytes.length);
        try (var os = ex.getResponseBody()) {
            os.write(bytes);
        }
    }
}
