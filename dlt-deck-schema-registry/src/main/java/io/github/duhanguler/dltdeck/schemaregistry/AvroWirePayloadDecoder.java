package io.github.duhanguler.dltdeck.schemaregistry;

import java.io.EOFException;
import java.io.IOException;
import java.math.BigDecimal;
import java.math.BigInteger;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalTime;
import java.util.ArrayList;
import java.util.Base64;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;
import org.apache.avro.LogicalType;
import org.apache.avro.LogicalTypes;
import org.apache.avro.Schema;
import org.apache.avro.SchemaCompatibility;
import org.apache.avro.io.BinaryDecoder;
import org.apache.avro.io.DecoderFactory;
import org.jspecify.annotations.Nullable;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;
import tools.jackson.databind.node.ArrayNode;
import tools.jackson.databind.node.BooleanNode;
import tools.jackson.databind.node.DecimalNode;
import tools.jackson.databind.node.DoubleNode;
import tools.jackson.databind.node.FloatNode;
import tools.jackson.databind.node.IntNode;
import tools.jackson.databind.node.LongNode;
import tools.jackson.databind.node.NullNode;
import tools.jackson.databind.node.ObjectNode;
import tools.jackson.databind.node.StringNode;

/**
 * DoS-hardened Avro binary wire decoder and authentic Apache Avro {@link SchemaCompatibility} drift analyzer.
 *
 * <p>Decodes directly from Avro {@link BinaryDecoder} into Jackson 3 {@link JsonNode} with explicit pre-allocation
 * guards on string length, byte-array length, collection size, nesting depth, and total rendered JSON bytes
 * so truncated or adversarial poison-pill payloads can never trigger {@link OutOfMemoryError}.
 */
public final class AvroWirePayloadDecoder {

    public static final int MAX_STRING_BYTES = 32_768;
    public static final int MAX_BINARY_BYTES = 65_536;
    public static final int MAX_COLLECTION_ELEMENTS = 500;
    public static final int MAX_NESTING_DEPTH = 32;
    public static final int MAX_DECODED_JSON_BYTES = 131_072;

    private final JsonMapper jsonMapper;

    public AvroWirePayloadDecoder(JsonMapper jsonMapper) {
        this.jsonMapper = jsonMapper;
    }

    public Schema parseSchema(String rawAvroJson, Map<String, String> references) {
        Schema.Parser parser = new Schema.Parser();
        for (String refSchema : references.values()) {
            parser.parse(refSchema);
        }
        return parser.parse(rawAvroJson);
    }

    public DecodeOutcome decode(byte[] wireBytes, int payloadOffset, Schema writerSchema) {
        if (payloadOffset < 0 || payloadOffset > wireBytes.length) {
            return new DecodeOutcome(null, "Truncated Avro wire framing (offset=" + payloadOffset + ", len=" + wireBytes.length + ")");
        }
        int remaining = wireBytes.length - payloadOffset;
        try {
            BinaryDecoder decoder = DecoderFactory.get().binaryDecoder(wireBytes, payloadOffset, remaining, null);
            AtomicInteger budget = new AtomicInteger(MAX_DECODED_JSON_BYTES);
            JsonNode node = readValue(writerSchema, decoder, 0, budget);
            String json = jsonMapper.writerWithDefaultPrettyPrinter().writeValueAsString(node);
            if (json.length() > MAX_DECODED_JSON_BYTES) {
                return new DecodeOutcome(
                        json.substring(0, MAX_DECODED_JSON_BYTES) + "\n... [truncated]",
                        "Decoded Avro preview exceeded " + MAX_DECODED_JSON_BYTES + " bytes and was truncated");
            }
            return new DecodeOutcome(json, null);
        } catch (DecodeLimitException ex) {
            return new DecodeOutcome(null, "Avro decode aborted by safety limit: " + ex.getMessage());
        } catch (EOFException ex) {
            return new DecodeOutcome(null, "Truncated Avro binary payload (unexpected EOF)");
        } catch (Exception ex) {
            return new DecodeOutcome(null, "Avro binary decode failed: " + ex.getMessage());
        }
    }

    public DriftAnalysis analyzeDrift(Schema writerSchema, Schema latestReaderSchema, long writerId, long latestId) {
        if (writerId > 0 && latestId > 0 && writerId == latestId) {
            return new DriftAnalysis(false, false, List.of());
        }
        if (writerSchema.equals(latestReaderSchema)) {
            return new DriftAnalysis(false, false, List.of());
        }
        SchemaCompatibility.SchemaPairCompatibility compat =
                SchemaCompatibility.checkReaderWriterCompatibility(latestReaderSchema, writerSchema);
        List<String> diagnostics = new ArrayList<>();
        boolean breaking = compat.getType() != SchemaCompatibility.SchemaCompatibilityType.COMPATIBLE;
        if (breaking) {
            for (SchemaCompatibility.Incompatibility inc : compat.getResult().getIncompatibilities()) {
                diagnostics.add("BREAKING_AVRO_DRIFT [" + inc.getType() + "] at "
                        + inc.getLocation() + ": " + inc.getMessage());
            }
            if (diagnostics.isEmpty()) {
                diagnostics.add("BREAKING_AVRO_DRIFT: " + compat.getDescription());
            }
        } else {
            diagnostics.add("NON_BREAKING_AVRO_EVOLUTION: message schema #" + writerId
                    + " is reader-compatible with latest schema #" + latestId);
        }
        return new DriftAnalysis(true, breaking, List.copyOf(diagnostics));
    }

    private JsonNode readValue(Schema schema, BinaryDecoder decoder, int depth, AtomicInteger budget)
            throws IOException {
        if (depth > MAX_NESTING_DEPTH) {
            throw new DecodeLimitException("nesting depth > " + MAX_NESTING_DEPTH);
        }
        LogicalType logical = schema.getLogicalType();
        return switch (schema.getType()) {
            case NULL -> {
                decoder.readNull();
                yield NullNode.getInstance();
            }
            case BOOLEAN -> BooleanNode.valueOf(decoder.readBoolean());
            case INT -> {
                int v = decoder.readInt();
                consumeBudget(budget, 12);
                if (logical instanceof LogicalTypes.Date) {
                    yield StringNode.valueOf(LocalDate.ofEpochDay(v).toString());
                }
                if (logical instanceof LogicalTypes.TimeMillis) {
                    yield StringNode.valueOf(LocalTime.ofNanoOfDay(v * 1_000_000L).toString());
                }
                yield IntNode.valueOf(v);
            }
            case LONG -> {
                long v = decoder.readLong();
                consumeBudget(budget, 24);
                if (logical instanceof LogicalTypes.TimestampMillis || logical instanceof LogicalTypes.LocalTimestampMillis) {
                    yield StringNode.valueOf(Instant.ofEpochMilli(v).toString());
                }
                if (logical instanceof LogicalTypes.TimestampMicros || logical instanceof LogicalTypes.LocalTimestampMicros) {
                    long sec = Math.floorDiv(v, 1_000_000L);
                    long nanos = Math.floorMod(v, 1_000_000L) * 1_000L;
                    yield StringNode.valueOf(Instant.ofEpochSecond(sec, nanos).toString());
                }
                if (logical instanceof LogicalTypes.TimeMicros) {
                    yield StringNode.valueOf(LocalTime.ofNanoOfDay(v * 1_000L).toString());
                }
                yield LongNode.valueOf(v);
            }
            case FLOAT -> {
                consumeBudget(budget, 16);
                yield FloatNode.valueOf(decoder.readFloat());
            }
            case DOUBLE -> {
                consumeBudget(budget, 24);
                yield DoubleNode.valueOf(decoder.readDouble());
            }
            case STRING -> {
                byte[] utf8 = readBoundedLengthPrefixedBytes(decoder, MAX_STRING_BYTES, "string");
                consumeBudget(budget, utf8.length + 4);
                yield StringNode.valueOf(new String(utf8, StandardCharsets.UTF_8));
            }
            case BYTES -> {
                byte[] raw = readBoundedLengthPrefixedBytes(decoder, MAX_BINARY_BYTES, "bytes");
                yield decodeBinaryOrDecimal(raw, logical, budget);
            }
            case FIXED -> {
                int fixedSize = schema.getFixedSize();
                if (fixedSize < 0 || fixedSize > MAX_BINARY_BYTES) {
                    throw new DecodeLimitException("fixed length " + fixedSize + " exceeds " + MAX_BINARY_BYTES);
                }
                byte[] raw = new byte[fixedSize];
                decoder.readFixed(raw, 0, fixedSize);
                yield decodeBinaryOrDecimal(raw, logical, budget);
            }
            case ENUM -> {
                int ordinal = decoder.readEnum();
                List<String> symbols = schema.getEnumSymbols();
                if (ordinal < 0 || ordinal >= symbols.size()) {
                    throw new DecodeLimitException("invalid enum ordinal " + ordinal);
                }
                String sym = symbols.get(ordinal);
                consumeBudget(budget, sym.length() + 4);
                yield StringNode.valueOf(sym);
            }
            case RECORD -> {
                ObjectNode obj = jsonMapper.createObjectNode();
                for (Schema.Field field : schema.getFields()) {
                    consumeBudget(budget, field.name().length() + 4);
                    obj.set(field.name(), readValue(field.schema(), decoder, depth + 1, budget));
                }
                yield obj;
            }
            case UNION -> {
                int branch = decoder.readIndex();
                List<Schema> types = schema.getTypes();
                if (branch < 0 || branch >= types.size()) {
                    throw new DecodeLimitException("invalid union branch index " + branch);
                }
                yield readValue(types.get(branch), decoder, depth + 1, budget);
            }
            case ARRAY -> {
                ArrayNode arr = jsonMapper.createArrayNode();
                int count = 0;
                for (long block = decoder.readArrayStart(); block != 0; block = decoder.arrayNext()) {
                    if (block < 0) {
                        throw new DecodeLimitException("negative Avro array block count");
                    }
                    for (long i = 0; i < block; i++) {
                        if (++count > MAX_COLLECTION_ELEMENTS) {
                            throw new DecodeLimitException("array exceeds " + MAX_COLLECTION_ELEMENTS + " elements");
                        }
                        arr.add(readValue(schema.getElementType(), decoder, depth + 1, budget));
                    }
                }
                yield arr;
            }
            case MAP -> {
                ObjectNode mapObj = jsonMapper.createObjectNode();
                int count = 0;
                for (long block = decoder.readMapStart(); block != 0; block = decoder.mapNext()) {
                    if (block < 0) {
                        throw new DecodeLimitException("negative Avro map block count");
                    }
                    for (long i = 0; i < block; i++) {
                        if (++count > MAX_COLLECTION_ELEMENTS) {
                            throw new DecodeLimitException("map exceeds " + MAX_COLLECTION_ELEMENTS + " entries");
                        }
                        byte[] keyBytes = readBoundedLengthPrefixedBytes(decoder, MAX_STRING_BYTES, "map key");
                        String key = new String(keyBytes, StandardCharsets.UTF_8);
                        consumeBudget(budget, key.length() + 4);
                        mapObj.set(key, readValue(schema.getValueType(), decoder, depth + 1, budget));
                    }
                }
                yield mapObj;
            }
        };
    }

    private JsonNode decodeBinaryOrDecimal(byte[] raw, @Nullable LogicalType logical, AtomicInteger budget) {
        if (logical instanceof LogicalTypes.Decimal dec) {
            BigDecimal value = new BigDecimal(new BigInteger(raw), dec.getScale());
            consumeBudget(budget, value.toPlainString().length() + 4);
            return DecimalNode.valueOf(value);
        }
        String b64 = Base64.getEncoder().encodeToString(raw);
        consumeBudget(budget, b64.length() + 4);
        return StringNode.valueOf(b64);
    }

    /**
     * Reads Avro ZigZag-encoded byte/string length BEFORE allocating any array so malformed
     * payloads declaring gigabyte lengths fail immediately without touching heap memory.
     */
    private static byte[] readBoundedLengthPrefixedBytes(BinaryDecoder decoder, int maxBytes, String label)
            throws IOException {
        long len = decoder.readLong();
        if (len < 0 || len > maxBytes) {
            throw new DecodeLimitException(label + " length " + len + " outside safe range 0.." + maxBytes);
        }
        byte[] buf = new byte[(int) len];
        if (len > 0) {
            decoder.readFixed(buf, 0, (int) len);
        }
        return buf;
    }

    private static void consumeBudget(AtomicInteger budget, int cost) {
        if (budget.addAndGet(-cost) < 0) {
            throw new DecodeLimitException("decoded JSON output exceeded " + MAX_DECODED_JSON_BYTES + " byte budget");
        }
    }

    public record DecodeOutcome(@Nullable String decodedJson, @Nullable String warning) {}

    public record DriftAnalysis(boolean drifted, boolean breakingDrift, List<String> diagnostics) {}

    private static final class DecodeLimitException extends RuntimeException {
        DecodeLimitException(String message) {
            super(message);
        }
    }
}
