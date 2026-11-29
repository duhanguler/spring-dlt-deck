package io.github.duhanguler.dltdeck.schemaregistry;

import com.google.protobuf.CodedInputStream;
import com.google.protobuf.WireFormat;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Base64;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import org.jspecify.annotations.Nullable;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;
import tools.jackson.databind.node.ArrayNode;
import tools.jackson.databind.node.BooleanNode;
import tools.jackson.databind.node.DoubleNode;
import tools.jackson.databind.node.FloatNode;
import tools.jackson.databind.node.IntNode;
import tools.jackson.databind.node.LongNode;
import tools.jackson.databind.node.ObjectNode;
import tools.jackson.databind.node.StringNode;

/**
 * Pure-Java, zero-{@code protoc}, DoS-hardened Confluent/Apicurio Protobuf wire decoder &amp; schema drift analyzer.
 *
 * <p>Supports:
 * <ul>
 *   <li>Confluent Protobuf wire framing ({@code 0x00 + 4B schemaId + ZigZag message-index array + protobuf wire bytes}).</li>
 *   <li>Pure-Java {@code .proto} proto2/proto3 AST parser (messages, nested messages, enums, {@code oneof},
 *       {@code repeated}, {@code map<K,V>}, comments, transitive {@code import} reference merging).</li>
 *   <li>Well-known types formatting ({@code google.protobuf.Timestamp}, {@code google.protobuf.Duration}).</li>
 *   <li>Graceful fallback to {@code field_<num>} for unknown fields or unresolved imported types.</li>
 *   <li>Bounded {@link CodedInputStream} size, recursion depth, repeated-element cap, and JSON output budget.</li>
 * </ul>
 */
public final class ProtobufWirePayloadDecoder {

    public static final int MAX_WIRE_BYTES = 262_144;
    public static final int MAX_DEPTH = 32;
    public static final int MAX_REPEATED_ELEMENTS = 500;
    public static final int MAX_DECODED_JSON_BYTES = 131_072;

    private static final Pattern FIELD_PATTERN = Pattern.compile(
            "^(?:(repeated|optional|required)\\s+)?(map\\s*<\\s*([\\w.]+)\\s*,\\s*([\\w.]+)\\s*>|[\\w.]+)\\s+([A-Za-z_][\\w]*)\\s*=\\s*(\\d+)");
    private static final Pattern ENUM_VAL_PATTERN = Pattern.compile("^([A-Za-z_][\\w]*)\\s*=\\s*(-?\\d+)");

    private final JsonMapper jsonMapper;

    public ProtobufWirePayloadDecoder(JsonMapper jsonMapper) {
        this.jsonMapper = jsonMapper;
    }

    public ProtoSchemaSet parseSchema(String rootProto, Map<String, String> references) {
        Map<String, ProtoMessage> messagesByName = new LinkedHashMap<>();
        List<ProtoMessage> rootTopLevel = new ArrayList<>();
        Map<String, Map<Integer, String>> enumsByName = new LinkedHashMap<>();

        for (String refProto : references.values()) {
            parseSingleProto(refProto, messagesByName, enumsByName, null);
        }
        parseSingleProto(rootProto, messagesByName, enumsByName, rootTopLevel);
        return new ProtoSchemaSet(List.copyOf(rootTopLevel), Map.copyOf(messagesByName), Map.copyOf(enumsByName));
    }

    public DecodeOutcome decode(
            byte[] wireBytes, int afterIdOffset, boolean hasConfluentIndexArray, ProtoSchemaSet schemaSet) {
        if (afterIdOffset < 0 || afterIdOffset > wireBytes.length) {
            return new DecodeOutcome(null, "Truncated Protobuf wire framing");
        }
        int len = wireBytes.length - afterIdOffset;
        if (len > MAX_WIRE_BYTES) {
            return new DecodeOutcome(null, "Protobuf payload exceeds safety size limit (" + MAX_WIRE_BYTES + " bytes)");
        }
        try {
            CodedInputStream in = CodedInputStream.newInstance(wireBytes, afterIdOffset, len);
            in.setSizeLimit(MAX_WIRE_BYTES);
            in.setRecursionLimit(MAX_DEPTH);

            List<Integer> messageIndexPath = hasConfluentIndexArray ? readConfluentMessageIndexes(in) : List.of(0);
            ProtoMessage rootMessage = resolveMessageByIndexPath(schemaSet, messageIndexPath);
            AtomicInteger budget = new AtomicInteger(MAX_DECODED_JSON_BYTES);
            ObjectNode decoded = decodeMessage(in, rootMessage, schemaSet, 0, budget);
            String json = jsonMapper.writerWithDefaultPrettyPrinter().writeValueAsString(decoded);
            if (json.length() > MAX_DECODED_JSON_BYTES) {
                return new DecodeOutcome(
                        json.substring(0, MAX_DECODED_JSON_BYTES) + "\n... [truncated]",
                        "Decoded Protobuf preview exceeded " + MAX_DECODED_JSON_BYTES + " bytes and was truncated");
            }
            return new DecodeOutcome(json, null);
        } catch (Exception ex) {
            return new DecodeOutcome(null, "Protobuf wire decode failed: " + ex.getMessage());
        }
    }

    public DriftAnalysis analyzeDrift(ProtoSchemaSet writerSet, ProtoSchemaSet latestSet, long writerId, long latestId) {
        if (writerId > 0 && latestId > 0 && writerId == latestId) {
            return new DriftAnalysis(false, false, List.of());
        }
        ProtoMessage writerRoot = writerSet.topLevelMessages().isEmpty() ? null : writerSet.topLevelMessages().getFirst();
        ProtoMessage latestRoot = latestSet.topLevelMessages().isEmpty() ? null : latestSet.topLevelMessages().getFirst();
        if (writerRoot == null || latestRoot == null) {
            return new DriftAnalysis(writerId != latestId, false, List.of());
        }
        List<String> diagnostics = new ArrayList<>();
        boolean breaking = false;
        boolean drifted = false;
        for (Map.Entry<Integer, ProtoField> entry : writerRoot.fields().entrySet()) {
            int num = entry.getKey();
            ProtoField wf = entry.getValue();
            ProtoField lf = latestRoot.fields().get(num);
            if (lf == null) {
                drifted = true;
                breaking = true;
                diagnostics.add("BREAKING_PROTO_DRIFT [FIELD_REMOVED]: field #" + num + " (" + wf.name() + ") removed in latest schema");
            } else if (!compatibleProtoType(wf.type(), lf.type())) {
                drifted = true;
                breaking = true;
                diagnostics.add("BREAKING_PROTO_DRIFT [TYPE_CHANGED]: field #" + num + " (" + wf.name()
                        + ") changed from " + wf.type() + " to " + lf.type());
            } else if (!wf.name().equals(lf.name())) {
                drifted = true;
                diagnostics.add("PROTO_FIELD_RENAMED: field #" + num + " renamed from " + wf.name() + " to " + lf.name());
            }
        }
        for (Map.Entry<Integer, ProtoField> entry : latestRoot.fields().entrySet()) {
            if (!writerRoot.fields().containsKey(entry.getKey())) {
                drifted = true;
                diagnostics.add("NON_BREAKING_PROTO_ADDITION: field #" + entry.getKey()
                        + " (" + entry.getValue().name() + ") added in latest schema");
            }
        }
        if (writerId > 0 && latestId > 0 && writerId != latestId && !drifted) {
            drifted = true;
            diagnostics.add("PROTO_SCHEMA_VERSION_UPDATED: #" + writerId + " -> #" + latestId);
        }
        return new DriftAnalysis(drifted, breaking, List.copyOf(diagnostics));
    }

    /**
     * Reads Confluent's Protobuf message-index array:
     * single zero byte ({@code 0x00}) is shorthand for {@code [0]}; otherwise ZigZag count N followed by N ZigZag indices.
     */
    static List<Integer> readConfluentMessageIndexes(CodedInputStream in) throws IOException {
        int count = CodedInputStream.decodeZigZag32(in.readRawVarint32());
        if (count == 0) {
            return List.of(0);
        }
        if (count < 0 || count > 16) {
            throw new IOException("Invalid Confluent Protobuf message index array length: " + count);
        }
        List<Integer> indexes = new ArrayList<>(count);
        for (int i = 0; i < count; i++) {
            int idx = CodedInputStream.decodeZigZag32(in.readRawVarint32());
            if (idx < 0) {
                throw new IOException("Negative Protobuf message index: " + idx);
            }
            indexes.add(idx);
        }
        return List.copyOf(indexes);
    }

    private @Nullable ProtoMessage resolveMessageByIndexPath(ProtoSchemaSet schemaSet, List<Integer> path) {
        if (schemaSet.topLevelMessages().isEmpty() || path.isEmpty()) {
            return null;
        }
        int firstIdx = path.getFirst();
        if (firstIdx < 0 || firstIdx >= schemaSet.topLevelMessages().size()) {
            return schemaSet.topLevelMessages().getFirst();
        }
        ProtoMessage current = schemaSet.topLevelMessages().get(firstIdx);
        for (int i = 1; i < path.size(); i++) {
            int idx = path.get(i);
            if (idx < 0 || idx >= current.nestedMessages().size()) {
                return current;
            }
            current = current.nestedMessages().get(idx);
        }
        return current;
    }

    private ObjectNode decodeMessage(
            CodedInputStream in,
            @Nullable ProtoMessage schema,
            ProtoSchemaSet schemaSet,
            int depth,
            AtomicInteger budget)
            throws IOException {
        if (depth > MAX_DEPTH) {
            throw new IOException("Protobuf nesting depth exceeded " + MAX_DEPTH);
        }
        ObjectNode obj = jsonMapper.createObjectNode();
        Map<String, Integer> repeatedCounts = new LinkedHashMap<>();

        while (!in.isAtEnd()) {
            int tag = in.readTag();
            if (tag == 0) {
                break;
            }
            int fieldNum = WireFormat.getTagFieldNumber(tag);
            int wireType = WireFormat.getTagWireType(tag);
            ProtoField field = schema == null ? null : schema.fields().get(fieldNum);
            String fieldName = field != null ? field.name() : ("field_" + fieldNum);
            consumeBudget(budget, fieldName.length() + 4);

            JsonNode value = readFieldValue(in, wireType, field, schemaSet, depth, budget);
            if (field != null && field.isMap() && value instanceof ObjectNode entryNode) {
                ObjectNode mapNode = obj.get(fieldName) instanceof ObjectNode existing
                        ? existing
                        : obj.putObject(fieldName);
                JsonNode kNode = entryNode.get("key");
                JsonNode vNode = entryNode.get("value");
                if (kNode != null) {
                    mapNode.set(kNode.asString(), vNode == null ? StringNode.valueOf("") : vNode);
                }
            } else if ((field != null && field.repeated()) || obj.has(fieldName)) {
                int count = repeatedCounts.merge(fieldName, 1, Integer::sum);
                if (count > MAX_REPEATED_ELEMENTS) {
                    throw new IOException("Repeated field '" + fieldName + "' exceeded " + MAX_REPEATED_ELEMENTS + " elements");
                }
                ArrayNode arr;
                JsonNode existing = obj.get(fieldName);
                if (existing instanceof ArrayNode existingArr) {
                    arr = existingArr;
                } else {
                    arr = obj.putArray(fieldName);
                    if (existing != null) {
                        arr.add(existing);
                    }
                }
                if (value instanceof ArrayNode packedArr && field != null && field.repeated()) {
                    for (JsonNode elem : packedArr) {
                        arr.add(elem);
                    }
                } else {
                    arr.add(value);
                }
            } else {
                obj.set(fieldName, value);
            }
        }
        return obj;
    }

    private JsonNode readFieldValue(
            CodedInputStream in,
            int wireType,
            @Nullable ProtoField field,
            ProtoSchemaSet schemaSet,
            int depth,
            AtomicInteger budget)
            throws IOException {
        String type = field == null ? "" : field.type();
        return switch (wireType) {
            case WireFormat.WIRETYPE_VARINT -> {
                long raw = in.readRawVarint64();
                consumeBudget(budget, 20);
                yield switch (type) {
                    case "bool" -> BooleanNode.valueOf(raw != 0L);
                    case "sint32" -> IntNode.valueOf(CodedInputStream.decodeZigZag32((int) raw));
                    case "sint64" -> LongNode.valueOf(CodedInputStream.decodeZigZag64(raw));
                    case "int32", "uint32" -> IntNode.valueOf((int) raw);
                    default -> {
                        Map<Integer, String> enumVals = resolveEnum(schemaSet, type);
                        if (enumVals != null && enumVals.containsKey((int) raw)) {
                            yield StringNode.valueOf(enumVals.get((int) raw));
                        }
                        yield LongNode.valueOf(raw);
                    }
                };
            }
            case WireFormat.WIRETYPE_FIXED64 -> {
                long raw = in.readFixed64();
                consumeBudget(budget, 24);
                yield "double".equals(type)
                        ? DoubleNode.valueOf(Double.longBitsToDouble(raw))
                        : LongNode.valueOf(raw);
            }
            case WireFormat.WIRETYPE_FIXED32 -> {
                int raw = in.readFixed32();
                consumeBudget(budget, 16);
                yield "float".equals(type)
                        ? FloatNode.valueOf(Float.intBitsToFloat(raw))
                        : IntNode.valueOf(raw);
            }
            case WireFormat.WIRETYPE_LENGTH_DELIMITED -> {
                int size = in.readRawVarint32();
                if (size < 0 || size > MAX_WIRE_BYTES) {
                    throw new IOException("Length-delimited Protobuf field size " + size + " out of safe bounds");
                }
                if (field != null && field.isMap()) {
                    ProtoMessage mapEntry = new ProtoMessage(
                            "MapEntry",
                            Map.of(
                                    1, new ProtoField("key", field.mapKeyType(), false, false, "", ""),
                                    2, new ProtoField("value", field.mapValueType(), false, false, "", "")),
                            List.of());
                    int oldLimit = in.pushLimit(size);
                    ObjectNode entry = decodeMessage(in, mapEntry, schemaSet, depth + 1, budget);
                    in.popLimit(oldLimit);
                    yield entry;
                }
                if (isTimestampType(type)) {
                    int oldLimit = in.pushLimit(size);
                    ObjectNode tsNode = decodeMessage(in, WELL_KNOWN_TIMESTAMP, schemaSet, depth + 1, budget);
                    in.popLimit(oldLimit);
                    long secs = tsNode.has("seconds") ? tsNode.get("seconds").asLong() : 0L;
                    long nanos = tsNode.has("nanos") ? tsNode.get("nanos").asLong() : 0L;
                    consumeBudget(budget, 32);
                    yield StringNode.valueOf(Instant.ofEpochSecond(secs, nanos).toString());
                }
                if (isDurationType(type)) {
                    int oldLimit = in.pushLimit(size);
                    ObjectNode durNode = decodeMessage(in, WELL_KNOWN_DURATION, schemaSet, depth + 1, budget);
                    in.popLimit(oldLimit);
                    long secs = durNode.has("seconds") ? durNode.get("seconds").asLong() : 0L;
                    int nanos = durNode.has("nanos") ? durNode.get("nanos").asInt() : 0;
                    consumeBudget(budget, 24);
                    yield StringNode.valueOf(java.time.Duration.ofSeconds(secs, nanos).toString());
                }
                if ("string".equals(type)) {
                    byte[] strBytes = in.readRawBytes(size);
                    consumeBudget(budget, strBytes.length + 4);
                    yield StringNode.valueOf(new String(strBytes, StandardCharsets.UTF_8));
                }
                if ("bytes".equals(type)) {
                    byte[] raw = in.readRawBytes(size);
                    String b64 = Base64.getEncoder().encodeToString(raw);
                    consumeBudget(budget, b64.length() + 4);
                    yield StringNode.valueOf(b64);
                }
                if (field != null && field.repeated() && isPackedNumericType(type)) {
                    ArrayNode packed = jsonMapper.createArrayNode();
                    int oldLimit = in.pushLimit(size);
                    int count = 0;
                    while (!in.isAtEnd()) {
                        if (++count > MAX_REPEATED_ELEMENTS) {
                            throw new IOException("Packed repeated field exceeded " + MAX_REPEATED_ELEMENTS);
                        }
                        packed.add(readPackedElement(in, type, budget));
                    }
                    in.popLimit(oldLimit);
                    yield packed;
                }
                ProtoMessage nested = resolveMessage(schemaSet, type);
                if (nested != null) {
                    int oldLimit = in.pushLimit(size);
                    ObjectNode nestedObj = decodeMessage(in, nested, schemaSet, depth + 1, budget);
                    in.popLimit(oldLimit);
                    yield nestedObj;
                }
                // Unknown length-delimited field: render UTF-8 if printable, else base64
                byte[] raw = in.readRawBytes(size);
                String text = tryPrintableUtf8(raw);
                if (text != null) {
                    consumeBudget(budget, text.length() + 4);
                    yield StringNode.valueOf(text);
                }
                String b64 = Base64.getEncoder().encodeToString(raw);
                consumeBudget(budget, b64.length() + 4);
                yield StringNode.valueOf("<bytes:" + raw.length + "B> " + b64);
            }
            default -> throw new IOException("Unsupported Protobuf wire type: " + wireType);
        };
    }

    private JsonNode readPackedElement(CodedInputStream in, String type, AtomicInteger budget) throws IOException {
        consumeBudget(budget, 16);
        return switch (type) {
            case "int32", "uint32" -> IntNode.valueOf(in.readRawVarint32());
            case "sint32" -> IntNode.valueOf(CodedInputStream.decodeZigZag32(in.readRawVarint32()));
            case "int64", "uint64" -> LongNode.valueOf(in.readRawVarint64());
            case "sint64" -> LongNode.valueOf(CodedInputStream.decodeZigZag64(in.readRawVarint64()));
            case "bool" -> BooleanNode.valueOf(in.readRawVarint64() != 0L);
            case "float" -> FloatNode.valueOf(Float.intBitsToFloat(in.readFixed32()));
            case "double" -> DoubleNode.valueOf(Double.longBitsToDouble(in.readFixed64()));
            case "fixed32", "sfixed32" -> IntNode.valueOf(in.readFixed32());
            case "fixed64", "sfixed64" -> LongNode.valueOf(in.readFixed64());
            default -> LongNode.valueOf(in.readRawVarint64());
        };
    }

    private static void parseSingleProto(
            String protoText,
            Map<String, ProtoMessage> messagesByName,
            Map<String, Map<Integer, String>> enumsByName,
            @Nullable List<ProtoMessage> rootTopLevel) {
        String stripped = stripComments(protoText);
        List<String> tokens = tokenizeLines(stripped);
        String pkg = "";
        int[] cursor = {0};
        while (cursor[0] < tokens.size()) {
            String line = tokens.get(cursor[0]++);
            if (line.startsWith("package ") && line.endsWith(";")) {
                pkg = line.substring(8, line.length() - 1).trim();
            } else if (line.startsWith("message ")) {
                String name = extractBlockName(line, "message ");
                ProtoMessage msg = parseMessageBlock(name, pkg, tokens, cursor, messagesByName, enumsByName);
                registerMessage(messagesByName, pkg, name, msg);
                if (rootTopLevel != null) {
                    rootTopLevel.add(msg);
                }
            } else if (line.startsWith("enum ")) {
                String name = extractBlockName(line, "enum ");
                Map<Integer, String> vals = parseEnumBlock(tokens, cursor);
                registerEnum(enumsByName, pkg, name, vals);
            }
        }
    }

    private static ProtoMessage parseMessageBlock(
            String name,
            String prefix,
            List<String> tokens,
            int[] cursor,
            Map<String, ProtoMessage> messagesByName,
            Map<String, Map<Integer, String>> enumsByName) {
        Map<Integer, ProtoField> fields = new LinkedHashMap<>();
        List<ProtoMessage> nested = new ArrayList<>();
        String fullPrefix = prefix.isEmpty() ? name : (prefix + "." + name);
        boolean inOneof = false;

        while (cursor[0] < tokens.size()) {
            String line = tokens.get(cursor[0]++);
            if ("}".equals(line)) {
                if (inOneof) {
                    inOneof = false;
                    continue;
                }
                break;
            }
            if (line.startsWith("message ")) {
                String nestedName = extractBlockName(line, "message ");
                ProtoMessage child = parseMessageBlock(nestedName, fullPrefix, tokens, cursor, messagesByName, enumsByName);
                nested.add(child);
                registerMessage(messagesByName, fullPrefix, nestedName, child);
                continue;
            }
            if (line.startsWith("enum ")) {
                String enumName = extractBlockName(line, "enum ");
                Map<Integer, String> vals = parseEnumBlock(tokens, cursor);
                registerEnum(enumsByName, fullPrefix, enumName, vals);
                continue;
            }
            if (line.startsWith("oneof ") && line.endsWith("{")) {
                inOneof = true;
                continue;
            }
            if (line.startsWith("reserved ") || line.startsWith("option ") || line.startsWith("extensions ")) {
                continue;
            }
            Matcher m = FIELD_PATTERN.matcher(line);
            if (m.find()) {
                String modifier = m.group(1);
                String rawType = m.group(2);
                String mapKey = m.group(3);
                String mapVal = m.group(4);
                String fieldName = m.group(5);
                int fieldNum = Integer.parseInt(m.group(6));
                boolean isMap = mapKey != null && mapVal != null;
                boolean repeated = "repeated".equals(modifier);
                fields.put(
                        fieldNum,
                        new ProtoField(
                                fieldName,
                                rawType,
                                repeated,
                                isMap,
                                mapKey == null ? "" : mapKey,
                                mapVal == null ? "" : mapVal));
            }
        }
        return new ProtoMessage(name, Map.copyOf(fields), List.copyOf(nested));
    }

    private static Map<Integer, String> parseEnumBlock(List<String> tokens, int[] cursor) {
        Map<Integer, String> values = new LinkedHashMap<>();
        while (cursor[0] < tokens.size()) {
            String line = tokens.get(cursor[0]++);
            if ("}".equals(line)) {
                break;
            }
            Matcher m = ENUM_VAL_PATTERN.matcher(line);
            if (m.find()) {
                values.put(Integer.parseInt(m.group(2)), m.group(1));
            }
        }
        return Map.copyOf(values);
    }

    private static void registerMessage(
            Map<String, ProtoMessage> registry, String prefix, String simpleName, ProtoMessage msg) {
        registry.putIfAbsent(simpleName, msg);
        if (!prefix.isEmpty()) {
            registry.put(prefix + "." + simpleName, msg);
        }
    }

    private static void registerEnum(
            Map<String, Map<Integer, String>> registry, String prefix, String simpleName, Map<Integer, String> vals) {
        registry.putIfAbsent(simpleName, vals);
        if (!prefix.isEmpty()) {
            registry.put(prefix + "." + simpleName, vals);
        }
    }

    private static @Nullable ProtoMessage resolveMessage(ProtoSchemaSet set, String type) {
        if (type.isEmpty()) {
            return null;
        }
        String clean = type.startsWith(".") ? type.substring(1) : type;
        ProtoMessage direct = set.messagesByName().get(clean);
        if (direct != null) {
            return direct;
        }
        int dot = clean.lastIndexOf('.');
        return dot >= 0 ? set.messagesByName().get(clean.substring(dot + 1)) : null;
    }

    private static @Nullable Map<Integer, String> resolveEnum(ProtoSchemaSet set, String type) {
        if (type.isEmpty()) {
            return null;
        }
        String clean = type.startsWith(".") ? type.substring(1) : type;
        Map<Integer, String> direct = set.enumsByName().get(clean);
        if (direct != null) {
            return direct;
        }
        int dot = clean.lastIndexOf('.');
        return dot >= 0 ? set.enumsByName().get(clean.substring(dot + 1)) : null;
    }

    private static String stripComments(String src) {
        String noBlock = src.replaceAll("/\\*[\\s\\S]*?\\*/", "");
        StringBuilder sb = new StringBuilder(noBlock.length());
        for (String line : noBlock.lines().toList()) {
            int idx = line.indexOf("//");
            sb.append(idx >= 0 ? line.substring(0, idx) : line).append('\n');
        }
        return sb.toString();
    }

    private static List<String> tokenizeLines(String cleaned) {
        String normalized = cleaned.replace("{", "{\n").replace("}", "\n}\n").replace(";", ";\n");
        List<String> out = new ArrayList<>();
        for (String line : normalized.lines().toList()) {
            String trimmed = line.trim();
            if (!trimmed.isEmpty()) {
                out.add(trimmed);
            }
        }
        return out;
    }

    private static String extractBlockName(String header, String keyword) {
        String rest = header.substring(keyword.length()).trim();
        if (rest.endsWith("{")) {
            rest = rest.substring(0, rest.length() - 1).trim();
        }
        return rest;
    }

    private static boolean isTimestampType(String type) {
        return "google.protobuf.Timestamp".equals(type) || ".google.protobuf.Timestamp".equals(type);
    }

    private static boolean isDurationType(String type) {
        return "google.protobuf.Duration".equals(type) || ".google.protobuf.Duration".equals(type);
    }

    private static boolean isPackedNumericType(String type) {
        return Set.of("int32", "int64", "uint32", "uint64", "sint32", "sint64", "bool", "float", "double", "fixed32", "fixed64", "sfixed32", "sfixed64")
                .contains(type);
    }

    private static boolean compatibleProtoType(String a, String b) {
        if (a.equals(b)) {
            return true;
        }
        Set<String> varints = Set.of("int32", "uint32", "int64", "uint64", "bool");
        return varints.contains(a) && varints.contains(b);
    }

    private static @Nullable String tryPrintableUtf8(byte[] raw) {
        String s = new String(raw, StandardCharsets.UTF_8);
        if (!java.util.Arrays.equals(s.getBytes(StandardCharsets.UTF_8), raw)) {
            return null;
        }
        for (int i = 0; i < s.length(); i++) {
            char c = s.charAt(i);
            if (c < 0x20 && c != '\n' && c != '\r' && c != '\t') {
                return null;
            }
        }
        return s;
    }

    private static void consumeBudget(AtomicInteger budget, int cost) throws IOException {
        if (budget.addAndGet(-cost) < 0) {
            throw new IOException("Decoded Protobuf JSON exceeded " + MAX_DECODED_JSON_BYTES + " byte budget");
        }
    }

    private static final ProtoMessage WELL_KNOWN_TIMESTAMP = new ProtoMessage(
            "Timestamp",
            Map.of(
                    1, new ProtoField("seconds", "int64", false, false, "", ""),
                    2, new ProtoField("nanos", "int32", false, false, "", "")),
            List.of());

    private static final ProtoMessage WELL_KNOWN_DURATION = new ProtoMessage(
            "Duration",
            Map.of(
                    1, new ProtoField("seconds", "int64", false, false, "", ""),
                    2, new ProtoField("nanos", "int32", false, false, "", "")),
            List.of());

    public record ProtoField(
            String name, String type, boolean repeated, boolean isMap, String mapKeyType, String mapValueType) {}

    public record ProtoMessage(
            String name, Map<Integer, ProtoField> fields, List<ProtoMessage> nestedMessages) {}

    public record ProtoSchemaSet(
            List<ProtoMessage> topLevelMessages,
            Map<String, ProtoMessage> messagesByName,
            Map<String, Map<Integer, String>> enumsByName) {}

    public record DecodeOutcome(@Nullable String decodedJson, @Nullable String warning) {}

    public record DriftAnalysis(boolean drifted, boolean breakingDrift, List<String> diagnostics) {}
}
