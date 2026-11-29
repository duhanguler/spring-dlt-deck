package io.github.duhanguler.dltdeck.schemaregistry;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Set;
import org.jspecify.annotations.Nullable;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;

/**
 * Lightweight, zero-dependency JSON Schema validator &amp; drift analyzer built on Jackson 3.
 * Enforces {@code type}, {@code required}, {@code properties}, {@code enum}, and {@code additionalProperties}.
 */
public final class JsonSchemaWirePayloadDecoder {

    private final JsonMapper jsonMapper;

    public JsonSchemaWirePayloadDecoder(JsonMapper jsonMapper) {
        this.jsonMapper = jsonMapper;
    }

    public ValidationOutcome decodeAndValidate(byte[] bytes, int offset, String rawJsonSchema) {
        if (offset < 0 || offset > bytes.length) {
            return new ValidationOutcome(false, null, List.of("Truncated JSON Schema wire payload"));
        }
        String jsonText = new String(bytes, offset, bytes.length - offset, StandardCharsets.UTF_8);
        try {
            JsonNode payload = jsonMapper.readTree(jsonText);
            JsonNode schema = jsonMapper.readTree(rawJsonSchema);
            List<String> violations = new ArrayList<>();
            validateNode("$", payload, schema, violations, 0);
            String pretty = jsonMapper.writerWithDefaultPrettyPrinter().writeValueAsString(payload);
            return new ValidationOutcome(violations.isEmpty(), pretty, List.copyOf(violations));
        } catch (Exception ex) {
            return new ValidationOutcome(false, null, List.of("JSON Schema parse/validation error: " + ex.getMessage()));
        }
    }

    public DriftAnalysis analyzeDrift(String writerRawSchema, String latestRawSchema, long writerId, long latestId) {
        if (writerId > 0 && latestId > 0 && writerId == latestId) {
            return new DriftAnalysis(false, false, List.of());
        }
        try {
            JsonNode writer = jsonMapper.readTree(writerRawSchema);
            JsonNode latest = jsonMapper.readTree(latestRawSchema);
            if (writer.equals(latest)) {
                return new DriftAnalysis(false, false, List.of());
            }
            List<String> diagnostics = new ArrayList<>();
            boolean breaking = false;

            Set<String> writerRequired = readStringSet(writer.get("required"));
            Set<String> latestRequired = readStringSet(latest.get("required"));
            for (String req : latestRequired) {
                if (!writerRequired.contains(req)) {
                    breaking = true;
                    diagnostics.add("BREAKING_JSON_SCHEMA_DRIFT [ADDED_REQUIRED_FIELD]: '" + req
                            + "' is required in latest schema");
                }
            }
            JsonNode writerProps = writer.get("properties");
            JsonNode latestProps = latest.get("properties");
            if (writerProps != null && writerProps.isObject() && latestProps != null && latestProps.isObject()) {
                for (String propName : writerProps.propertyNames()) {
                    JsonNode lp = latestProps.get(propName);
                    if (lp != null) {
                        String wt = writerProps.get(propName).has("type")
                                ? writerProps.get(propName).get("type").asString()
                                : "";
                        String lt = lp.has("type") ? lp.get("type").asString() : "";
                        if (!wt.isEmpty() && !lt.isEmpty() && !wt.equals(lt)) {
                            breaking = true;
                            diagnostics.add("BREAKING_JSON_SCHEMA_DRIFT [TYPE_CHANGED]: property '"
                                    + propName + "' changed from " + wt + " to " + lt);
                        }
                    }
                }
            }
            if (diagnostics.isEmpty()) {
                diagnostics.add("NON_BREAKING_JSON_SCHEMA_EVOLUTION: schema #" + writerId + " -> #" + latestId);
            }
            return new DriftAnalysis(true, breaking, List.copyOf(diagnostics));
        } catch (Exception ex) {
            return new DriftAnalysis(true, false, List.of("JSON Schema drift comparison skipped: " + ex.getMessage()));
        }
    }

    private void validateNode(String path, JsonNode value, JsonNode schema, List<String> violations, int depth) {
        if (depth > 32 || schema == null || !schema.isObject()) {
            return;
        }
        if (schema.has("type")) {
            if (!matchesType(value, schema.get("type"))) {
                violations.add("Type mismatch at " + path + ": expected " + schema.get("type") + " but got " + value.getNodeType());
                return;
            }
        }
        if (schema.has("enum") && schema.get("enum").isArray()) {
            boolean matched = false;
            for (JsonNode allowed : schema.get("enum")) {
                if (allowed.equals(value)) {
                    matched = true;
                    break;
                }
            }
            if (!matched) {
                violations.add("Enum violation at " + path + ": value " + value + " not in allowed set");
            }
        }
        if (value.isObject()) {
            Set<String> required = readStringSet(schema.get("required"));
            for (String req : required) {
                if (!value.has(req) || value.get(req).isNull()) {
                    violations.add("Missing required property at " + path + "." + req);
                }
            }
            JsonNode props = schema.get("properties");
            boolean forbidAdditional = schema.has("additionalProperties")
                    && schema.get("additionalProperties").isBoolean()
                    && !schema.get("additionalProperties").asBoolean();
            for (String field : value.propertyNames()) {
                JsonNode propSchema = props != null && props.isObject() ? props.get(field) : null;
                if (propSchema != null) {
                    validateNode(path + "." + field, value.get(field), propSchema, violations, depth + 1);
                } else if (forbidAdditional) {
                    violations.add("Additional property forbidden at " + path + "." + field);
                }
            }
        } else if (value.isArray() && schema.has("items")) {
            JsonNode itemSchema = schema.get("items");
            int idx = 0;
            for (JsonNode item : value) {
                if (idx >= 200) {
                    break;
                }
                validateNode(path + "[" + idx + "]", item, itemSchema, violations, depth + 1);
                idx++;
            }
        }
    }

    private static boolean matchesType(JsonNode value, JsonNode typeNode) {
        if (typeNode.isArray()) {
            for (JsonNode candidate : typeNode) {
                if (matchesSingleType(value, candidate.asString())) {
                    return true;
                }
            }
            return false;
        }
        return matchesSingleType(value, typeNode.asString());
    }

    private static boolean matchesSingleType(JsonNode value, String expected) {
        return switch (expected) {
            case "object" -> value.isObject();
            case "array" -> value.isArray();
            case "string" -> value.isString();
            case "integer" -> value.isIntegralNumber();
            case "number" -> value.isNumber();
            case "boolean" -> value.isBoolean();
            case "null" -> value.isNull();
            default -> true;
        };
    }

    private static Set<String> readStringSet(@Nullable JsonNode arr) {
        if (arr == null || !arr.isArray()) {
            return Set.of();
        }
        Set<String> result = new LinkedHashSet<>();
        for (JsonNode n : arr) {
            if (n.isString()) {
                result.add(n.asString());
            }
        }
        return Set.copyOf(result);
    }

    public record ValidationOutcome(boolean valid, @Nullable String prettyJson, List<String> violations) {}

    public record DriftAnalysis(boolean drifted, boolean breakingDrift, List<String> diagnostics) {}
}
