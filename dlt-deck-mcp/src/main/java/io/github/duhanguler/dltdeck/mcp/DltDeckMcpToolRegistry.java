package io.github.duhanguler.dltdeck.mcp;

import io.github.duhanguler.dltdeck.core.exception.DltDeckException;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import org.jspecify.annotations.Nullable;
import tools.jackson.databind.json.JsonMapper;

/**
 * JSON-Schema-documented fail-closed MCP tool registry for {@code spring-dlt-deck}.
 * Exposes strictly 4 non-privileged tools: {@code list_dlt_clusters}, {@code inspect_dlt_message},
 * {@code dry_run_dlt_patch}, and {@code draft_replay_plan}.
 *
 * <p>Implements the MCP Streamable HTTP JSON-RPC 2.0 protocol lifecycle ({@code initialize},
 * {@code notifications/initialized}, {@code ping}, {@code tools/list}, {@code tools/call})
 * with zero external SDK dependency overhead.
 */
public final class DltDeckMcpToolRegistry {

    public static final String PROTOCOL_VERSION = "2025-03-26";
    public static final String SERVER_NAME = "spring-dlt-deck-mcp";
    public static final String SERVER_VERSION = "0.3.0";

    public static final String TOOL_LIST_CLUSTERS = "list_dlt_clusters";
    public static final String TOOL_INSPECT_MESSAGE = "inspect_dlt_message";
    public static final String TOOL_DRY_RUN_PATCH = "dry_run_dlt_patch";
    public static final String TOOL_DRAFT_PLAN = "draft_replay_plan";

    private static final Map<String, Object> READ_ONLY_ANNOTATIONS = Map.of(
            "readOnlyHint", true,
            "destructiveHint", false,
            "idempotentHint", true,
            "openWorldHint", false);

    private static final Map<String, Object> DRAFT_ANNOTATIONS = Map.of(
            "readOnlyHint", false,
            "destructiveHint", false,
            "idempotentHint", false,
            "openWorldHint", false);

    private final DltDeckMcpService mcpService;
    private final JsonMapper jsonMapper;

    public DltDeckMcpToolRegistry(DltDeckMcpService mcpService, JsonMapper jsonMapper) {
        this.mcpService = mcpService;
        this.jsonMapper = jsonMapper;
    }

    public List<ToolDescriptor> listTools() {
        return List.of(
                new ToolDescriptor(
                        TOOL_LIST_CLUSTERS,
                        "List deduplicated Kafka DLT exception clusters with failure categories and operator guidance (PII-redacted).",
                        Map.of(
                                "type", "object",
                                "properties", Map.of(
                                        "dltTopic", Map.of("type", "string"),
                                        "limit", Map.of("type", "integer", "default", 20))),
                        READ_ONLY_ANNOTATIONS),
                new ToolDescriptor(
                        TOOL_INSPECT_MESSAGE,
                        "Inspect a single DLT message (always PII-redacted; binary Confluent 0x00 marked NOT_PATCHABLE).",
                        Map.of(
                                "type", "object",
                                "required", List.of("messageId"),
                                "properties", Map.of("messageId", Map.of("type", "string", "format", "uuid"))),
                        READ_ONLY_ANNOTATIONS),
                new ToolDescriptor(
                        TOOL_DRY_RUN_PATCH,
                        "Run a side-effect-free Tier-1 validation dry-run with an optional RFC 7396 JSON Merge Patch.",
                        Map.of(
                                "type", "object",
                                "required", List.of("messageId"),
                                "properties", Map.of(
                                        "messageId", Map.of("type", "string", "format", "uuid"),
                                        "mergePatchJson", Map.of("type", "string"))),
                        READ_ONLY_ANNOTATIONS),
                new ToolDescriptor(
                        TOOL_DRAFT_PLAN,
                        "Draft a PENDING_APPROVAL key-ordered replay plan with frozen planSpecHash for human APPROVER review.",
                        Map.of(
                                "type", "object",
                                "required", List.of("name", "targetTopic"),
                                "properties", Map.of(
                                        "name", Map.of("type", "string"),
                                        "dltTopicFilter", Map.of("type", "string"),
                                        "fingerprintFilter", Map.of("type", "string"),
                                        "targetTopic", Map.of("type", "string"),
                                        "payloadPatchJson", Map.of("type", "string"),
                                        "rateLimitPerSec", Map.of("type", "integer", "default", 50),
                                        "maxRecords", Map.of("type", "integer", "default", 100))),
                        DRAFT_ANNOTATIONS));
    }

    public String invokeTool(String toolName, Map<String, Object> arguments) {
        Object result = switch (toolName) {
            case TOOL_LIST_CLUSTERS -> mcpService.listDltClusters(
                    stringArg(arguments, "dltTopic"), intArg(arguments, "limit", 20));
            case TOOL_INSPECT_MESSAGE -> mcpService.inspectDltMessage(requireUuid(arguments, "messageId"));
            case TOOL_DRY_RUN_PATCH -> mcpService.dryRunDltPatch(
                    requireUuid(arguments, "messageId"), stringArg(arguments, "mergePatchJson"));
            case TOOL_DRAFT_PLAN -> mcpService.draftReplayPlan(
                    requireString(arguments, "name"),
                    stringArg(arguments, "dltTopicFilter"),
                    stringArg(arguments, "fingerprintFilter"),
                    requireString(arguments, "targetTopic"),
                    stringArg(arguments, "payloadPatchJson"),
                    intArg(arguments, "rateLimitPerSec", 50),
                    intArg(arguments, "maxRecords", 100));
            default -> throw new IllegalArgumentException(
                    "Unknown or forbidden MCP tool '" + toolName + "' (fail-closed HITL policy)");
        };
        return jsonMapper.writeValueAsString(result);
    }

    public boolean isNotification(Map<String, Object> request) {
        String method = String.valueOf(request.getOrDefault("method", ""));
        return method.startsWith("notifications/") || (request.get("id") == null && "notifications/initialized".equals(method));
    }

    public Map<String, Object> handleJsonRpc(Map<String, Object> request) {
        Object id = request.get("id");
        String method = String.valueOf(request.getOrDefault("method", ""));
        Map<String, Object> response = new LinkedHashMap<>();
        response.put("jsonrpc", "2.0");
        if (id != null) {
            response.put("id", id);
        }
        if ("initialize".equals(method)) {
            Map<String, Object> result = new LinkedHashMap<>();
            result.put("protocolVersion", PROTOCOL_VERSION);
            result.put("capabilities", Map.of("tools", Map.of("listChanged", false)));
            result.put("serverInfo", Map.of("name", SERVER_NAME, "version", SERVER_VERSION));
            result.put(
                    "instructions",
                    "Fail-closed HITL Kafka DLT triage server. Only PII-redacted inspection, Tier-1 dry-run, "
                            + "and PENDING_APPROVAL plan drafting are permitted; human APPROVER sign-off is required for execution.");
            response.put("result", result);
            return response;
        }
        if ("notifications/initialized".equals(method) || "ping".equals(method)) {
            response.put("result", Map.of());
            return response;
        }
        if ("tools/list".equals(method)) {
            response.put("result", Map.of("tools", listTools()));
            return response;
        }
        if ("tools/call".equals(method)) {
            Object paramsObj = request.get("params");
            if (paramsObj instanceof Map<?, ?> params) {
                Object rawName = params.get("name");
                if (!(rawName instanceof String name) || name.isBlank()) {
                    response.put("error", Map.of("code", -32602, "message", "Missing required tool name"));
                    return response;
                }
                @SuppressWarnings("unchecked")
                Map<String, Object> args = params.get("arguments") instanceof Map<?, ?> m
                        ? (Map<String, Object>) m
                        : Map.of();
                try {
                    String text = invokeTool(name, args);
                    response.put(
                            "result",
                            Map.of(
                                    "content", List.of(Map.of("type", "text", "text", text)),
                                    "isError", false));
                    return response;
                } catch (IllegalArgumentException ex) {
                    response.put("error", Map.of("code", -32602, "message", ex.getMessage() == null ? "Invalid tool arguments" : ex.getMessage()));
                    return response;
                } catch (DltDeckException ex) {
                    String errText = ex.errorCode() + ": " + ex.getMessage();
                    response.put(
                            "result",
                            Map.of(
                                    "content", List.of(Map.of("type", "text", "text", errText)),
                                    "isError", true));
                    return response;
                }
            }
            response.put("error", Map.of("code", -32602, "message", "params object is required for tools/call"));
            return response;
        }
        response.put("error", Map.of("code", -32601, "message", "Unsupported MCP method: " + method));
        return response;
    }

    private static @Nullable String stringArg(Map<String, Object> args, String key) {
        Object v = args.get(key);
        return v == null ? null : String.valueOf(v);
    }

    private static String requireString(Map<String, Object> args, String key) {
        String s = stringArg(args, key);
        if (s == null || s.isBlank()) {
            throw new IllegalArgumentException("Missing required argument: " + key);
        }
        return s;
    }

    private static UUID requireUuid(Map<String, Object> args, String key) {
        return UUID.fromString(requireString(args, key));
    }

    private static int intArg(Map<String, Object> args, String key, int defaultValue) {
        Object v = args.get(key);
        if (v instanceof Number n) {
            return n.intValue();
        }
        if (v instanceof String s && !s.isBlank()) {
            return Integer.parseInt(s.trim());
        }
        return defaultValue;
    }

    public record ToolDescriptor(
            String name,
            String description,
            Map<String, Object> inputSchema,
            Map<String, Object> annotations) {

        public ToolDescriptor(String name, String description, Map<String, Object> inputSchema) {
            this(name, description, inputSchema, Map.of());
        }
    }
}
