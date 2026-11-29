package io.github.duhanguler.dltdeck.mcp;

import java.io.IOException;
import java.net.URI;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import org.jspecify.annotations.Nullable;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.web.servlet.function.ServerRequest;
import org.springframework.web.servlet.function.ServerResponse;
import tools.jackson.core.JacksonException;
import tools.jackson.core.type.TypeReference;
import tools.jackson.databind.json.JsonMapper;

/**
 * Isolated WebMvc.fn Streamable HTTP transport handler for fail-closed MCP JSON-RPC 2.0 requests.
 * Enforces {@code Origin} DNS-rebinding protection and never touches host {@code WebMvcConfigurer}
 * or host {@code ObjectMapper} beans.
 */
public final class DltDeckMcpWebHandler {

    private static final TypeReference<Map<String, Object>> MAP_TYPE = new TypeReference<>() {};

    private final DltDeckMcpToolRegistry toolRegistry;
    private final DltDeckMcpProperties mcpProperties;
    private final JsonMapper privateJsonMapper;

    public DltDeckMcpWebHandler(
            DltDeckMcpToolRegistry toolRegistry,
            DltDeckMcpProperties mcpProperties,
            JsonMapper privateJsonMapper) {
        this.toolRegistry = toolRegistry;
        this.mcpProperties = mcpProperties;
        this.privateJsonMapper = privateJsonMapper;
    }

    public ServerResponse handlePost(ServerRequest request) {
        ServerResponse originRejection = validateOrigin(request);
        if (originRejection != null) {
            return originRejection;
        }
        Map<String, Object> rpcRequest;
        try {
            byte[] bytes = request.servletRequest().getInputStream().readAllBytes();
            if (bytes.length == 0) {
                return jsonRpcError(HttpStatus.BAD_REQUEST, null, -32700, "Empty JSON-RPC request body");
            }
            rpcRequest = privateJsonMapper.readValue(bytes, MAP_TYPE);
        } catch (JacksonException ex) {
            return jsonRpcError(HttpStatus.BAD_REQUEST, null, -32700, "Parse error: malformed JSON-RPC payload");
        } catch (IOException ex) {
            return jsonRpcError(HttpStatus.BAD_REQUEST, null, -32700, "Failed to read JSON-RPC request body");
        }

        if (toolRegistry.isNotification(rpcRequest)) {
            return ServerResponse.accepted()
                    .header(HttpHeaders.CACHE_CONTROL, "no-store")
                    .header("MCP-Protocol-Version", DltDeckMcpToolRegistry.PROTOCOL_VERSION)
                    .build();
        }

        Map<String, Object> rpcResponse = toolRegistry.handleJsonRpc(rpcRequest);
        String json = privateJsonMapper.writeValueAsString(rpcResponse);
        return ServerResponse.ok()
                .contentType(MediaType.APPLICATION_JSON)
                .header(HttpHeaders.CACHE_CONTROL, "no-store")
                .header("MCP-Protocol-Version", DltDeckMcpToolRegistry.PROTOCOL_VERSION)
                .body(json);
    }

    public ServerResponse handleMethodNotAllowed(ServerRequest request) {
        ServerResponse originRejection = validateOrigin(request);
        if (originRejection != null) {
            return originRejection;
        }
        return ServerResponse.status(HttpStatus.METHOD_NOT_ALLOWED)
                .header(HttpHeaders.ALLOW, "POST")
                .header(HttpHeaders.CACHE_CONTROL, "no-store")
                .build();
    }

    private @Nullable ServerResponse validateOrigin(ServerRequest request) {
        String origin = request.headers().firstHeader(HttpHeaders.ORIGIN);
        if (origin == null || origin.isBlank()) {
            return null;
        }
        if (isOriginAllowed(origin.trim(), mcpProperties.getAllowedOrigins())) {
            return null;
        }
        return jsonRpcError(
                HttpStatus.FORBIDDEN,
                null,
                -32003,
                "Origin not allowed by MCP DNS-rebinding policy");
    }

    static boolean isOriginAllowed(String origin, List<String> allowedOrigins) {
        if (!allowedOrigins.isEmpty()) {
            for (String allowed : allowedOrigins) {
                if (allowed != null && allowed.trim().equalsIgnoreCase(origin)) {
                    return true;
                }
            }
            return false;
        }
        try {
            URI uri = URI.create(origin);
            String scheme = uri.getScheme();
            String host = uri.getHost();
            if (scheme == null || host == null) {
                return false;
            }
            String lowerScheme = scheme.toLowerCase(Locale.ROOT);
            if (!"http".equals(lowerScheme) && !"https".equals(lowerScheme)) {
                return false;
            }
            String lowerHost = host.toLowerCase(Locale.ROOT);
            return "localhost".equals(lowerHost)
                    || "127.0.0.1".equals(lowerHost)
                    || "[::1]".equals(lowerHost);
        } catch (IllegalArgumentException ex) {
            return false;
        }
    }

    private ServerResponse jsonRpcError(HttpStatus status, @Nullable Object id, int code, String message) {
        Map<String, Object> body = new java.util.LinkedHashMap<>();
        body.put("jsonrpc", "2.0");
        if (id != null) {
            body.put("id", id);
        }
        body.put("error", Map.of("code", code, "message", message));
        String json = privateJsonMapper.writeValueAsString(body);
        return ServerResponse.status(status)
                .contentType(MediaType.APPLICATION_JSON)
                .header(HttpHeaders.CACHE_CONTROL, "no-store")
                .body(json);
    }
}
