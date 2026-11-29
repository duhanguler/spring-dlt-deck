package io.github.duhanguler.dltdeck.mcp;

import io.github.duhanguler.dltdeck.core.context.ActorContext;
import io.github.duhanguler.dltdeck.core.context.ActorRole;
import io.github.duhanguler.dltdeck.starter.config.DltDeckProperties;
import io.github.duhanguler.dltdeck.starter.security.OAuth2ClaimExtractor;
import java.io.IOException;
import java.net.URI;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import org.jspecify.annotations.Nullable;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.util.ClassUtils;
import org.springframework.web.servlet.function.ServerRequest;
import org.springframework.web.servlet.function.ServerResponse;
import tools.jackson.core.JacksonException;
import tools.jackson.core.type.TypeReference;
import tools.jackson.databind.json.JsonMapper;

/**
 * Isolated WebMvc.fn Streamable HTTP transport handler for fail-closed MCP JSON-RPC 2.0 requests.
 * Enforces {@code Origin} DNS-rebinding protection, propagates authenticated caller groups under
 * locked {@link ActorRole#MCP_AGENT}, and never touches host {@code WebMvcConfigurer} or host {@code ObjectMapper}.
 */
public final class DltDeckMcpWebHandler {

    private static final TypeReference<Map<String, Object>> MAP_TYPE = new TypeReference<>() {};
    private static final boolean SECURITY_PRESENT = ClassUtils.isPresent(
            "org.springframework.security.core.context.SecurityContextHolder",
            DltDeckMcpWebHandler.class.getClassLoader());

    private final DltDeckMcpToolRegistry toolRegistry;
    private final DltDeckMcpProperties mcpProperties;
    private final DltDeckProperties deckProperties;
    private final JsonMapper privateJsonMapper;

    public DltDeckMcpWebHandler(
            DltDeckMcpToolRegistry toolRegistry,
            DltDeckMcpProperties mcpProperties,
            JsonMapper privateJsonMapper) {
        this(toolRegistry, mcpProperties, new DltDeckProperties(), privateJsonMapper);
    }

    public DltDeckMcpWebHandler(
            DltDeckMcpToolRegistry toolRegistry,
            DltDeckMcpProperties mcpProperties,
            DltDeckProperties deckProperties,
            JsonMapper privateJsonMapper) {
        this.toolRegistry = toolRegistry;
        this.mcpProperties = mcpProperties;
        this.deckProperties = deckProperties;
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

        ActorContext mcpActor = resolveAuthenticatedMcpActor(request);
        Map<String, Object> rpcResponse = ScopedValue.where(ActorContext.CURRENT, mcpActor)
                .call(() -> toolRegistry.handleJsonRpc(rpcRequest));
        String json = privateJsonMapper.writeValueAsString(rpcResponse);
        return ServerResponse.ok()
                .contentType(MediaType.APPLICATION_JSON)
                .header(HttpHeaders.CACHE_CONTROL, "no-store")
                .header("MCP-Protocol-Version", DltDeckMcpToolRegistry.PROTOCOL_VERSION)
                .body(json);
    }

    private ActorContext resolveAuthenticatedMcpActor(ServerRequest request) {
        String corrId = request.headers().firstHeader("X-Correlation-Id");
        if (corrId == null || corrId.isBlank()) {
            corrId = UUID.randomUUID().toString();
        }
        if (SECURITY_PRESENT) {
            ActorContext extracted = SpringSecurityActorHelper.resolve(deckProperties, corrId);
            if (extracted != null) {
                return extracted;
            }
        }
        return new ActorContext("mcp-agent", ActorRole.MCP_AGENT, corrId, Set.of());
    }

    private static final class SpringSecurityActorHelper {
        static @Nullable ActorContext resolve(DltDeckProperties deckProperties, String corrId) {
            var auth = org.springframework.security.core.context.SecurityContextHolder.getContext().getAuthentication();
            if (!OAuth2ClaimExtractor.isAuthenticatedNonAnonymous(auth) || auth == null) {
                return null;
            }
            OAuth2ClaimExtractor.ExtractedIdentity identity = OAuth2ClaimExtractor.extract(auth, deckProperties);
            return new ActorContext("mcp-agent", ActorRole.MCP_AGENT, corrId, identity.groups());
        }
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
