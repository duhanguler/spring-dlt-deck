package io.github.duhanguler.dltdeck.mcp;

import java.util.ArrayList;
import java.util.List;
import org.jspecify.annotations.Nullable;
import org.springframework.boot.context.properties.ConfigurationProperties;

/**
 * Externalized configuration properties for the fail-closed Streamable HTTP MCP endpoint.
 * Disabled by default ({@code dlt.deck.mcp.enabled=false}) so adding the JAR never opens an unintended route.
 */
@ConfigurationProperties(prefix = "dlt.deck.mcp")
public class DltDeckMcpProperties {

    private boolean enabled = false;
    private String path = "/mcp";
    private @Nullable String apiToken;
    private String requiredRole = "DLT_MCP";
    private List<String> allowedOrigins = new ArrayList<>();
    private List<String> allowedTopics = new ArrayList<>();
    private List<String> groups = new ArrayList<>();

    public boolean isEnabled() {
        return enabled;
    }

    public void setEnabled(boolean enabled) {
        this.enabled = enabled;
    }

    public String getPath() {
        return path;
    }

    public void setPath(String path) {
        if (path.isBlank()) {
            this.path = "/mcp";
        } else {
            String normalized = path.startsWith("/") ? path : "/" + path;
            this.path = normalized.endsWith("/") && normalized.length() > 1
                    ? normalized.substring(0, normalized.length() - 1)
                    : normalized;
        }
    }

    public @Nullable String getApiToken() {
        return apiToken;
    }

    public void setApiToken(@Nullable String apiToken) {
        this.apiToken = apiToken;
    }

    public String getRequiredRole() {
        return requiredRole;
    }

    public void setRequiredRole(String requiredRole) {
        this.requiredRole = requiredRole;
    }

    public List<String> getAllowedOrigins() {
        return allowedOrigins;
    }

    public void setAllowedOrigins(List<String> allowedOrigins) {
        this.allowedOrigins = allowedOrigins;
    }

    public List<String> getAllowedTopics() {
        return allowedTopics;
    }

    public void setAllowedTopics(List<String> allowedTopics) {
        this.allowedTopics = allowedTopics;
    }

    public List<String> getGroups() {
        return groups;
    }

    public void setGroups(List<String> groups) {
        this.groups = groups;
    }
}
