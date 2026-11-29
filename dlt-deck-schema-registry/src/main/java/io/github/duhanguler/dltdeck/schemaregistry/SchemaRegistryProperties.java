package io.github.duhanguler.dltdeck.schemaregistry;

import io.github.duhanguler.dltdeck.core.model.SchemaInspectionResult.RegistryType;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import org.jspecify.annotations.Nullable;
import org.springframework.boot.context.properties.ConfigurationProperties;

/**
 * Configuration properties for optional {@code dlt-deck-schema-registry} Confluent &amp; Apicurio integration.
 */
@ConfigurationProperties(prefix = "dlt.deck.schema-registry")
public class SchemaRegistryProperties {

    public enum WireIdHandler {
        LEGACY_4BYTE,
        APICURIO_8BYTE
    }

    private boolean enabled = false;
    private RegistryType type = RegistryType.CONFLUENT;
    private List<String> urls = new ArrayList<>();
    private @Nullable String username;
    private @Nullable String password;
    private @Nullable String bearerToken;
    private WireIdHandler wireIdHandler = WireIdHandler.LEGACY_4BYTE;
    private String apicurioGroup = "default";
    private Duration connectTimeout = Duration.ofSeconds(2);
    private Duration readTimeout = Duration.ofSeconds(3);
    private int maxCacheEntries = 1024;
    private Duration cacheTtl = Duration.ofMinutes(10);
    private Duration negativeCacheTtl = Duration.ofSeconds(30);

    public boolean isEnabled() {
        return enabled;
    }

    public void setEnabled(boolean enabled) {
        this.enabled = enabled;
    }

    public RegistryType getType() {
        return type;
    }

    public void setType(RegistryType type) {
        this.type = type;
    }

    public List<String> getUrls() {
        return urls;
    }

    public void setUrls(List<String> urls) {
        this.urls = urls;
    }

    public @Nullable String getUsername() {
        return username;
    }

    public void setUsername(@Nullable String username) {
        this.username = username;
    }

    public @Nullable String getPassword() {
        return password;
    }

    public void setPassword(@Nullable String password) {
        this.password = password;
    }

    public @Nullable String getBearerToken() {
        return bearerToken;
    }

    public void setBearerToken(@Nullable String bearerToken) {
        this.bearerToken = bearerToken;
    }

    public WireIdHandler getWireIdHandler() {
        return wireIdHandler;
    }

    public void setWireIdHandler(WireIdHandler wireIdHandler) {
        this.wireIdHandler = wireIdHandler;
    }

    public String getApicurioGroup() {
        return apicurioGroup;
    }

    public void setApicurioGroup(String apicurioGroup) {
        this.apicurioGroup = apicurioGroup;
    }

    public Duration getConnectTimeout() {
        return connectTimeout;
    }

    public void setConnectTimeout(Duration connectTimeout) {
        this.connectTimeout = connectTimeout;
    }

    public Duration getReadTimeout() {
        return readTimeout;
    }

    public void setReadTimeout(Duration readTimeout) {
        this.readTimeout = readTimeout;
    }

    public int getMaxCacheEntries() {
        return maxCacheEntries;
    }

    public void setMaxCacheEntries(int maxCacheEntries) {
        this.maxCacheEntries = maxCacheEntries;
    }

    public Duration getCacheTtl() {
        return cacheTtl;
    }

    public void setCacheTtl(Duration cacheTtl) {
        this.cacheTtl = cacheTtl;
    }

    public Duration getNegativeCacheTtl() {
        return negativeCacheTtl;
    }

    public void setNegativeCacheTtl(Duration negativeCacheTtl) {
        this.negativeCacheTtl = negativeCacheTtl;
    }
}
