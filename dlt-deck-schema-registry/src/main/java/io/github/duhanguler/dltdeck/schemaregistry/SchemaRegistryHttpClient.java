package io.github.duhanguler.dltdeck.schemaregistry;

import io.github.duhanguler.dltdeck.core.model.SchemaInspectionResult.RegistryType;
import io.github.duhanguler.dltdeck.core.model.SchemaInspectionResult.SchemaType;
import java.net.URI;
import java.net.URLEncoder;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Base64;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.locks.ReentrantLock;
import javax.net.ssl.SSLContext;
import org.jspecify.annotations.Nullable;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;

/**
 * Pure JDK 25 {@link HttpClient} Confluent &amp; Apicurio (v2/v3) Schema Registry client.
 *
 * <p>Security &amp; resilience properties:
 * <ul>
 *   <li>SSRF-safe: connects strictly to statically configured base URLs; never follows URLs from Kafka headers.</li>
 *   <li>Zero Confluent client SDK or Jackson 2 code dependencies (parses registry JSON via Jackson 3).</li>
 *   <li>Bounded thread-safe LRU cache with both positive TTL and negative TTL so an unreachable registry never stalls DLT inspection.</li>
 * </ul>
 */
public final class SchemaRegistryHttpClient {

    private static final Logger log = LoggerFactory.getLogger(SchemaRegistryHttpClient.class);
    private static final int MAX_REFERENCE_DEPTH = 8;

    private final SchemaRegistryProperties properties;
    private final List<String> baseUrls;
    private final HttpClient httpClient;
    private final JsonMapper jsonMapper;
    private final Clock clock;
    private final ReentrantLock cacheLock = new ReentrantLock();
    private final Map<String, CacheEntry> cache;

    public SchemaRegistryHttpClient(SchemaRegistryProperties properties, JsonMapper jsonMapper, Clock clock) {
        this(properties, jsonMapper, clock, null);
    }

    public SchemaRegistryHttpClient(
            SchemaRegistryProperties properties,
            JsonMapper jsonMapper,
            Clock clock,
            @Nullable SSLContext sslContext) {
        this.properties = properties;
        this.baseUrls = normalizeUrls(properties.getUrls());
        HttpClient.Builder builder = HttpClient.newBuilder()
                .connectTimeout(properties.getConnectTimeout())
                .followRedirects(HttpClient.Redirect.NEVER);
        if (sslContext != null) {
            builder.sslContext(sslContext);
        }
        this.httpClient = builder.build();
        this.jsonMapper = jsonMapper;
        this.clock = clock;
        int maxEntries = Math.max(16, properties.getMaxCacheEntries());
        this.cache = new LinkedHashMap<>(Math.min(128, maxEntries), 0.75f, true) {
            @Override
            protected boolean removeEldestEntry(Map.Entry<String, CacheEntry> eldest) {
                return size() > maxEntries;
            }
        };
    }

    public RegistryType registryType() {
        return properties.getType();
    }

    public Optional<FetchedSchema> fetchById(long schemaId, boolean contentIdLookup) {
        if (schemaId <= 0 || baseUrls.isEmpty()) {
            return Optional.empty();
        }
        String cacheKey = (contentIdLookup ? "cid:" : "id:") + schemaId;
        CacheEntry cached = readCacheEntry(cacheKey);
        if (cached != null) {
            return Optional.ofNullable(cached.schema());
        }
        Optional<FetchedSchema> fetched = properties.getType() == RegistryType.APICURIO
                ? fetchApicurioById(schemaId, contentIdLookup)
                : fetchConfluentById(schemaId);
        writeCache(cacheKey, fetched.orElse(null));
        return fetched;
    }

    public Optional<FetchedSchema> fetchLatestBySubject(String subject) {
        if (subject == null || subject.isBlank() || baseUrls.isEmpty()) {
            return Optional.empty();
        }
        String cacheKey = "latest:" + subject;
        CacheEntry cached = readCacheEntry(cacheKey);
        if (cached != null) {
            return Optional.ofNullable(cached.schema());
        }
        Optional<FetchedSchema> fetched = properties.getType() == RegistryType.APICURIO
                ? fetchApicurioLatest(subject)
                : fetchConfluentSubjectVersion(subject, "latest");
        writeCache(cacheKey, fetched.orElse(null));
        return fetched;
    }

    public Optional<FetchedSchema> fetchSubjectVersion(String subject, int version) {
        if (subject == null || subject.isBlank() || version <= 0 || baseUrls.isEmpty()) {
            return Optional.empty();
        }
        String cacheKey = "sv:" + subject + ":" + version;
        CacheEntry cached = readCacheEntry(cacheKey);
        if (cached != null) {
            return Optional.ofNullable(cached.schema());
        }
        Optional<FetchedSchema> fetched = properties.getType() == RegistryType.APICURIO
                ? fetchApicurioSubjectVersion(subject, version)
                : fetchConfluentSubjectVersion(subject, Integer.toString(version));
        writeCache(cacheKey, fetched.orElse(null));
        return fetched;
    }

    /**
     * Resolves transitive schema references (such as Protobuf imports) up to {@link #MAX_REFERENCE_DEPTH}.
     */
    public Map<String, String> resolveReferences(FetchedSchema rootSchema) {
        if (rootSchema.references().isEmpty()) {
            return Map.of();
        }
        Map<String, String> resolved = new LinkedHashMap<>();
        resolveReferencesRecursive(rootSchema.references(), resolved, 0);
        return Map.copyOf(resolved);
    }

    private void resolveReferencesRecursive(
            List<SchemaReference> refs, Map<String, String> accumulator, int depth) {
        if (depth >= MAX_REFERENCE_DEPTH || refs.isEmpty()) {
            return;
        }
        for (SchemaReference ref : refs) {
            if (accumulator.containsKey(ref.name())) {
                continue;
            }
            Optional<FetchedSchema> target = fetchSubjectVersion(ref.subject(), ref.version());
            if (target.isPresent()) {
                accumulator.put(ref.name(), target.get().rawSchema());
                resolveReferencesRecursive(target.get().references(), accumulator, depth + 1);
            }
        }
    }

    private Optional<FetchedSchema> fetchConfluentById(long schemaId) {
        Optional<String> body = getWithFailover("/schemas/ids/" + schemaId);
        if (body.isEmpty()) {
            return Optional.empty();
        }
        return parseConfluentPayload(body.get(), schemaId, null, null);
    }

    private Optional<FetchedSchema> fetchConfluentSubjectVersion(String subject, String version) {
        String encodedSubject = URLEncoder.encode(subject, StandardCharsets.UTF_8);
        Optional<String> body = getWithFailover("/subjects/" + encodedSubject + "/versions/" + version);
        if (body.isEmpty()) {
            return Optional.empty();
        }
        return parseConfluentPayload(body.get(), null, subject, null);
    }

    private Optional<FetchedSchema> fetchApicurioById(long id, boolean contentIdLookup) {
        String v3Path = contentIdLookup
                ? "/apis/registry/v3/ids/contentIds/" + id
                : "/apis/registry/v3/ids/globalIds/" + id;
        Optional<HttpPayload> res = getWithFailoverRaw(v3Path);
        if (res.isEmpty()) {
            String v2Path = contentIdLookup
                    ? "/apis/registry/v2/ids/contentIds/" + id
                    : "/apis/registry/v2/ids/globalIds/" + id;
            res = getWithFailoverRaw(v2Path);
        }
        if (res.isEmpty()) {
            return Optional.empty();
        }
        HttpPayload payload = res.get();
        SchemaType inferredType = inferSchemaType(payload.contentType(), payload.body());
        return Optional.of(new FetchedSchema(id, inferredType, payload.body(), null, null, List.of()));
    }

    private Optional<FetchedSchema> fetchApicurioLatest(String artifactId) {
        String group = URLEncoder.encode(properties.getApicurioGroup(), StandardCharsets.UTF_8);
        String encodedArtifact = URLEncoder.encode(artifactId, StandardCharsets.UTF_8);
        // Try Apicurio Confluent-compat endpoint first (returns id + version + schemaType), then native v3/v2
        Optional<String> ccompat =
                getWithFailover("/apis/ccompat/v7/subjects/" + encodedArtifact + "/versions/latest");
        if (ccompat.isPresent()) {
            return parseConfluentPayload(ccompat.get(), null, artifactId, null);
        }
        Optional<HttpPayload> nativeV3 = getWithFailoverRaw(
                "/apis/registry/v3/groups/" + group + "/artifacts/" + encodedArtifact + "/versions/branch=latest/content");
        if (nativeV3.isEmpty()) {
            nativeV3 = getWithFailoverRaw(
                    "/apis/registry/v2/groups/" + group + "/artifacts/" + encodedArtifact);
        }
        return nativeV3.map(p -> new FetchedSchema(
                -1L, inferSchemaType(p.contentType(), p.body()), p.body(), artifactId, null, List.of()));
    }

    private Optional<FetchedSchema> fetchApicurioSubjectVersion(String artifactId, int version) {
        String encodedArtifact = URLEncoder.encode(artifactId, StandardCharsets.UTF_8);
        Optional<String> ccompat =
                getWithFailover("/apis/ccompat/v7/subjects/" + encodedArtifact + "/versions/" + version);
        if (ccompat.isPresent()) {
            return parseConfluentPayload(ccompat.get(), null, artifactId, version);
        }
        String group = URLEncoder.encode(properties.getApicurioGroup(), StandardCharsets.UTF_8);
        Optional<HttpPayload> nativeV3 = getWithFailoverRaw(
                "/apis/registry/v3/groups/" + group + "/artifacts/" + encodedArtifact + "/versions/" + version + "/content");
        return nativeV3.map(p -> new FetchedSchema(
                -1L, inferSchemaType(p.contentType(), p.body()), p.body(), artifactId, version, List.of()));
    }

    private Optional<FetchedSchema> parseConfluentPayload(
            String json, @Nullable Long fallbackId, @Nullable String fallbackSubject, @Nullable Integer fallbackVersion) {
        try {
            JsonNode root = jsonMapper.readTree(json);
            JsonNode schemaNode = root.get("schema");
            if (schemaNode == null || schemaNode.isNull()) {
                return Optional.empty();
            }
            String rawSchema = schemaNode.asString();
            long id = root.hasNonNull("id") ? root.get("id").asLong() : (fallbackId == null ? -1L : fallbackId);
            String subject = root.hasNonNull("subject") ? root.get("subject").asString() : fallbackSubject;
            Integer version = root.hasNonNull("version")
                    ? Integer.valueOf(root.get("version").asInt())
                    : fallbackVersion;
            String typeStr = root.hasNonNull("schemaType") ? root.get("schemaType").asString() : "AVRO";
            SchemaType schemaType = parseSchemaType(typeStr, rawSchema);

            List<SchemaReference> refs = new ArrayList<>();
            JsonNode refsNode = root.get("references");
            if (refsNode != null && refsNode.isArray()) {
                for (JsonNode ref : refsNode) {
                    if (ref.hasNonNull("name") && ref.hasNonNull("subject") && ref.hasNonNull("version")) {
                        refs.add(new SchemaReference(
                                ref.get("name").asString(),
                                ref.get("subject").asString(),
                                ref.get("version").asInt()));
                    }
                }
            }
            return Optional.of(new FetchedSchema(id, schemaType, rawSchema, subject, version, List.copyOf(refs)));
        } catch (Exception ex) {
            log.warn("Failed to parse Schema Registry response: {}", ex.getMessage());
            return Optional.empty();
        }
    }

    private Optional<String> getWithFailover(String relativePath) {
        return getWithFailoverRaw(relativePath).map(HttpPayload::body);
    }

    private Optional<HttpPayload> getWithFailoverRaw(String relativePath) {
        for (String baseUrl : baseUrls) {
            try {
                URI uri = URI.create(baseUrl + relativePath);
                HttpRequest.Builder reqBuilder = HttpRequest.newBuilder(uri)
                        .timeout(properties.getReadTimeout())
                        .header("Accept", "application/vnd.schemaregistry.v1+json, application/json, */*")
                        .GET();
                applyAuth(reqBuilder);
                HttpResponse<String> response =
                        httpClient.send(reqBuilder.build(), HttpResponse.BodyHandlers.ofString(StandardCharsets.UTF_8));
                int code = response.statusCode();
                if (code >= 200 && code < 300) {
                    String contentType = response.headers().firstValue("Content-Type").orElse("");
                    return Optional.of(new HttpPayload(response.body(), contentType));
                }
                if (code == 404) {
                    return Optional.empty();
                }
                log.debug("Schema Registry {} returned HTTP {} for {}", baseUrl, code, relativePath);
            } catch (InterruptedException ex) {
                Thread.currentThread().interrupt();
                return Optional.empty();
            } catch (Exception ex) {
                log.debug("Schema Registry request to {}{} failed: {}", baseUrl, relativePath, ex.getMessage());
            }
        }
        return Optional.empty();
    }

    private void applyAuth(HttpRequest.Builder builder) {
        String token = properties.getBearerToken();
        if (token != null && !token.isBlank()) {
            builder.header("Authorization", "Bearer " + token.trim());
            return;
        }
        String user = properties.getUsername();
        if (user != null && !user.isBlank()) {
            String pass = properties.getPassword() == null ? "" : properties.getPassword();
            String encoded = Base64.getEncoder().encodeToString((user + ":" + pass).getBytes(StandardCharsets.UTF_8));
            builder.header("Authorization", "Basic " + encoded);
        }
    }

    private @Nullable CacheEntry readCacheEntry(String key) {
        Instant now = Instant.now(clock);
        cacheLock.lock();
        try {
            CacheEntry entry = cache.get(key);
            if (entry == null) {
                return null;
            }
            if (now.isAfter(entry.expiresAt())) {
                cache.remove(key);
                return null;
            }
            return entry;
        } finally {
            cacheLock.unlock();
        }
    }

    private void writeCache(String key, @Nullable FetchedSchema value) {
        Duration ttl = value != null ? properties.getCacheTtl() : properties.getNegativeCacheTtl();
        if (ttl.isZero() || ttl.isNegative()) {
            return;
        }
        Instant expiresAt = Instant.now(clock).plus(ttl);
        cacheLock.lock();
        try {
            cache.put(key, new CacheEntry(value, expiresAt));
        } finally {
            cacheLock.unlock();
        }
    }

    private static List<String> normalizeUrls(List<String> urls) {
        List<String> normalized = new ArrayList<>();
        for (String raw : urls) {
            if (raw == null || raw.isBlank()) {
                continue;
            }
            String trimmed = raw.trim();
            while (trimmed.endsWith("/")) {
                trimmed = trimmed.substring(0, trimmed.length() - 1);
            }
            URI parsed = URI.create(trimmed);
            String scheme = parsed.getScheme();
            if (scheme == null || (!"http".equalsIgnoreCase(scheme) && !"https".equalsIgnoreCase(scheme))) {
                throw new IllegalArgumentException("Schema Registry URL must use http or https scheme: " + trimmed);
            }
            normalized.add(trimmed);
        }
        return List.copyOf(normalized);
    }

    private static SchemaType parseSchemaType(String schemaType, String rawSchema) {
        String upper = schemaType.trim().toUpperCase(Locale.ROOT);
        if ("PROTOBUF".equals(upper)) {
            return SchemaType.PROTOBUF;
        }
        if ("JSON".equals(upper) || "JSON_SCHEMA".equals(upper)) {
            return SchemaType.JSON_SCHEMA;
        }
        if ("AVRO".equals(upper)) {
            return SchemaType.AVRO;
        }
        return inferSchemaType("", rawSchema);
    }

    private static SchemaType inferSchemaType(String contentType, String body) {
        String ct = contentType.toLowerCase(Locale.ROOT);
        String trimmed = body.trim();
        if (ct.contains("protobuf") || trimmed.startsWith("syntax") || trimmed.contains("message ")) {
            return SchemaType.PROTOBUF;
        }
        if (trimmed.contains("\"$schema\"") || trimmed.contains("\"properties\"")) {
            return SchemaType.JSON_SCHEMA;
        }
        return SchemaType.AVRO;
    }

    public record SchemaReference(String name, String subject, int version) {}

    public record FetchedSchema(
            long id,
            SchemaType schemaType,
            String rawSchema,
            @Nullable String subject,
            @Nullable Integer version,
            List<SchemaReference> references) {}

    private record HttpPayload(String body, String contentType) {}

    private record CacheEntry(@Nullable FetchedSchema schema, Instant expiresAt) {}
}
