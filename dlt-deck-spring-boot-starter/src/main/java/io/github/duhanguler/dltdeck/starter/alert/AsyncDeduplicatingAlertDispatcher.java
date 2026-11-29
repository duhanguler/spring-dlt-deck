package io.github.duhanguler.dltdeck.starter.alert;

import io.github.duhanguler.dltdeck.core.masking.PiiRedactor;
import io.github.duhanguler.dltdeck.core.model.DltAlertEvent;
import io.github.duhanguler.dltdeck.core.spi.DltDeckAlertNotifier;
import io.github.duhanguler.dltdeck.core.spi.IdempotencyKeyStore;
import io.github.duhanguler.dltdeck.starter.config.DltDeckProperties;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.security.GeneralSecurityException;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HexFormat;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.regex.Pattern;
import javax.crypto.Mac;
import javax.crypto.spec.SecretKeySpec;
import org.jspecify.annotations.Nullable;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.context.SmartLifecycle;
import tools.jackson.core.JacksonException;
import tools.jackson.databind.json.JsonMapper;

/**
 * Non-blocking, cluster-deduplicated, PII-redacting incident alert dispatcher.
 *
 * <p>Guarantees:
 * <ul>
 *   <li>Never blocks Kafka ingestion or replay DB transactions (bounded {@link ArrayBlockingQueue} + virtual thread).</li>
 *   <li>Redacts all PII via {@link PiiRedactor} BEFORE leaving the JVM.</li>
 *   <li>Deduplicates alert storms across pods using {@link IdempotencyKeyStore} time-bucket keys (zero extra tables).</li>
 *   <li>Pure JDK 25 {@link HttpClient} with zero external Slack/PagerDuty/Teams SDK dependencies.</li>
 * </ul>
 */
public final class AsyncDeduplicatingAlertDispatcher implements DltDeckAlertNotifier, SmartLifecycle {

    private static final Logger log = LoggerFactory.getLogger(AsyncDeduplicatingAlertDispatcher.class);
    private static final HexFormat LOWER_HEX = HexFormat.of();
    private static final Duration HTTP_TIMEOUT = Duration.ofSeconds(3);
    private static final int LOCAL_DEDUP_CAP = 4096;

    private static final Set<String> SENSITIVE_META_KEYS =
            Set.of("password", "secret", "token", "apikey", "api_key", "authorization", "cookie");

    private final DltDeckProperties properties;
    private final PiiRedactor piiRedactor;
    private final JsonMapper jsonMapper;
    private final @Nullable IdempotencyKeyStore idempotencyKeyStore;
    private final Clock clock;
    private final HttpClient httpClient;
    private final BlockingQueue<DltAlertEvent> queue;
    private final List<CompiledChannel> channels;
    private final Map<String, Instant> localDedupCache = new ConcurrentHashMap<>();

    private final AtomicBoolean running = new AtomicBoolean(false);
    private final AtomicLong dispatchedTotal = new AtomicLong(0L);
    private final AtomicLong failedTotal = new AtomicLong(0L);
    private final AtomicLong deduplicatedTotal = new AtomicLong(0L);
    private final AtomicLong droppedTotal = new AtomicLong(0L);

    private volatile MetricsRecorder metricsRecorder = MetricsRecorder.NO_OP;
    private volatile @Nullable Thread workerThread;

    public AsyncDeduplicatingAlertDispatcher(
            DltDeckProperties properties,
            PiiRedactor piiRedactor,
            JsonMapper jsonMapper,
            @Nullable IdempotencyKeyStore idempotencyKeyStore,
            Clock clock) {
        this.properties = Objects.requireNonNull(properties, "properties must not be null");
        this.piiRedactor = Objects.requireNonNull(piiRedactor, "piiRedactor must not be null");
        this.jsonMapper = Objects.requireNonNull(jsonMapper, "jsonMapper must not be null");
        this.idempotencyKeyStore = idempotencyKeyStore;
        this.clock = Objects.requireNonNull(clock, "clock must not be null");
        this.httpClient = HttpClient.newBuilder()
                .connectTimeout(HTTP_TIMEOUT)
                .followRedirects(HttpClient.Redirect.NEVER)
                .build();
        int capacity = Math.max(1, properties.getAlerts().getMaxQueueSize());
        this.queue = new ArrayBlockingQueue<>(capacity);
        this.channels = compileChannels(properties.getAlerts().getChannels());
    }

    public void setMetricsRecorder(@Nullable MetricsRecorder metricsRecorder) {
        this.metricsRecorder = metricsRecorder == null ? MetricsRecorder.NO_OP : metricsRecorder;
    }

    public boolean hasConfiguredChannels() {
        return !channels.isEmpty();
    }

    public long dispatchedTotal() {
        return dispatchedTotal.get();
    }

    public long failedTotal() {
        return failedTotal.get();
    }

    public long deduplicatedTotal() {
        return deduplicatedTotal.get();
    }

    public long droppedTotal() {
        return droppedTotal.get();
    }

    @Override
    public void notify(DltAlertEvent event) {
        if (event == null || channels.isEmpty()) {
            return;
        }
        if (!queue.offer(event)) {
            droppedTotal.incrementAndGet();
            metricsRecorder.recordDropped();
            log.warn("Alert queue full ({}); dropping {} alert '{}'", queue.size(), event.type(), event.dedupKey());
        }
    }

    /**
     * Synchronously dispatches an event (bypassing dedup and severity/topic filters for {@code TEST_ALERT}),
     * returning per-channel delivery outcomes for {@code POST /api/alerts/test}.
     */
    public List<DeliveryResult> dispatchDirect(DltAlertEvent rawEvent) {
        Objects.requireNonNull(rawEvent, "event must not be null");
        DltAlertEvent safeEvent = sanitizeEvent(rawEvent);
        List<DeliveryResult> results = new ArrayList<>(channels.size());
        for (CompiledChannel ch : channels) {
            boolean matches = safeEvent.type() == DltAlertEvent.AlertType.TEST_ALERT || ch.matches(safeEvent);
            if (!matches) {
                continue;
            }
            DeliveryResult result = deliverToChannel(ch, safeEvent);
            results.add(result);
        }
        return List.copyOf(results);
    }

    @Override
    public void start() {
        if (!running.compareAndSet(false, true)) {
            return;
        }
        Thread worker = Thread.ofVirtual().name("dlt-deck-alert-dispatcher").start(this::drainLoop);
        workerThread = worker;
    }

    @Override
    public void stop() {
        if (!running.compareAndSet(true, false)) {
            return;
        }
        Thread worker = workerThread;
        if (worker != null) {
            worker.interrupt();
            try {
                worker.join(Duration.ofSeconds(5));
            } catch (InterruptedException ex) {
                Thread.currentThread().interrupt();
            }
            workerThread = null;
        }
    }

    @Override
    public boolean isRunning() {
        return running.get();
    }

    @Override
    public int getPhase() {
        return Integer.MAX_VALUE - 40;
    }

    private void drainLoop() {
        while (running.get()) {
            try {
                DltAlertEvent event = queue.poll(500, TimeUnit.MILLISECONDS);
                if (event != null) {
                    processAsyncEvent(event);
                }
            } catch (InterruptedException ex) {
                if (!running.get()) {
                    break;
                }
            } catch (Exception ex) {
                log.debug("Alert dispatcher iteration error: {}", ex.getMessage());
            }
        }
        // Best-effort quick drain of already-queued items on shutdown
        DltAlertEvent remaining;
        while ((remaining = queue.poll()) != null) {
            try {
                processAsyncEvent(remaining);
            } catch (Exception ignored) {
                break;
            }
        }
    }

    private void processAsyncEvent(DltAlertEvent rawEvent) {
        DltAlertEvent safeEvent = sanitizeEvent(rawEvent);
        for (CompiledChannel ch : channels) {
            if (!ch.matches(safeEvent)) {
                continue;
            }
            if (!acquireDedupSlot(ch.source().getName(), safeEvent)) {
                deduplicatedTotal.incrementAndGet();
                metricsRecorder.recordDeduplicated(safeEvent.type().name());
                continue;
            }
            deliverToChannel(ch, safeEvent);
        }
    }

    private boolean acquireDedupSlot(String channelName, DltAlertEvent event) {
        Duration cooldown = properties.getAlerts().getDedupCooldown();
        long cooldownMs = cooldown == null ? 0L : Math.max(0L, cooldown.toMillis());
        if (cooldownMs == 0L) {
            return true;
        }
        long bucket = Math.floorDiv(event.occurredAt().toEpochMilli(), cooldownMs);
        String key = "alert:" + channelName + ":" + event.dedupKey() + ":" + bucket;
        if (idempotencyKeyStore != null) {
            try {
                return idempotencyKeyStore.markIfAbsent(key);
            } catch (Exception ex) {
                log.debug("Cluster alert dedup store unavailable, falling back to local dedup: {}", ex.getMessage());
            }
        }
        Instant now = Instant.now(clock);
        if (localDedupCache.size() >= LOCAL_DEDUP_CAP) {
            localDedupCache.entrySet().removeIf(e -> e.getValue().isBefore(now));
        }
        Instant expiry = now.plusMillis(cooldownMs);
        Instant existing = localDedupCache.putIfAbsent(key, expiry);
        if (existing == null) {
            return true;
        }
        if (existing.isBefore(now)) {
            return localDedupCache.replace(key, existing, expiry);
        }
        return false;
    }

    private DltAlertEvent sanitizeEvent(DltAlertEvent event) {
        String safeTitle = piiRedactor.redactText(event.title());
        String safeSummary = piiRedactor.redactText(event.summary());
        Map<String, String> safeMeta = new LinkedHashMap<>(event.metadata().size());
        for (Map.Entry<String, String> entry : event.metadata().entrySet()) {
            String key = entry.getKey();
            String lower = key.toLowerCase(Locale.ROOT);
            if (SENSITIVE_META_KEYS.contains(lower)
                    || lower.contains("secret")
                    || lower.contains("token")
                    || lower.contains("password")) {
                safeMeta.put(key, "[REDACTED]");
            } else {
                safeMeta.put(key, piiRedactor.redactText(entry.getValue()));
            }
        }
        return new DltAlertEvent(
                event.eventId(),
                event.type(),
                event.severity(),
                event.dedupKey(),
                safeTitle,
                safeSummary,
                event.dltTopic(),
                event.planId(),
                safeMeta,
                event.occurredAt());
    }

    private DeliveryResult deliverToChannel(CompiledChannel channel, DltAlertEvent event) {
        DltDeckProperties.AlertChannel cfg = channel.source();
        byte[] bodyBytes;
        try {
            bodyBytes = buildPayloadBytes(cfg, event);
        } catch (JacksonException ex) {
            failedTotal.incrementAndGet();
            metricsRecorder.recordDispatched(cfg.getName(), event.type().name(), "serialization_error");
            return new DeliveryResult(cfg.getName(), cfg.getType().name(), false, 0, "Serialization failed: " + ex.getOriginalMessage());
        }

        HttpRequest.Builder reqBuilder = HttpRequest.newBuilder(channel.uri())
                .timeout(HTTP_TIMEOUT)
                .header("Content-Type", "application/json")
                .header("User-Agent", "spring-dlt-deck-alert-dispatcher/0.3.0")
                .header("X-Dlt-Deck-Event", event.type().name())
                .header("X-Dlt-Deck-Delivery-Id", event.eventId().toString())
                .POST(HttpRequest.BodyPublishers.ofByteArray(bodyBytes));

        if (cfg.getType() == DltDeckProperties.AlertChannelType.WEBHOOK
                && cfg.getSecret() != null
                && !cfg.getSecret().isBlank()) {
            reqBuilder.header("X-Dlt-Deck-Signature", "sha256=" + hmacSha256Hex(cfg.getSecret(), bodyBytes));
        }

        HttpRequest request = reqBuilder.build();
        int lastStatus = 0;
        String lastError = null;
        for (int attempt = 1; attempt <= 2; attempt++) {
            try {
                HttpResponse<String> response =
                        httpClient.send(request, HttpResponse.BodyHandlers.ofString(StandardCharsets.UTF_8));
                lastStatus = response.statusCode();
                if (lastStatus >= 200 && lastStatus < 300) {
                    dispatchedTotal.incrementAndGet();
                    metricsRecorder.recordDispatched(cfg.getName(), event.type().name(), "success");
                    return new DeliveryResult(cfg.getName(), cfg.getType().name(), true, lastStatus, null);
                }
                lastError = "HTTP " + lastStatus;
                if (lastStatus < 500) {
                    break; // Never retry 4xx client errors
                }
            } catch (InterruptedException ex) {
                Thread.currentThread().interrupt();
                lastError = "Interrupted";
                break;
            } catch (Exception ex) {
                lastError = ex.getClass().getSimpleName() + ": " + ex.getMessage();
            }
            if (attempt == 1) {
                try {
                    Thread.sleep(200L);
                } catch (InterruptedException ex) {
                    Thread.currentThread().interrupt();
                    break;
                }
            }
        }
        failedTotal.incrementAndGet();
        metricsRecorder.recordDispatched(cfg.getName(), event.type().name(), "failure");
        log.warn(
                "Alert delivery failed for channel '{}' ({}) event={}: {}",
                cfg.getName(),
                cfg.getType(),
                event.type(),
                lastError);
        return new DeliveryResult(cfg.getName(), cfg.getType().name(), false, lastStatus, lastError);
    }

    private byte[] buildPayloadBytes(DltDeckProperties.AlertChannel cfg, DltAlertEvent event) throws JacksonException {
        Map<String, Object> payload = switch (cfg.getType()) {
            case WEBHOOK -> buildWebhookPayload(event);
            case SLACK -> buildSlackPayload(event);
            case PAGERDUTY -> buildPagerDutyPayload(cfg, event);
            case TEAMS -> buildTeamsPayload(event);
        };
        return jsonMapper.writeValueAsBytes(payload);
    }

    private Map<String, Object> buildWebhookPayload(DltAlertEvent event) {
        Map<String, Object> root = new LinkedHashMap<>();
        root.put("eventId", event.eventId().toString());
        root.put("type", event.type().name());
        root.put("severity", event.severity().name());
        root.put("dedupKey", event.dedupKey());
        root.put("title", event.title());
        root.put("summary", event.summary());
        if (event.dltTopic() != null) {
            root.put("dltTopic", event.dltTopic());
        }
        if (event.planId() != null) {
            root.put("planId", event.planId().toString());
        }
        root.put("metadata", event.metadata());
        root.put("occurredAt", event.occurredAt().toString());
        root.put("podId", properties.getPodId());
        String consoleUrl = resolveConsoleUrl();
        if (consoleUrl != null) {
            root.put("consoleUrl", consoleUrl);
        }
        return root;
    }

    private Map<String, Object> buildSlackPayload(DltAlertEvent event) {
        String color = switch (event.severity()) {
            case CRITICAL -> "#dc2626";
            case WARN -> "#d97706";
            case INFO -> "#2563eb";
        };
        List<Map<String, Object>> blocks = new ArrayList<>();
        blocks.add(Map.of(
                "type", "header",
                "text", Map.of("type", "plain_text", "text", "[" + event.severity().name() + "] " + truncate(event.title(), 130))));
        blocks.add(Map.of(
                "type", "section",
                "text", Map.of("type", "mrkdwn", "text", event.summary())));

        List<Map<String, Object>> fields = new ArrayList<>();
        fields.add(Map.of("type", "mrkdwn", "text", "*Event:*\n`" + event.type().name() + "`"));
        fields.add(Map.of("type", "mrkdwn", "text", "*Severity:*\n" + event.severity().name()));
        if (event.dltTopic() != null) {
            fields.add(Map.of("type", "mrkdwn", "text", "*DLT Topic:*\n`" + event.dltTopic() + "`"));
        }
        if (event.planId() != null) {
            fields.add(Map.of("type", "mrkdwn", "text", "*Plan ID:*\n`" + event.planId() + "`"));
        }
        blocks.add(Map.of("type", "section", "fields", fields));

        String consoleUrl = resolveConsoleUrl();
        StringBuilder ctx = new StringBuilder("Pod: ").append(properties.getPodId());
        if (!event.metadata().isEmpty()) {
            ctx.append(" | ");
            int count = 0;
            for (Map.Entry<String, String> e : event.metadata().entrySet()) {
                if (count++ > 0) {
                    ctx.append(", ");
                }
                ctx.append(e.getKey()).append('=').append(e.getValue());
                if (count >= 5) {
                    break;
                }
            }
        }
        if (consoleUrl != null) {
            ctx.append(" | <").append(consoleUrl).append("|Open Workbench>");
        }
        blocks.add(Map.of(
                "type", "context",
                "elements", List.of(Map.of("type", "mrkdwn", "text", ctx.toString()))));

        Map<String, Object> attachment = new LinkedHashMap<>();
        attachment.put("color", color);
        attachment.put("blocks", blocks);

        Map<String, Object> root = new LinkedHashMap<>();
        root.put("text", "[" + event.severity().name() + "] " + event.title() + " — " + event.summary());
        root.put("attachments", List.of(attachment));
        return root;
    }

    private Map<String, Object> buildPagerDutyPayload(DltDeckProperties.AlertChannel cfg, DltAlertEvent event) {
        String pdSeverity = switch (event.severity()) {
            case CRITICAL -> "critical";
            case WARN -> "warning";
            case INFO -> "info";
        };
        String routingKey = cfg.getRoutingKey() != null && !cfg.getRoutingKey().isBlank()
                ? cfg.getRoutingKey()
                : (cfg.getSecret() != null ? cfg.getSecret() : "");

        Map<String, Object> customDetails = new LinkedHashMap<>(event.metadata());
        customDetails.put("eventType", event.type().name());
        customDetails.put("title", event.title());
        if (event.planId() != null) {
            customDetails.put("planId", event.planId().toString());
        }
        customDetails.put("podId", properties.getPodId());

        Map<String, Object> payload = new LinkedHashMap<>();
        payload.put("summary", truncate(event.title() + ": " + event.summary(), 1024));
        payload.put("source", "spring-dlt-deck:" + properties.getPodId());
        payload.put("severity", pdSeverity);
        payload.put("timestamp", event.occurredAt().toString());
        if (event.dltTopic() != null) {
            payload.put("component", event.dltTopic());
        }
        payload.put("custom_details", customDetails);

        Map<String, Object> root = new LinkedHashMap<>();
        root.put("routing_key", routingKey);
        root.put("event_action", "trigger");
        root.put("dedup_key", event.dedupKey());
        root.put("payload", payload);
        String consoleUrl = resolveConsoleUrl();
        if (consoleUrl != null) {
            root.put("links", List.of(Map.of("href", consoleUrl, "text", "Open spring-dlt-deck Workbench")));
        }
        return root;
    }

    private Map<String, Object> buildTeamsPayload(DltAlertEvent event) {
        List<Map<String, Object>> facts = new ArrayList<>();
        facts.add(Map.of("title", "Event", "value", event.type().name()));
        facts.add(Map.of("title", "Severity", "value", event.severity().name()));
        if (event.dltTopic() != null) {
            facts.add(Map.of("title", "DLT Topic", "value", event.dltTopic()));
        }
        if (event.planId() != null) {
            facts.add(Map.of("title", "Plan ID", "value", event.planId().toString()));
        }
        for (Map.Entry<String, String> e : event.metadata().entrySet()) {
            facts.add(Map.of("title", e.getKey(), "value", e.getValue()));
        }

        List<Map<String, Object>> body = new ArrayList<>();
        body.add(Map.of(
                "type", "TextBlock",
                "size", "Medium",
                "weight", "Bolder",
                "text", "[" + event.severity().name() + "] " + event.title()));
        body.add(Map.of(
                "type", "TextBlock",
                "wrap", true,
                "text", event.summary()));
        body.add(Map.of("type", "FactSet", "facts", facts));

        Map<String, Object> card = new LinkedHashMap<>();
        card.put("$schema", "http://adaptivecards.io/schemas/adaptive-card.json");
        card.put("type", "AdaptiveCard");
        card.put("version", "1.4");
        card.put("body", body);
        String consoleUrl = resolveConsoleUrl();
        if (consoleUrl != null) {
            card.put("actions", List.of(Map.of("type", "Action.OpenUrl", "title", "Open Workbench", "url", consoleUrl)));
        }

        Map<String, Object> attachment = new LinkedHashMap<>();
        attachment.put("contentType", "application/vnd.microsoft.card.adaptive");
        attachment.put("content", card);

        Map<String, Object> root = new LinkedHashMap<>();
        root.put("type", "message");
        root.put("attachments", List.of(attachment));
        return root;
    }

    private @Nullable String resolveConsoleUrl() {
        String ext = properties.getAlerts().getExternalBaseUrl();
        if (ext == null || ext.isBlank()) {
            return null;
        }
        String trimmed = ext.trim();
        while (trimmed.endsWith("/")) {
            trimmed = trimmed.substring(0, trimmed.length() - 1);
        }
        return trimmed + properties.getBasePath();
    }

    private static List<CompiledChannel> compileChannels(List<DltDeckProperties.AlertChannel> configured) {
        if (configured == null || configured.isEmpty()) {
            return List.of();
        }
        List<CompiledChannel> compiled = new ArrayList<>(configured.size());
        for (DltDeckProperties.AlertChannel ch : configured) {
            if (ch.getUrl() == null || ch.getUrl().isBlank()) {
                continue;
            }
            URI uri = URI.create(ch.getUrl().trim());
            String scheme = uri.getScheme();
            if (scheme == null || (!"http".equalsIgnoreCase(scheme) && !"https".equalsIgnoreCase(scheme))) {
                throw new IllegalArgumentException(
                        "Alert channel '" + ch.getName() + "' URL must use http or https scheme");
            }
            List<Pattern> patterns = new ArrayList<>();
            for (String p : ch.getTopicPatterns()) {
                if (p != null && !p.isBlank()) {
                    if (p.length() > 256) {
                        throw new IllegalArgumentException("Alert topic pattern exceeds 256 chars in channel " + ch.getName());
                    }
                    patterns.add(Pattern.compile(p));
                }
            }
            compiled.add(new CompiledChannel(
                    ch, uri, Set.copyOf(ch.getEventTypes()), List.copyOf(patterns)));
        }
        return List.copyOf(compiled);
    }

    public static String hmacSha256Hex(String secret, byte[] bodyBytes) {
        try {
            Mac mac = Mac.getInstance("HmacSHA256");
            mac.init(new SecretKeySpec(secret.getBytes(StandardCharsets.UTF_8), "HmacSHA256"));
            return LOWER_HEX.formatHex(mac.doFinal(bodyBytes));
        } catch (GeneralSecurityException ex) {
            throw new IllegalStateException("HmacSHA256 unavailable", ex);
        }
    }

    private static String truncate(String s, int maxLen) {
        return s.length() <= maxLen ? s : s.substring(0, maxLen - 3) + "...";
    }

    private record CompiledChannel(
            DltDeckProperties.AlertChannel source,
            URI uri,
            Set<DltAlertEvent.AlertType> allowedTypes,
            List<Pattern> topicPatterns) {

        boolean matches(DltAlertEvent event) {
            if (!event.severity().isAtLeast(source.getMinSeverity())) {
                return false;
            }
            if (!allowedTypes.isEmpty() && !allowedTypes.contains(event.type())) {
                return false;
            }
            if (!topicPatterns.isEmpty()) {
                String topic = event.dltTopic();
                if (topic == null || topic.isBlank()) {
                    return false;
                }
                for (Pattern p : topicPatterns) {
                    if (p.matcher(topic).matches()) {
                        return true;
                    }
                }
                return false;
            }
            return true;
        }
    }

    public record DeliveryResult(
            String channelName,
            String channelType,
            boolean delivered,
            int statusCode,
            @Nullable String error) {}

    public interface MetricsRecorder {
        MetricsRecorder NO_OP = new MetricsRecorder() {
            @Override
            public void recordDispatched(String channel, String eventType, String outcome) {}

            @Override
            public void recordDeduplicated(String eventType) {}

            @Override
            public void recordDropped() {}
        };

        void recordDispatched(String channel, String eventType, String outcome);

        void recordDeduplicated(String eventType);

        void recordDropped();
    }
}
