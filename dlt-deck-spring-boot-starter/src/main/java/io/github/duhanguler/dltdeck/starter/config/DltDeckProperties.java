package io.github.duhanguler.dltdeck.starter.config;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import org.jspecify.annotations.Nullable;
import org.springframework.boot.context.properties.ConfigurationProperties;

/**
 * Externalized configuration properties for {@code spring-dlt-deck}.
 */
@ConfigurationProperties(prefix = "dlt.deck")
public class DltDeckProperties {

    private boolean enabled = true;
    private String basePath = "/dlt-deck";
    private String podId = "dlt-deck-" + ProcessHandle.current().pid();
    private final Kafka kafka = new Kafka();
    private final Ingestion ingestion = new Ingestion();
    private final Replay replay = new Replay();
    private final Storage storage = new Storage();
    private final Security security = new Security();
    private final Ui ui = new Ui();
    private final Alerts alerts = new Alerts();

    public boolean isEnabled() {
        return enabled;
    }

    public void setEnabled(boolean enabled) {
        this.enabled = enabled;
    }

    public String getBasePath() {
        return basePath;
    }

    public void setBasePath(String basePath) {
        this.basePath = basePath.endsWith("/") && basePath.length() > 1
                ? basePath.substring(0, basePath.length() - 1)
                : basePath;
    }

    public String getPodId() {
        return podId;
    }

    public void setPodId(String podId) {
        this.podId = podId;
    }

    public Kafka getKafka() {
        return kafka;
    }

    public Ingestion getIngestion() {
        return ingestion;
    }

    public Replay getReplay() {
        return replay;
    }

    public Storage getStorage() {
        return storage;
    }

    public Security getSecurity() {
        return security;
    }

    public Ui getUi() {
        return ui;
    }

    public Alerts getAlerts() {
        return alerts;
    }

    public static class Kafka {
        private @Nullable String bootstrapServers;
        private @Nullable String securityProtocol;
        private boolean inheritSpringKafkaProperties = true;
        private java.util.Map<String, String> properties = new java.util.LinkedHashMap<>();
        private java.util.Map<String, String> consumerProperties = new java.util.LinkedHashMap<>();
        private java.util.Map<String, String> producerProperties = new java.util.LinkedHashMap<>();
        private java.util.Map<String, String> adminProperties = new java.util.LinkedHashMap<>();

        public @Nullable String getBootstrapServers() {
            return bootstrapServers;
        }

        public void setBootstrapServers(@Nullable String bootstrapServers) {
            this.bootstrapServers = bootstrapServers;
        }

        public @Nullable String getSecurityProtocol() {
            return securityProtocol;
        }

        public void setSecurityProtocol(@Nullable String securityProtocol) {
            this.securityProtocol = securityProtocol;
        }

        public boolean isInheritSpringKafkaProperties() {
            return inheritSpringKafkaProperties;
        }

        public void setInheritSpringKafkaProperties(boolean inheritSpringKafkaProperties) {
            this.inheritSpringKafkaProperties = inheritSpringKafkaProperties;
        }

        public java.util.Map<String, String> getProperties() {
            return properties;
        }

        public void setProperties(java.util.Map<String, String> properties) {
            this.properties = properties;
        }

        public java.util.Map<String, String> getConsumerProperties() {
            return consumerProperties;
        }

        public void setConsumerProperties(java.util.Map<String, String> consumerProperties) {
            this.consumerProperties = consumerProperties;
        }

        public java.util.Map<String, String> getProducerProperties() {
            return producerProperties;
        }

        public void setProducerProperties(java.util.Map<String, String> producerProperties) {
            this.producerProperties = producerProperties;
        }

        public java.util.Map<String, String> getAdminProperties() {
            return adminProperties;
        }

        public void setAdminProperties(java.util.Map<String, String> adminProperties) {
            this.adminProperties = adminProperties;
        }
    }

    public static class Ingestion {
        private boolean enabled = true;
        private String groupId = "spring-dlt-deck-ingestor";
        private String groupProtocol = "consumer";
        private List<String> topicPatterns = new ArrayList<>(List.of(".*\\.dlt$", ".*-dlt$"));
        private List<String> allowTopics = new ArrayList<>();
        private List<String> denyTopics = new ArrayList<>(List.of("__consumer_offsets", "__transaction_state"));
        private Duration pollTimeout = Duration.ofMillis(500);
        private Duration discoveryInterval = Duration.ofSeconds(15);
        private int batchWindowSize = 100;
        private int maxPollRecords = 250;
        private int maxReplayHops = 3;
        private Duration dbBackpressureThreshold = Duration.ofSeconds(2);
        private Duration backpressurePauseDuration = Duration.ofSeconds(5);

        public boolean isEnabled() {
            return enabled;
        }

        public void setEnabled(boolean enabled) {
            this.enabled = enabled;
        }

        public String getGroupId() {
            return groupId;
        }

        public void setGroupId(String groupId) {
            this.groupId = groupId;
        }

        public String getGroupProtocol() {
            return groupProtocol;
        }

        public void setGroupProtocol(String groupProtocol) {
            this.groupProtocol = groupProtocol;
        }

        public List<String> getTopicPatterns() {
            return topicPatterns;
        }

        public void setTopicPatterns(List<String> topicPatterns) {
            this.topicPatterns = topicPatterns;
        }

        public List<String> getAllowTopics() {
            return allowTopics;
        }

        public void setAllowTopics(List<String> allowTopics) {
            this.allowTopics = allowTopics;
        }

        public List<String> getDenyTopics() {
            return denyTopics;
        }

        public void setDenyTopics(List<String> denyTopics) {
            this.denyTopics = denyTopics;
        }

        public Duration getPollTimeout() {
            return pollTimeout;
        }

        public void setPollTimeout(Duration pollTimeout) {
            this.pollTimeout = pollTimeout;
        }

        public Duration getDiscoveryInterval() {
            return discoveryInterval;
        }

        public void setDiscoveryInterval(Duration discoveryInterval) {
            this.discoveryInterval = discoveryInterval;
        }

        public int getBatchWindowSize() {
            return batchWindowSize;
        }

        public void setBatchWindowSize(int batchWindowSize) {
            this.batchWindowSize = batchWindowSize;
        }

        public int getMaxPollRecords() {
            return maxPollRecords;
        }

        public void setMaxPollRecords(int maxPollRecords) {
            this.maxPollRecords = maxPollRecords;
        }

        public int getMaxReplayHops() {
            return maxReplayHops;
        }

        public void setMaxReplayHops(int maxReplayHops) {
            this.maxReplayHops = maxReplayHops;
        }

        public Duration getDbBackpressureThreshold() {
            return dbBackpressureThreshold;
        }

        public void setDbBackpressureThreshold(Duration dbBackpressureThreshold) {
            this.dbBackpressureThreshold = dbBackpressureThreshold;
        }

        public Duration getBackpressurePauseDuration() {
            return backpressurePauseDuration;
        }

        public void setBackpressurePauseDuration(Duration backpressurePauseDuration) {
            this.backpressurePauseDuration = backpressurePauseDuration;
        }
    }

    public static class Replay {
        private int stripeCount = 8;
        private int maxConcurrentStripes = 4;
        private Duration stripeLeaseDuration = Duration.ofSeconds(30);
        private Duration messageLeaseDuration = Duration.ofSeconds(30);
        private Duration indeterminateSweepInterval = Duration.ofSeconds(15);
        private Duration planPollInterval = Duration.ofSeconds(2);
        private Duration publishTimeout = Duration.ofSeconds(10);
        private int merkleCheckpointBatchSize = 50;
        private int blastRadiusWindowSize = 10;
        private double blastRadiusMaxReDltRatio = 0.25;
        private Duration blastRadiusRetentionWindow = Duration.ofMinutes(10);
        private boolean requireFourEyesApproval = true;
        private int defaultRateLimitPerSec = 50;
        private int defaultMaxRecords = 1000;
        private boolean validateTargetTopicExists = true;

        public int getStripeCount() {
            return stripeCount;
        }

        public void setStripeCount(int stripeCount) {
            this.stripeCount = stripeCount;
        }

        public int getMaxConcurrentStripes() {
            return maxConcurrentStripes;
        }

        public void setMaxConcurrentStripes(int maxConcurrentStripes) {
            this.maxConcurrentStripes = maxConcurrentStripes;
        }

        public Duration getStripeLeaseDuration() {
            return stripeLeaseDuration;
        }

        public void setStripeLeaseDuration(Duration stripeLeaseDuration) {
            this.stripeLeaseDuration = stripeLeaseDuration;
        }

        public Duration getMessageLeaseDuration() {
            return messageLeaseDuration;
        }

        public void setMessageLeaseDuration(Duration messageLeaseDuration) {
            this.messageLeaseDuration = messageLeaseDuration;
        }

        public Duration getIndeterminateSweepInterval() {
            return indeterminateSweepInterval;
        }

        public void setIndeterminateSweepInterval(Duration indeterminateSweepInterval) {
            this.indeterminateSweepInterval = indeterminateSweepInterval;
        }

        public Duration getPlanPollInterval() {
            return planPollInterval;
        }

        public void setPlanPollInterval(Duration planPollInterval) {
            this.planPollInterval = planPollInterval;
        }

        public Duration getPublishTimeout() {
            return publishTimeout;
        }

        public void setPublishTimeout(Duration publishTimeout) {
            this.publishTimeout = publishTimeout;
        }

        public int getMerkleCheckpointBatchSize() {
            return merkleCheckpointBatchSize;
        }

        public void setMerkleCheckpointBatchSize(int merkleCheckpointBatchSize) {
            this.merkleCheckpointBatchSize = merkleCheckpointBatchSize;
        }

        public int getBlastRadiusWindowSize() {
            return blastRadiusWindowSize;
        }

        public void setBlastRadiusWindowSize(int blastRadiusWindowSize) {
            this.blastRadiusWindowSize = blastRadiusWindowSize;
        }

        public double getBlastRadiusMaxReDltRatio() {
            return blastRadiusMaxReDltRatio;
        }

        public void setBlastRadiusMaxReDltRatio(double blastRadiusMaxReDltRatio) {
            this.blastRadiusMaxReDltRatio = blastRadiusMaxReDltRatio;
        }

        public Duration getBlastRadiusRetentionWindow() {
            return blastRadiusRetentionWindow;
        }

        public void setBlastRadiusRetentionWindow(Duration blastRadiusRetentionWindow) {
            this.blastRadiusRetentionWindow = blastRadiusRetentionWindow;
        }

        public boolean isRequireFourEyesApproval() {
            return requireFourEyesApproval;
        }

        public void setRequireFourEyesApproval(boolean requireFourEyesApproval) {
            this.requireFourEyesApproval = requireFourEyesApproval;
        }

        public int getDefaultRateLimitPerSec() {
            return defaultRateLimitPerSec;
        }

        public void setDefaultRateLimitPerSec(int defaultRateLimitPerSec) {
            this.defaultRateLimitPerSec = defaultRateLimitPerSec;
        }

        public int getDefaultMaxRecords() {
            return defaultMaxRecords;
        }

        public void setDefaultMaxRecords(int defaultMaxRecords) {
            this.defaultMaxRecords = defaultMaxRecords;
        }

        public boolean isValidateTargetTopicExists() {
            return validateTargetTopicExists;
        }

        public void setValidateTargetTopicExists(boolean validateTargetTopicExists) {
            this.validateTargetTopicExists = validateTargetTopicExists;
        }
    }

    public static class Storage {
        public static final String DEFAULT_DEV_HMAC_SECRET = "dlt-deck-default-dev-hmac-secret-change-in-prod-32b";

        private boolean autoMigrate = true;
        private int maxPayloadBytes = 1_048_576;
        private int compressionThresholdBytes = 4096;
        private boolean gzipCompression = true;
        private Duration retentionTtl = Duration.ofDays(30);
        private int retentionPurgeBatchSize = 1000;
        private boolean retentionPurgeEnabled = true;
        private Duration retentionPurgeInterval = Duration.ofHours(1);
        private boolean retentionPurgeTerminalOnly = true;
        private Duration idempotencyKeyTtl = Duration.ofDays(7);
        private String cursorHmacSecret = DEFAULT_DEV_HMAC_SECRET;

        public boolean isAutoMigrate() {
            return autoMigrate;
        }

        public void setAutoMigrate(boolean autoMigrate) {
            this.autoMigrate = autoMigrate;
        }

        public int getMaxPayloadBytes() {
            return maxPayloadBytes;
        }

        public void setMaxPayloadBytes(int maxPayloadBytes) {
            this.maxPayloadBytes = maxPayloadBytes;
        }

        public int getCompressionThresholdBytes() {
            return compressionThresholdBytes;
        }

        public void setCompressionThresholdBytes(int compressionThresholdBytes) {
            this.compressionThresholdBytes = compressionThresholdBytes;
        }

        public boolean isGzipCompression() {
            return gzipCompression;
        }

        public void setGzipCompression(boolean gzipCompression) {
            this.gzipCompression = gzipCompression;
        }

        public Duration getRetentionTtl() {
            return retentionTtl;
        }

        public void setRetentionTtl(Duration retentionTtl) {
            this.retentionTtl = retentionTtl;
        }

        public int getRetentionPurgeBatchSize() {
            return retentionPurgeBatchSize;
        }

        public void setRetentionPurgeBatchSize(int retentionPurgeBatchSize) {
            this.retentionPurgeBatchSize = retentionPurgeBatchSize;
        }

        public boolean isRetentionPurgeEnabled() {
            return retentionPurgeEnabled;
        }

        public void setRetentionPurgeEnabled(boolean retentionPurgeEnabled) {
            this.retentionPurgeEnabled = retentionPurgeEnabled;
        }

        public Duration getRetentionPurgeInterval() {
            return retentionPurgeInterval;
        }

        public void setRetentionPurgeInterval(Duration retentionPurgeInterval) {
            this.retentionPurgeInterval = retentionPurgeInterval;
        }

        public boolean isRetentionPurgeTerminalOnly() {
            return retentionPurgeTerminalOnly;
        }

        public void setRetentionPurgeTerminalOnly(boolean retentionPurgeTerminalOnly) {
            this.retentionPurgeTerminalOnly = retentionPurgeTerminalOnly;
        }

        public Duration getIdempotencyKeyTtl() {
            return idempotencyKeyTtl;
        }

        public void setIdempotencyKeyTtl(Duration idempotencyKeyTtl) {
            this.idempotencyKeyTtl = idempotencyKeyTtl;
        }

        public String getCursorHmacSecret() {
            return cursorHmacSecret;
        }

        public void setCursorHmacSecret(String cursorHmacSecret) {
            this.cursorHmacSecret = cursorHmacSecret;
        }
    }

    public static class Security {
        private boolean enabled = true;
        private boolean csrfEnabled = true;
        private boolean failOnDefaultSecrets = false;
        private @Nullable String viewerRole = "DLT_VIEWER";
        private @Nullable String operatorRole = "DLT_OPERATOR";
        private @Nullable String approverRole = "DLT_APPROVER";
        private final Oidc oidc = new Oidc();
        private final TopicRbac topicRbac = new TopicRbac();

        public boolean isEnabled() {
            return enabled;
        }

        public void setEnabled(boolean enabled) {
            this.enabled = enabled;
        }

        public boolean isCsrfEnabled() {
            return csrfEnabled;
        }

        public void setCsrfEnabled(boolean csrfEnabled) {
            this.csrfEnabled = csrfEnabled;
        }

        public boolean isFailOnDefaultSecrets() {
            return failOnDefaultSecrets;
        }

        public void setFailOnDefaultSecrets(boolean failOnDefaultSecrets) {
            this.failOnDefaultSecrets = failOnDefaultSecrets;
        }

        public @Nullable String getViewerRole() {
            return viewerRole;
        }

        public void setViewerRole(@Nullable String viewerRole) {
            this.viewerRole = viewerRole;
        }

        public @Nullable String getOperatorRole() {
            return operatorRole;
        }

        public void setOperatorRole(@Nullable String operatorRole) {
            this.operatorRole = operatorRole;
        }

        public @Nullable String getApproverRole() {
            return approverRole;
        }

        public void setApproverRole(@Nullable String approverRole) {
            this.approverRole = approverRole;
        }

        public Oidc getOidc() {
            return oidc;
        }

        public TopicRbac getTopicRbac() {
            return topicRbac;
        }
    }

    public static class Oidc {
        private List<String> usernameClaims = new ArrayList<>(List.of("preferred_username", "email", "sub"));
        private List<String> groupsClaims = new ArrayList<>(List.of("groups", "roles", "realm_access.roles", "cognito:groups"));
        private List<String> approverGroups = new ArrayList<>();
        private List<String> operatorGroups = new ArrayList<>();
        private List<String> viewerGroups = new ArrayList<>();

        public List<String> getUsernameClaims() {
            return usernameClaims;
        }

        public void setUsernameClaims(List<String> usernameClaims) {
            this.usernameClaims = usernameClaims;
        }

        public List<String> getGroupsClaims() {
            return groupsClaims;
        }

        public void setGroupsClaims(List<String> groupsClaims) {
            this.groupsClaims = groupsClaims;
        }

        public List<String> getApproverGroups() {
            return approverGroups;
        }

        public void setApproverGroups(List<String> approverGroups) {
            this.approverGroups = approverGroups;
        }

        public List<String> getOperatorGroups() {
            return operatorGroups;
        }

        public void setOperatorGroups(List<String> operatorGroups) {
            this.operatorGroups = operatorGroups;
        }

        public List<String> getViewerGroups() {
            return viewerGroups;
        }

        public void setViewerGroups(List<String> viewerGroups) {
            this.viewerGroups = viewerGroups;
        }
    }

    public static class TopicRbac {
        private boolean enabled = false;
        private List<String> bypassGroups = new ArrayList<>(List.of("platform-admins", "ROLE_ADMIN"));
        private List<TopicRule> rules = new ArrayList<>();

        public boolean isEnabled() {
            return enabled;
        }

        public void setEnabled(boolean enabled) {
            this.enabled = enabled;
        }

        public List<String> getBypassGroups() {
            return bypassGroups;
        }

        public void setBypassGroups(List<String> bypassGroups) {
            this.bypassGroups = bypassGroups;
        }

        public List<TopicRule> getRules() {
            return rules;
        }

        public void setRules(List<TopicRule> rules) {
            this.rules = rules;
        }
    }

    public static class TopicRule {
        private String name = "rule";
        private String topicPattern = "";
        private @Nullable String targetTopicPattern;
        private List<String> allowedGroups = new ArrayList<>();
        private List<String> permissions = new ArrayList<>(List.of("READ"));

        public String getName() {
            return name;
        }

        public void setName(String name) {
            this.name = name;
        }

        public String getTopicPattern() {
            return topicPattern;
        }

        public void setTopicPattern(String topicPattern) {
            this.topicPattern = topicPattern;
        }

        public @Nullable String getTargetTopicPattern() {
            return targetTopicPattern;
        }

        public void setTargetTopicPattern(@Nullable String targetTopicPattern) {
            this.targetTopicPattern = targetTopicPattern;
        }

        public List<String> getAllowedGroups() {
            return allowedGroups;
        }

        public void setAllowedGroups(List<String> allowedGroups) {
            this.allowedGroups = allowedGroups;
        }

        public List<String> getPermissions() {
            return permissions;
        }

        public void setPermissions(List<String> permissions) {
            this.permissions = permissions;
        }
    }

    public static class Alerts {
        private boolean enabled = false;
        private Duration dedupCooldown = Duration.ofMinutes(5);
        private int clusterSpikeThreshold = 50;
        private int maxQueueSize = 256;
        private @Nullable String externalBaseUrl;
        private List<AlertChannel> channels = new ArrayList<>();

        public boolean isEnabled() {
            return enabled;
        }

        public void setEnabled(boolean enabled) {
            this.enabled = enabled;
        }

        public Duration getDedupCooldown() {
            return dedupCooldown;
        }

        public void setDedupCooldown(Duration dedupCooldown) {
            this.dedupCooldown = dedupCooldown;
        }

        public int getClusterSpikeThreshold() {
            return clusterSpikeThreshold;
        }

        public void setClusterSpikeThreshold(int clusterSpikeThreshold) {
            this.clusterSpikeThreshold = clusterSpikeThreshold;
        }

        public int getMaxQueueSize() {
            return maxQueueSize;
        }

        public void setMaxQueueSize(int maxQueueSize) {
            this.maxQueueSize = maxQueueSize;
        }

        public @Nullable String getExternalBaseUrl() {
            return externalBaseUrl;
        }

        public void setExternalBaseUrl(@Nullable String externalBaseUrl) {
            this.externalBaseUrl = externalBaseUrl;
        }

        public List<AlertChannel> getChannels() {
            return channels;
        }

        public void setChannels(List<AlertChannel> channels) {
            this.channels = channels;
        }
    }

    public enum AlertChannelType {
        WEBHOOK,
        SLACK,
        PAGERDUTY,
        TEAMS
    }

    public static class AlertChannel {
        private String name = "default";
        private AlertChannelType type = AlertChannelType.WEBHOOK;
        private String url = "";
        private @Nullable String secret;
        private @Nullable String routingKey;
        private io.github.duhanguler.dltdeck.core.model.DltAlertEvent.AlertSeverity minSeverity =
                io.github.duhanguler.dltdeck.core.model.DltAlertEvent.AlertSeverity.WARN;
        private List<io.github.duhanguler.dltdeck.core.model.DltAlertEvent.AlertType> eventTypes = new ArrayList<>();
        private List<String> topicPatterns = new ArrayList<>();

        public String getName() {
            return name;
        }

        public void setName(String name) {
            this.name = name;
        }

        public AlertChannelType getType() {
            return type;
        }

        public void setType(AlertChannelType type) {
            this.type = type;
        }

        public String getUrl() {
            return url;
        }

        public void setUrl(String url) {
            this.url = url;
        }

        public @Nullable String getSecret() {
            return secret;
        }

        public void setSecret(@Nullable String secret) {
            this.secret = secret;
        }

        public @Nullable String getRoutingKey() {
            return routingKey;
        }

        public void setRoutingKey(@Nullable String routingKey) {
            this.routingKey = routingKey;
        }

        public io.github.duhanguler.dltdeck.core.model.DltAlertEvent.AlertSeverity getMinSeverity() {
            return minSeverity;
        }

        public void setMinSeverity(io.github.duhanguler.dltdeck.core.model.DltAlertEvent.AlertSeverity minSeverity) {
            this.minSeverity = minSeverity;
        }

        public List<io.github.duhanguler.dltdeck.core.model.DltAlertEvent.AlertType> getEventTypes() {
            return eventTypes;
        }

        public void setEventTypes(List<io.github.duhanguler.dltdeck.core.model.DltAlertEvent.AlertType> eventTypes) {
            this.eventTypes = eventTypes;
        }

        public List<String> getTopicPatterns() {
            return topicPatterns;
        }

        public void setTopicPatterns(List<String> topicPatterns) {
            this.topicPatterns = topicPatterns;
        }
    }

    public static class Ui {
        private boolean enabled = true;
        private String title = "spring-dlt-deck";
        private Duration metricsCacheTtl = Duration.ofSeconds(2);
        private Duration sseHeartbeatInterval = Duration.ofSeconds(5);
        private int maxSseClients = 64;

        public boolean isEnabled() {
            return enabled;
        }

        public void setEnabled(boolean enabled) {
            this.enabled = enabled;
        }

        public String getTitle() {
            return title;
        }

        public void setTitle(String title) {
            this.title = title;
        }

        public Duration getMetricsCacheTtl() {
            return metricsCacheTtl;
        }

        public void setMetricsCacheTtl(Duration metricsCacheTtl) {
            this.metricsCacheTtl = metricsCacheTtl;
        }

        public Duration getSseHeartbeatInterval() {
            return sseHeartbeatInterval;
        }

        public void setSseHeartbeatInterval(Duration sseHeartbeatInterval) {
            this.sseHeartbeatInterval = sseHeartbeatInterval;
        }

        public int getMaxSseClients() {
            return maxSseClients;
        }

        public void setMaxSseClients(int maxSseClients) {
            this.maxSseClients = maxSseClients;
        }
    }
}
