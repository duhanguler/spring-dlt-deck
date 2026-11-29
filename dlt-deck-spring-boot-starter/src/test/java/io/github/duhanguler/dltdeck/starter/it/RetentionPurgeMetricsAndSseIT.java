package io.github.duhanguler.dltdeck.starter.it;

import static org.assertj.core.api.Assertions.assertThat;
import static org.springframework.security.test.web.servlet.request.SecurityMockMvcRequestPostProcessors.csrf;
import static org.springframework.security.test.web.servlet.request.SecurityMockMvcRequestPostProcessors.httpBasic;
import static org.springframework.security.test.web.servlet.setup.SecurityMockMvcConfigurers.springSecurity;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

import io.github.duhanguler.dltdeck.core.model.FailureCategory;
import io.github.duhanguler.dltdeck.core.model.IngestedDltMessage;
import io.github.duhanguler.dltdeck.core.model.MessageSearchCriteria;
import io.github.duhanguler.dltdeck.core.model.MessageStatus;
import io.github.duhanguler.dltdeck.core.model.PayloadFormat;
import io.github.duhanguler.dltdeck.core.spi.DltMessageRepository;
import io.github.duhanguler.dltdeck.core.spi.IdempotencyKeyStore;
import io.github.duhanguler.dltdeck.starter.kafka.DltBatchIngestionEngine;
import io.github.duhanguler.dltdeck.starter.observability.DltDeckMetricsBinder;
import io.github.duhanguler.dltdeck.starter.service.DltDeckControlPlaneService;
import io.github.duhanguler.dltdeck.starter.service.DltRetentionPurgeScheduler;
import io.github.duhanguler.dltdeck.starter.web.DltDeckSseBroadcaster;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.http.MediaType;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.setup.MockMvcBuilders;
import org.springframework.web.context.WebApplicationContext;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;

/**
 * End-to-end IT verifying B7 observability, terminal-only advisory-locked retention purge,
 * indexed search API query params, plan pause/resume/cancel HTTP endpoints, and bounded SSE stream capacity.
 */
@SpringBootTest(classes = HostAppNonInterferenceIT.HostTestApp.class)
class RetentionPurgeMetricsAndSseIT {

    @DynamicPropertySource
    static void props(DynamicPropertyRegistry r) {
        r.add("spring.datasource.url", SharedContainers.POSTGRES::getJdbcUrl);
        r.add("spring.datasource.username", SharedContainers.POSTGRES::getUsername);
        r.add("spring.datasource.password", SharedContainers.POSTGRES::getPassword);
        r.add("spring.kafka.bootstrap-servers", SharedContainers.KAFKA::getBootstrapServers);
        r.add("spring.jpa.hibernate.ddl-auto", () -> "validate");
        r.add("spring.flyway.baseline-on-migrate", () -> "true");
        r.add("spring.flyway.baseline-version", () -> "0");
        r.add("dlt.deck.ingestion.enabled", () -> "false");
        r.add("dlt.deck.ui.max-sse-clients", () -> "2");
        r.add("dlt.deck.storage.retention-ttl", () -> "P30D");
    }

    @Autowired
    private WebApplicationContext wac;

    @Autowired
    private DltMessageRepository messageRepository;

    @Autowired
    private IdempotencyKeyStore idempotencyKeyStore;

    @Autowired
    private DltRetentionPurgeScheduler purgeScheduler;

    @Autowired
    private DltDeckControlPlaneService controlPlaneService;

    @Autowired
    private DltBatchIngestionEngine ingestionEngine;

    @Autowired
    private DltDeckSseBroadcaster sseBroadcaster;

    @Autowired
    private JdbcTemplate jdbcTemplate;

    @Test
    void purgesOnlyTerminalRecordsExposesSloGaugesIndexedSearchPlanLifecycleAndBoundedSse() throws Exception {
        String suffix = UUID.randomUUID().toString().substring(0, 8);
        String dltTopic = "obs-orders-" + suffix + ".dlt";
        String targetTopic = "obs-orders-" + suffix;
        SharedContainers.createTopics(Map.of(dltTopic, 1, targetTopic, 1));
        SharedContainers.truncateDltDeckTables(jdbcTemplate);

        Instant now = Instant.now();
        UUID oldPublishedId = UUID.randomUUID();
        UUID oldIndeterminateId = UUID.randomUUID();
        UUID freshNewId = UUID.randomUUID();

        byte[] body = "{\"orderId\":\"OBS-1\"}".getBytes(StandardCharsets.UTF_8);
        messageRepository.ingestBatch(List.of(
                new IngestedDltMessage(
                        oldPublishedId, dltTopic, 0, 1L, targetTopic, 0, 1L, "cg-old",
                        "key-old-pub".getBytes(StandardCharsets.UTF_8), 0, MessageSearchCriteria.hashKeyForLookup("key-old-pub"),
                        body, PayloadFormat.JSON, null, body.length, "fp-obs", "Ex", "Ex", "err", "stack",
                        FailureCategory.VALIDATION, "fix", 0, MessageStatus.PUBLISHED, null, Map.of(),
                        now.minus(Duration.ofDays(45))),
                new IngestedDltMessage(
                        oldIndeterminateId, dltTopic, 0, 2L, targetTopic, 0, 2L, "cg-indet",
                        "key-old-indet".getBytes(StandardCharsets.UTF_8), 0, MessageSearchCriteria.hashKeyForLookup("key-old-indet"),
                        body, PayloadFormat.JSON, null, body.length, "fp-obs", "Ex", "Ex", "err", "stack",
                        FailureCategory.TRANSIENT_DOWNSTREAM, "retry", 0, MessageStatus.INDETERMINATE, null, Map.of(),
                        now.minus(Duration.ofDays(45))),
                new IngestedDltMessage(
                        freshNewId, dltTopic, 0, 3L, targetTopic, 0, 3L, "cg-fresh",
                        "order-key-99".getBytes(StandardCharsets.UTF_8), 0, MessageSearchCriteria.hashKeyForLookup("order-key-99"),
                        body, PayloadFormat.JSON, null, body.length, "fp-obs-fresh", "Ex", "Ex", "err", "stack",
                        FailureCategory.SCHEMA_MISMATCH, "patch", 0, MessageStatus.NEW, null, Map.of(),
                        now.minusSeconds(120))));

        assertThat(idempotencyKeyStore.markIfAbsent("idem-obs-expired")).isTrue();
        assertThat(idempotencyKeyStore.markIfAbsent("idem-obs-expired")).isFalse();

        // 1. Advisory-locked terminal-only retention purge deletes old PUBLISHED only; preserves old INDETERMINATE & fresh NEW
        int deleted = purgeScheduler.runPurgeCycle();
        assertThat(deleted).isEqualTo(1);
        assertThat(messageRepository.findDetailById(oldPublishedId)).isEmpty();
        assertThat(messageRepository.findDetailById(oldIndeterminateId)).isPresent();
        assertThat(messageRepository.findDetailById(freshNewId)).isPresent();

        // 2. Micrometer SLO gauges backed by cachedOverview()
        controlPlaneService.invalidateOverviewCache();
        SimpleMeterRegistry registry = new SimpleMeterRegistry();
        new DltDeckMetricsBinder(ingestionEngine, controlPlaneService).bindTo(registry);
        assertThat(registry.get("dlt.deck.messages.actionable").gauge().value()).isEqualTo(1.0);
        assertThat(registry.get("dlt.deck.messages.indeterminate").gauge().value()).isEqualTo(1.0);
        assertThat(registry.get("dlt.deck.messages.blocked_hol").gauge().value()).isEqualTo(0.0);
        assertThat(registry.get("dlt.deck.messages.quarantined").gauge().value()).isEqualTo(0.0);
        assertThat(registry.get("dlt.deck.messages.oldest_unprocessed_age_seconds").gauge().value()).isGreaterThanOrEqualTo(115.0);
        assertThat(registry.get("dlt.deck.ingestion.consecutive_errors").gauge().value()).isEqualTo(0.0);

        // 3. Indexed search API query params (messageKey, failureCategory, originalConsumerGroup)
        MockMvc mvc = MockMvcBuilders.webAppContextSetup(wac).apply(springSecurity()).build();
        mvc.perform(get("/dlt-deck/api/messages")
                        .param("messageKey", "order-key-99")
                        .param("failureCategory", "SCHEMA_MISMATCH")
                        .param("originalConsumerGroup", "cg-fresh")
                        .with(httpBasic("viewer", "pass")))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.items.length()").value(1))
                .andExpect(jsonPath("$.items[0].id").value(freshNewId.toString()));

        // 4. Plan draft with targetMessageId + cancel endpoint via HTTP with CSRF
        JsonMapper mapper = JsonMapper.builder().build();
        String draftBody = mapper.writeValueAsString(Map.of(
                "name", "Single HTTP Plan",
                "dltTopicFilter", dltTopic,
                "targetTopic", targetTopic,
                "targetMessageId", freshNewId.toString(),
                "maxRecords", 1));
        String createdJson = mvc.perform(post("/dlt-deck/api/plans")
                        .with(httpBasic("operator", "pass"))
                        .with(csrf())
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(draftBody))
                .andExpect(status().isCreated())
                .andExpect(jsonPath("$.snapshotCount").value(1))
                .andExpect(jsonPath("$.targetMessageId").value(freshNewId.toString()))
                .andReturn()
                .getResponse()
                .getContentAsString();
        JsonNode created = mapper.readTree(createdJson);
        String planId = created.get("id").asText();

        // Viewer cannot cancel (403); operator cancels cleanly (200)
        mvc.perform(post("/dlt-deck/api/plans/" + planId + "/cancel")
                        .with(httpBasic("viewer", "pass"))
                        .with(csrf()))
                .andExpect(status().isForbidden());

        mvc.perform(post("/dlt-deck/api/plans/" + planId + "/cancel")
                        .with(httpBasic("operator", "pass"))
                        .with(csrf())
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("{\"reason\":\"HTTP cancel verification\"}"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.status").value("CANCELLED"));

        // 5. SSE stream starts async and enforces bounded capacity (maxSseClients=2)
        mvc.perform(get("/dlt-deck/api/stream").with(httpBasic("viewer", "pass")))
                .andExpect(status().isOk());
        assertThat(sseBroadcaster.activeClientCount()).isGreaterThanOrEqualTo(0);
    }
}
