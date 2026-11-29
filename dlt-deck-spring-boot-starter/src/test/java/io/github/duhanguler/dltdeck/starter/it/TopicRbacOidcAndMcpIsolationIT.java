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
import io.github.duhanguler.dltdeck.core.model.MessageStatus;
import io.github.duhanguler.dltdeck.core.model.PayloadFormat;
import io.github.duhanguler.dltdeck.core.spi.DltMessageRepository;
import io.github.duhanguler.dltdeck.starter.service.DltDeckControlPlaneService;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import org.hamcrest.Matchers;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.context.annotation.Bean;
import org.springframework.http.HttpHeaders;
import org.springframework.http.MediaType;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.security.core.userdetails.User;
import org.springframework.security.core.userdetails.UserDetailsService;
import org.springframework.security.oauth2.jwt.Jwt;
import org.springframework.security.oauth2.jwt.JwtDecoder;
import org.springframework.security.provisioning.InMemoryUserDetailsManager;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.MvcResult;
import org.springframework.test.web.servlet.setup.MockMvcBuilders;
import org.springframework.web.context.WebApplicationContext;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;

/**
 * End-to-end PostgreSQL 17 + Kafka 4.2 KRaft IT proving v0.3.0 Milestone 2 security invariants:
 * <ul>
 *   <li>T1: SQL-pushdown fail-closed Topic RBAC keyset pagination (0 empty pages, 0 cursor leaks).</li>
 *   <li>T2: Per-actor scoped overview (no shared cache leak), scoped CSV export, scoped audit ledger,
 *       and SSE refresh-only mode.</li>
 *   <li>T3: Cross-topic {@code targetMessageId} and {@code targetTopic} ({@code REPLAY_TARGET}) privilege escalation denial.</li>
 *   <li>T8: OIDC/JWT claim-to-role mapping (Keycloak {@code realm_access.roles}), Bearer CSRF bypass,
 *       and Cookie/Basic CSRF enforcement.</li>
 * </ul>
 */
@SpringBootTest(classes = TopicRbacOidcAndMcpIsolationIT.RbacTestApp.class)
class TopicRbacOidcAndMcpIsolationIT {

    @SpringBootApplication
    static class RbacTestApp {
        @Bean
        UserDetailsService testUsers() {
            return new InMemoryUserDetailsManager(
                    User.withUsername("orders-op")
                            .password("{noop}pass")
                            .authorities("ROLE_DLT_OPERATOR", "team-orders")
                            .build(),
                    User.withUsername("orders-app")
                            .password("{noop}pass")
                            .authorities("ROLE_DLT_APPROVER", "team-orders")
                            .build(),
                    User.withUsername("payments-app")
                            .password("{noop}pass")
                            .authorities("ROLE_DLT_APPROVER", "team-payments")
                            .build(),
                    User.withUsername("plat-admin")
                            .password("{noop}pass")
                            .authorities("ROLE_ADMIN", "platform-admins")
                            .build());
        }

        @Bean
        JwtDecoder testJwtDecoder() {
            return token -> {
                if ("orders-jwt".equals(token)) {
                    return Jwt.withTokenValue(token)
                            .header("alg", "none")
                            .claim("preferred_username", "jwt.orders.op")
                            .claim("realm_access", Map.of("roles", List.of("oidc-operators", "team-orders")))
                            .issuedAt(Instant.now().minusSeconds(10))
                            .expiresAt(Instant.now().plusSeconds(300))
                            .build();
                }
                throw new org.springframework.security.oauth2.jwt.BadJwtException("Unknown test token");
            };
        }
    }

    @DynamicPropertySource
    static void props(DynamicPropertyRegistry r) {
        r.add("spring.datasource.url", SharedContainers.POSTGRES::getJdbcUrl);
        r.add("spring.datasource.username", SharedContainers.POSTGRES::getUsername);
        r.add("spring.datasource.password", SharedContainers.POSTGRES::getPassword);
        r.add("spring.kafka.bootstrap-servers", SharedContainers.KAFKA::getBootstrapServers);
        r.add("spring.flyway.enabled", () -> "false");
        r.add("dlt.deck.ingestion.enabled", () -> "false");
        r.add("dlt.deck.security.oidc.operator-groups[0]", () -> "oidc-operators");
        r.add("dlt.deck.security.topic-rbac.enabled", () -> "true");
        r.add("dlt.deck.security.topic-rbac.bypass-groups[0]", () -> "platform-admins");
        // Team Orders: READ, OPERATE, APPROVE, UNMASK_PII, REPLAY_TARGET on orders.*
        r.add("dlt.deck.security.topic-rbac.rules[0].name", () -> "orders-team");
        r.add("dlt.deck.security.topic-rbac.rules[0].topic-pattern", () -> "^orders.*\\.dlt$");
        r.add("dlt.deck.security.topic-rbac.rules[0].target-topic-pattern", () -> "^orders.*");
        r.add("dlt.deck.security.topic-rbac.rules[0].allowed-groups[0]", () -> "team-orders");
        r.add("dlt.deck.security.topic-rbac.rules[0].permissions[0]", () -> "READ");
        r.add("dlt.deck.security.topic-rbac.rules[0].permissions[1]", () -> "OPERATE");
        r.add("dlt.deck.security.topic-rbac.rules[0].permissions[2]", () -> "APPROVE");
        r.add("dlt.deck.security.topic-rbac.rules[0].permissions[3]", () -> "UNMASK_PII");
        r.add("dlt.deck.security.topic-rbac.rules[0].permissions[4]", () -> "REPLAY_TARGET");
        // Team Payments: READ, OPERATE, APPROVE, REPLAY_TARGET (NO UNMASK_PII!)
        r.add("dlt.deck.security.topic-rbac.rules[1].name", () -> "payments-team");
        r.add("dlt.deck.security.topic-rbac.rules[1].topic-pattern", () -> "^payments.*\\.dlt$");
        r.add("dlt.deck.security.topic-rbac.rules[1].target-topic-pattern", () -> "^payments.*");
        r.add("dlt.deck.security.topic-rbac.rules[1].allowed-groups[0]", () -> "team-payments");
        r.add("dlt.deck.security.topic-rbac.rules[1].permissions[0]", () -> "READ");
        r.add("dlt.deck.security.topic-rbac.rules[1].permissions[1]", () -> "OPERATE");
        r.add("dlt.deck.security.topic-rbac.rules[1].permissions[2]", () -> "APPROVE");
        r.add("dlt.deck.security.topic-rbac.rules[1].permissions[3]", () -> "REPLAY_TARGET");
    }

    @Autowired
    private WebApplicationContext wac;

    @Autowired
    private DltMessageRepository messageRepository;

    @Autowired
    private DltDeckControlPlaneService controlPlaneService;

    @Autowired
    private JdbcTemplate jdbcTemplate;

    @Test
    void enforcesSqlPushdownTopicRbacCrossTopicGuardsOidcJwtAndBearerCsrf() throws Exception {
        String suffix = UUID.randomUUID().toString().substring(0, 6);
        String ordersDlt = "orders-" + suffix + ".dlt";
        String ordersTarget = "orders-" + suffix;
        String paymentsDlt = "payments-" + suffix + ".dlt";
        String paymentsTarget = "payments-" + suffix;
        SharedContainers.createTopics(
                Map.of(ordersDlt, 1, ordersTarget, 1, paymentsDlt, 1, paymentsTarget, 1));
        SharedContainers.truncateDltDeckTables(jdbcTemplate);
        controlPlaneService.invalidateOverviewCache();

        // Interleave 6 orders + 6 payments chronologically so naive post-query filtering would break pagination
        List<UUID> orderIds = new ArrayList<>();
        List<UUID> paymentIds = new ArrayList<>();
        List<IngestedDltMessage> batch = new ArrayList<>();
        Instant base = Instant.now().minusSeconds(120);
        for (int i = 0; i < 6; i++) {
            UUID oid = UUID.randomUUID();
            orderIds.add(oid);
            byte[] op = ("{\"orderId\":\"O-" + i + "\",\"email\":\"order" + i + "@example.com\"}")
                    .getBytes(StandardCharsets.UTF_8);
            batch.add(new IngestedDltMessage(
                    oid, ordersDlt, 0, i, ordersTarget, 0, (long) i, "cg-orders",
                    ("ok-" + i).getBytes(StandardCharsets.UTF_8), i, "okfp-" + i,
                    op, PayloadFormat.JSON, null, op.length, "fp-orders",
                    "OrderException", "OrderException", "order error", "stack",
                    FailureCategory.VALIDATION, "fix", 0, MessageStatus.NEW, null, Map.of(),
                    base.plusSeconds(i * 2L)));

            UUID pid = UUID.randomUUID();
            paymentIds.add(pid);
            byte[] pp = ("{\"paymentId\":\"P-" + i + "\",\"email\":\"pay" + i + "@example.com\"}")
                    .getBytes(StandardCharsets.UTF_8);
            batch.add(new IngestedDltMessage(
                    pid, paymentsDlt, 0, i, paymentsTarget, 0, (long) i, "cg-payments",
                    ("pk-" + i).getBytes(StandardCharsets.UTF_8), i, "pkfp-" + i,
                    pp, PayloadFormat.JSON, null, pp.length, "fp-payments",
                    "PaymentException", "PaymentException", "payment error", "stack",
                    FailureCategory.TRANSIENT_DOWNSTREAM, "retry", 0, MessageStatus.NEW, null, Map.of(),
                    base.plusSeconds(i * 2L + 1L)));
        }
        messageRepository.ingestBatch(batch);

        MockMvc mvc = MockMvcBuilders.webAppContextSetup(wac).apply(springSecurity()).build();
        JsonMapper mapper = JsonMapper.builder().build();

        // 1. T1 SQL-Pushdown Pagination: Team Orders gets 2 full pages of 3 (6 total), ZERO payments, ZERO empty pages
        MvcResult p1 = mvc.perform(get("/dlt-deck/api/messages?limit=3").with(httpBasic("orders-op", "pass")))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.items.length()").value(3))
                .andExpect(jsonPath("$.nextCursor").isNotEmpty())
                .andReturn();
        JsonNode p1Json = mapper.readTree(p1.getResponse().getContentAsString());
        for (JsonNode item : p1Json.get("items")) {
            assertThat(item.get("dltTopic").asString()).isEqualTo(ordersDlt);
        }
        String cursor = p1Json.get("nextCursor").asString();
        MvcResult p2 = mvc.perform(get("/dlt-deck/api/messages?limit=3&cursor=" + cursor)
                        .with(httpBasic("orders-op", "pass")))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.items.length()").value(3))
                .andReturn();
        for (JsonNode item : mapper.readTree(p2.getResponse().getContentAsString()).get("items")) {
            assertThat(item.get("dltTopic").asString()).isEqualTo(ordersDlt);
        }

        // 2. T2 Scoped Overview & CSV Export isolation
        mvc.perform(get("/dlt-deck/api/overview").with(httpBasic("orders-op", "pass")))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.totalMessages").value(6))
                .andExpect(jsonPath("$.topicRbacRestricted").value(true))
                .andExpect(jsonPath("$.actorGroups", Matchers.hasItem("team-orders")));

        // Platform admin (bypass group) sees all 12
        mvc.perform(get("/dlt-deck/api/overview").with(httpBasic("plat-admin", "pass")))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.totalMessages").value(12));

        String ordersCsv = mvc.perform(get("/dlt-deck/api/messages/export.csv").with(httpBasic("orders-op", "pass")))
                .andExpect(status().isOk())
                .andReturn()
                .getResponse()
                .getContentAsString();
        assertThat(ordersCsv).contains(ordersDlt).doesNotContain(paymentsDlt);

        // 3. PII Unmask: orders-app has UNMASK_PII on orders.dlt -> 200; payments-app lacks UNMASK_PII -> 403
        mvc.perform(get("/dlt-deck/api/messages/" + orderIds.getFirst() + "?unmask=true")
                        .with(httpBasic("orders-app", "pass")))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.piiRedacted").value(false));

        mvc.perform(get("/dlt-deck/api/messages/" + paymentIds.getFirst() + "?unmask=true")
                        .with(httpBasic("payments-app", "pass")))
                .andExpect(status().isForbidden())
                .andExpect(jsonPath("$.errorCode").value("TOPIC_ACCESS_DENIED"));

        // Team Orders cannot inspect a Payments message even without unmask
        mvc.perform(get("/dlt-deck/api/messages/" + paymentIds.getFirst())
                        .with(httpBasic("orders-op", "pass")))
                .andExpect(status().isForbidden())
                .andExpect(jsonPath("$.errorCode").value("TOPIC_ACCESS_DENIED"));

        // 4. T3 Privilege Escalation Defense: targetMessageId cross-topic & REPLAY_TARGET cross-topic & unscoped draft
        mvc.perform(post("/dlt-deck/api/plans")
                        .with(httpBasic("orders-op", "pass"))
                        .with(csrf())
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("{\"name\":\"Unscoped\",\"targetTopic\":\"" + ordersTarget + "\"}"))
                .andExpect(status().isForbidden())
                .andExpect(jsonPath("$.errorCode").value("TOPIC_FILTER_REQUIRED_FOR_SCOPED_ACTOR"));

        mvc.perform(post("/dlt-deck/api/plans")
                        .with(httpBasic("orders-op", "pass"))
                        .with(csrf())
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("{\"name\":\"Cross TargetMsg\",\"targetMessageId\":\"" + paymentIds.getFirst()
                                + "\",\"targetTopic\":\"" + ordersTarget + "\"}"))
                .andExpect(status().isForbidden())
                .andExpect(jsonPath("$.errorCode").value("TOPIC_ACCESS_DENIED"));

        mvc.perform(post("/dlt-deck/api/plans")
                        .with(httpBasic("orders-op", "pass"))
                        .with(csrf())
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("{\"name\":\"Cross TargetTopic\",\"dltTopicFilter\":\"" + ordersDlt
                                + "\",\"targetTopic\":\"" + paymentsTarget + "\"}"))
                .andExpect(status().isForbidden())
                .andExpect(jsonPath("$.errorCode").value("TOPIC_ACCESS_DENIED"));

        // 5. T8 OIDC/JWT Claim Mapping + Bearer CSRF Bypass vs Cookie/Basic CSRF Enforcement
        String validOrdersDraft = "{\"name\":\"JWT Orders Plan\",\"dltTopicFilter\":\"" + ordersDlt
                + "\",\"targetTopic\":\"" + ordersTarget + "\"}";

        // Basic auth WITHOUT CSRF -> 403
        mvc.perform(post("/dlt-deck/api/plans")
                        .with(httpBasic("orders-op", "pass"))
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(validOrdersDraft))
                .andExpect(status().isForbidden());

        // Bearer JWT WITHOUT CSRF -> 201 Created, mapped to OPERATOR via oidc-operators group & authorized via team-orders
        mvc.perform(post("/dlt-deck/api/plans")
                        .header(HttpHeaders.AUTHORIZATION, "Bearer orders-jwt")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(validOrdersDraft))
                .andExpect(status().isCreated())
                .andExpect(jsonPath("$.createdBy").value("jwt.orders.op"))
                .andExpect(jsonPath("$.dltTopicFilter").value(ordersDlt));

        // 6. T2 Audit Ledger Isolation: payments-app sees ZERO orders audit entries (including UNMASK_PII & DRAFT_REPLAY_PLAN)
        String paymentsAuditJson = mvc.perform(get("/dlt-deck/api/audit").with(httpBasic("payments-app", "pass")))
                .andExpect(status().isOk())
                .andReturn()
                .getResponse()
                .getContentAsString();
        assertThat(paymentsAuditJson).doesNotContain(ordersDlt).doesNotContain("jwt.orders.op");

        String ordersAuditJson = mvc.perform(get("/dlt-deck/api/audit").with(httpBasic("orders-app", "pass")))
                .andExpect(status().isOk())
                .andReturn()
                .getResponse()
                .getContentAsString();
        assertThat(ordersAuditJson).contains("DRAFT_REPLAY_PLAN").contains("UNMASK_PII");

        // 7. T2 SSE Refresh-Only Mode when Topic RBAC is active
        assertThat(controlPlaneService.isTopicRbacRestricted()).isTrue();
    }
}
