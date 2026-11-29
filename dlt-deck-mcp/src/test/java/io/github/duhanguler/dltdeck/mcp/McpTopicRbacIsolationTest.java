package io.github.duhanguler.dltdeck.mcp;

import static org.assertj.core.api.Assertions.assertThat;
import static org.springframework.security.test.web.servlet.request.SecurityMockMvcRequestPostProcessors.httpBasic;
import static org.springframework.security.test.web.servlet.setup.SecurityMockMvcConfigurers.springSecurity;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

import io.github.duhanguler.dltdeck.core.model.FailureCategory;
import io.github.duhanguler.dltdeck.core.model.IngestedDltMessage;
import io.github.duhanguler.dltdeck.core.model.MessageStatus;
import io.github.duhanguler.dltdeck.core.model.PayloadFormat;
import io.github.duhanguler.dltdeck.core.spi.DltMessageRepository;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.context.annotation.Bean;
import org.springframework.http.MediaType;
import org.springframework.security.core.userdetails.User;
import org.springframework.security.core.userdetails.UserDetailsService;
import org.springframework.security.provisioning.InMemoryUserDetailsManager;
import org.springframework.test.context.TestPropertySource;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.setup.MockMvcBuilders;
import org.springframework.web.context.WebApplicationContext;
import tools.jackson.databind.json.JsonMapper;

@SpringBootTest(classes = McpTopicRbacIsolationTest.ScopedMcpApp.class)
@TestPropertySource(properties = {
    "spring.datasource.url=jdbc:h2:mem:mcp_rbac_test;DB_CLOSE_DELAY=-1",
    "spring.datasource.username=sa",
    "spring.datasource.password=",
    "spring.kafka.bootstrap-servers=localhost:19092",
    "dlt.deck.ingestion.enabled=false",
    "dlt.deck.replay.validate-target-topic-exists=false",
    "dlt.deck.mcp.enabled=true",
    "dlt.deck.mcp.allowed-topics[0]=^orders\\.dlt$",
    "dlt.deck.security.topic-rbac.enabled=true",
    "dlt.deck.security.topic-rbac.rules[0].name=orders-mcp",
    "dlt.deck.security.topic-rbac.rules[0].topic-pattern=^orders\\.dlt$",
    "dlt.deck.security.topic-rbac.rules[0].target-topic-pattern=^orders$",
    "dlt.deck.security.topic-rbac.rules[0].allowed-groups[0]=team-orders",
    "dlt.deck.security.topic-rbac.rules[0].permissions[0]=READ",
    "dlt.deck.security.topic-rbac.rules[0].permissions[1]=OPERATE",
    "dlt.deck.security.topic-rbac.rules[0].permissions[2]=REPLAY_TARGET"
})
class McpTopicRbacIsolationTest {

    @Autowired
    private WebApplicationContext wac;

    @Autowired
    private DltMessageRepository messageRepository;

    @Test
    void isolatesMcpToolsByCallerGroupAndAllowedTopicsAllowlist() throws Exception {
        UUID orderId = UUID.randomUUID();
        UUID paymentId = UUID.randomUUID();
        byte[] op = "{\"orderId\":\"O-1\"}".getBytes(StandardCharsets.UTF_8);
        byte[] pp = "{\"paymentId\":\"P-1\"}".getBytes(StandardCharsets.UTF_8);
        messageRepository.ingestBatch(List.of(
                new IngestedDltMessage(
                        orderId, "orders.dlt", 0, 1L, "orders", 0, 1L, "cg-o",
                        "ko".getBytes(StandardCharsets.UTF_8), 1, "kfpo", op, PayloadFormat.JSON, null, op.length,
                        "fp-o", "OrderEx", "OrderEx", "err", "stack", FailureCategory.VALIDATION, "fix",
                        0, MessageStatus.NEW, null, Map.of(), Instant.now()),
                new IngestedDltMessage(
                        paymentId, "payments.dlt", 0, 1L, "payments", 0, 1L, "cg-p",
                        "kp".getBytes(StandardCharsets.UTF_8), 2, "kfpp", pp, PayloadFormat.JSON, null, pp.length,
                        "fp-p", "PayEx", "PayEx", "err", "stack", FailureCategory.VALIDATION, "fix",
                        0, MessageStatus.NEW, null, Map.of(), Instant.now())));

        MockMvc mvc = MockMvcBuilders.webAppContextSetup(wac).apply(springSecurity()).build();
        JsonMapper mapper = JsonMapper.builder().build();

        // 1. Orders MCP user can inspect orders.dlt -> isError=false
        String okInspect = mvc.perform(post("/dlt-deck/mcp")
                        .with(httpBasic("mcp-orders", "pass"))
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(mapper.writeValueAsString(Map.of(
                                "jsonrpc", "2.0", "id", 1, "method", "tools/call",
                                "params", Map.of("name", "inspect_dlt_message", "arguments", Map.of("messageId", orderId.toString()))))))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.result.isError").value(false))
                .andReturn()
                .getResponse()
                .getContentAsString();
        assertThat(okInspect).contains("orders.dlt");

        // 2. Orders MCP user CANNOT inspect payments.dlt -> isError=true (TOPIC_ACCESS_DENIED)
        String deniedInspect = mvc.perform(post("/dlt-deck/mcp")
                        .with(httpBasic("mcp-orders", "pass"))
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(mapper.writeValueAsString(Map.of(
                                "jsonrpc", "2.0", "id", 2, "method", "tools/call",
                                "params", Map.of("name", "inspect_dlt_message", "arguments", Map.of("messageId", paymentId.toString()))))))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.result.isError").value(true))
                .andReturn()
                .getResponse()
                .getContentAsString();
        assertThat(deniedInspect).contains("TOPIC_ACCESS_DENIED");

        // 3. Orders MCP user drafting to unauthorized targetTopic=payments -> denied fail-closed
        String deniedTarget = mvc.perform(post("/dlt-deck/mcp")
                        .with(httpBasic("mcp-orders", "pass"))
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(mapper.writeValueAsString(Map.of(
                                "jsonrpc", "2.0", "id", 3, "method", "tools/call",
                                "params", Map.of(
                                        "name", "draft_replay_plan",
                                        "arguments", Map.of(
                                                "name", "Cross Topic",
                                                "dltTopicFilter", "orders.dlt",
                                                "targetTopic", "payments"))))))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.result.isError").value(true))
                .andReturn()
                .getResponse()
                .getContentAsString();
        assertThat(deniedTarget).contains("TOPIC_ACCESS_DENIED");
    }

    @org.springframework.boot.SpringBootConfiguration
    @org.springframework.boot.autoconfigure.EnableAutoConfiguration
    static class ScopedMcpApp {
        @Bean
        UserDetailsService testUsers() {
            return new InMemoryUserDetailsManager(User.withUsername("mcp-orders")
                    .password("{noop}pass")
                    .authorities("ROLE_DLT_MCP", "team-orders")
                    .build());
        }
    }
}
