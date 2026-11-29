package io.github.duhanguler.dltdeck.mcp;

import static org.assertj.core.api.Assertions.assertThat;
import static org.springframework.security.test.web.servlet.request.SecurityMockMvcRequestPostProcessors.httpBasic;
import static org.springframework.security.test.web.servlet.setup.SecurityMockMvcConfigurers.springSecurity;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.header;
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
import org.springframework.http.HttpHeaders;
import org.springframework.http.MediaType;
import org.springframework.security.core.userdetails.User;
import org.springframework.security.core.userdetails.UserDetailsService;
import org.springframework.security.provisioning.InMemoryUserDetailsManager;
import org.springframework.test.context.TestPropertySource;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.setup.MockMvcBuilders;
import org.springframework.web.context.WebApplicationContext;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;

@SpringBootTest(classes = McpStreamableHttpTransportTest.McpTestApp.class)
@TestPropertySource(properties = {
    "spring.datasource.url=jdbc:h2:mem:mcp_http_test;DB_CLOSE_DELAY=-1",
    "spring.datasource.username=sa",
    "spring.datasource.password=",
    "spring.kafka.bootstrap-servers=localhost:19092",
    "dlt.deck.ingestion.enabled=false",
    "dlt.deck.replay.validate-target-topic-exists=false",
    "dlt.deck.replay.require-four-eyes-approval=false",
    "dlt.deck.mcp.enabled=true",
    "dlt.deck.mcp.api-token=super-secret-mcp-token-2026"
})
class McpStreamableHttpTransportTest {

    @Autowired
    private WebApplicationContext wac;

    @Autowired
    private DltMessageRepository messageRepository;

    @Test
    void enforcesAuthOriginGuardAndFullFailClosedStreamableHttpProtocol() throws Exception {
        UUID msgId = UUID.randomUUID();
        byte[] payload = "{\"tckn\":\"10000000146\",\"currency\":\"TRL\"}".getBytes(StandardCharsets.UTF_8);
        messageRepository.ingestBatch(List.of(new IngestedDltMessage(
                msgId, "mcp-orders.dlt", 0, 1L, "mcp-orders", 0, 1L, "cg-mcp",
                "k-mcp".getBytes(StandardCharsets.UTF_8), 0, "kfp-mcp", payload, PayloadFormat.JSON, null, payload.length,
                "fp-mcp-http", "ValidationException", "ValidationException", "invalid currency", "stack",
                FailureCategory.VALIDATION, "patch currency", 0, MessageStatus.NEW, null, Map.of(), Instant.now())));

        MockMvc mvc = MockMvcBuilders.webAppContextSetup(wac).apply(springSecurity()).build();
        JsonMapper mapper = JsonMapper.builder().build();

        // 1. Unauthenticated -> 401
        mvc.perform(post("/dlt-deck/mcp")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("{\"jsonrpc\":\"2.0\",\"id\":1,\"method\":\"ping\"}"))
                .andExpect(status().isUnauthorized());

        // 2. Wrong Bearer token -> 401
        mvc.perform(post("/dlt-deck/mcp")
                        .header(HttpHeaders.AUTHORIZATION, "Bearer wrong-token")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("{\"jsonrpc\":\"2.0\",\"id\":1,\"method\":\"ping\"}"))
                .andExpect(status().isUnauthorized());

        // 3. Disallowed external Origin -> 403 DNS-rebinding protection
        mvc.perform(post("/dlt-deck/mcp")
                        .header(HttpHeaders.AUTHORIZATION, "Bearer super-secret-mcp-token-2026")
                        .header(HttpHeaders.ORIGIN, "https://evil.attacker.example")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("{\"jsonrpc\":\"2.0\",\"id\":1,\"method\":\"initialize\"}"))
                .andExpect(status().isForbidden())
                .andExpect(jsonPath("$.error.code").value(-32003));

        // 4. GET -> 405 Method Not Allowed (stateless Streamable HTTP server)
        mvc.perform(get("/dlt-deck/mcp")
                        .header(HttpHeaders.AUTHORIZATION, "Bearer super-secret-mcp-token-2026"))
                .andExpect(status().isMethodNotAllowed())
                .andExpect(header().string(HttpHeaders.ALLOW, "POST"));

        // 5. initialize + loopback Origin -> 200 OK
        mvc.perform(post("/dlt-deck/mcp")
                        .header(HttpHeaders.AUTHORIZATION, "Bearer super-secret-mcp-token-2026")
                        .header(HttpHeaders.ORIGIN, "http://localhost:5173")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("{\"jsonrpc\":\"2.0\",\"id\":1,\"method\":\"initialize\",\"params\":{}}"))
                .andExpect(status().isOk())
                .andExpect(header().string("MCP-Protocol-Version", DltDeckMcpToolRegistry.PROTOCOL_VERSION))
                .andExpect(header().string(HttpHeaders.CACHE_CONTROL, "no-store"))
                .andExpect(jsonPath("$.result.protocolVersion").value(DltDeckMcpToolRegistry.PROTOCOL_VERSION))
                .andExpect(jsonPath("$.result.serverInfo.name").value(DltDeckMcpToolRegistry.SERVER_NAME));

        // 6. notifications/initialized -> 202 Accepted
        mvc.perform(post("/dlt-deck/mcp")
                        .header(HttpHeaders.AUTHORIZATION, "Bearer super-secret-mcp-token-2026")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("{\"jsonrpc\":\"2.0\",\"method\":\"notifications/initialized\"}"))
                .andExpect(status().isAccepted());

        // 7. tools/list -> strictly 4 annotated tools
        mvc.perform(post("/dlt-deck/mcp")
                        .header(HttpHeaders.AUTHORIZATION, "Bearer super-secret-mcp-token-2026")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("{\"jsonrpc\":\"2.0\",\"id\":2,\"method\":\"tools/list\"}"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.result.tools.length()").value(4))
                .andExpect(jsonPath("$.result.tools[0].annotations.readOnlyHint").value(true));

        // 8. tools/call inspect_dlt_message -> ALWAYS PII-redacted even with ADMIN credentials
        String inspectResp = mvc.perform(post("/dlt-deck/mcp")
                        .with(httpBasic("admin", "adminpass"))
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(mapper.writeValueAsString(Map.of(
                                "jsonrpc", "2.0",
                                "id", 3,
                                "method", "tools/call",
                                "params", Map.of(
                                        "name", "inspect_dlt_message",
                                        "arguments", Map.of("messageId", msgId.toString()))))))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.result.isError").value(false))
                .andReturn()
                .getResponse()
                .getContentAsString();
        assertThat(inspectResp).doesNotContain("10000000146").contains("[REDACTED_SECRET]");

        // 9. tools/call draft_replay_plan -> forced PENDING_APPROVAL even with requireFourEyesApproval=false + ADMIN auth
        String draftResp = mvc.perform(post("/dlt-deck/mcp")
                        .with(httpBasic("admin", "adminpass"))
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(mapper.writeValueAsString(Map.of(
                                "jsonrpc", "2.0",
                                "id", 4,
                                "method", "tools/call",
                                "params", Map.of(
                                        "name", "draft_replay_plan",
                                        "arguments", Map.of(
                                                "name", "MCP Draft",
                                                "dltTopicFilter", "mcp-orders.dlt",
                                                "targetTopic", "mcp-orders"))))))
                .andExpect(status().isOk())
                .andReturn()
                .getResponse()
                .getContentAsString();
        JsonNode draftNode = mapper.readTree(draftResp);
        String planText = draftNode.at("/result/content/0/text").asText();
        assertThat(planText).contains("\"status\":\"PENDING_APPROVAL\"").contains("\"createdBy\":\"mcp-agent\"");

        // 10. Even ADMIN cannot invoke approve/pause/resume/cancel over MCP (fail-closed -32602)
        for (String forbidden : List.of("approve_replay_plan", "pause_replay_plan", "resume_replay_plan", "cancel_replay_plan")) {
            mvc.perform(post("/dlt-deck/mcp")
                            .with(httpBasic("admin", "adminpass"))
                            .contentType(MediaType.APPLICATION_JSON)
                            .content(mapper.writeValueAsString(Map.of(
                                    "jsonrpc", "2.0",
                                    "id", 99,
                                    "method", "tools/call",
                                    "params", Map.of("name", forbidden, "arguments", Map.of())))))
                    .andExpect(status().isOk())
                    .andExpect(jsonPath("$.error.code").value(-32602));
        }
    }

    @org.springframework.boot.SpringBootConfiguration
    @org.springframework.boot.autoconfigure.EnableAutoConfiguration
    static class McpTestApp {
        @Bean
        UserDetailsService testUsers() {
            return new InMemoryUserDetailsManager(
                    User.withUsername("admin").password("{noop}adminpass").roles("ADMIN").build(),
                    User.withUsername("mcpuser").password("{noop}mcppass").roles("DLT_MCP").build());
        }
    }
}
