package io.github.duhanguler.dltdeck.standalone;

import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.springframework.security.test.web.servlet.request.SecurityMockMvcRequestPostProcessors.httpBasic;
import static org.springframework.security.test.web.servlet.setup.SecurityMockMvcConfigurers.springSecurity;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.header;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

import org.hamcrest.Matchers;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.test.context.TestPropertySource;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.setup.MockMvcBuilders;
import org.springframework.web.context.WebApplicationContext;

@SpringBootTest(classes = DltDeckStandaloneApplication.class)
@TestPropertySource(properties = {
    "spring.datasource.url=jdbc:h2:mem:standalone_test;DB_CLOSE_DELAY=-1",
    "spring.datasource.username=sa",
    "spring.datasource.password=",
    "spring.kafka.bootstrap-servers=localhost:19092",
    "dlt.deck.ingestion.enabled=false",
    "dlt.deck.security.fail-on-default-secrets=true",
    "dlt.deck.storage.cursor-hmac-secret=0123456789abcdef0123456789abcdef-prod-key",
    "dlt.deck.standalone.users.operator.password=op-strong-pass-2026",
    "dlt.deck.standalone.users.approver.password=app-strong-pass-2026"
})
class StandaloneApplicationTest {

    @Autowired
    private WebApplicationContext wac;

    @Test
    void bootsCleanlyWithValidSecretsAndServesHealthAndWorkbenchWithStrictCsp() throws Exception {
        MockMvc mvc = MockMvcBuilders.webAppContextSetup(wac).apply(springSecurity()).build();

        // Kubernetes liveness/readiness probes accessible without auth
        mvc.perform(get("/actuator/health/readiness"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.status").value("UP"));

        // Root redirects to /dlt-deck
        mvc.perform(get("/"))
                .andExpect(status().isTemporaryRedirect())
                .andExpect(header().string("Location", "/dlt-deck"));

        // /dlt-deck requires auth and serves Strict Nonce CSP
        mvc.perform(get("/dlt-deck")).andExpect(status().isUnauthorized());

        mvc.perform(get("/dlt-deck").with(httpBasic("operator", "op-strong-pass-2026")))
                .andExpect(status().isOk())
                .andExpect(header().string("Content-Security-Policy", Matchers.containsString("'nonce-")))
                .andExpect(header().string("Cache-Control", Matchers.containsString("no-store")));

        mvc.perform(get("/dlt-deck/api/overview").with(httpBasic("approver", "app-strong-pass-2026")))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.actorRole").value("APPROVER"));
    }

    @Test
    void refusesToBootWhenFailOnDefaultSecretsIsEnabledAndDefaultHmacSecretIsUsed() {
        SpringApplication app = new SpringApplication(DltDeckStandaloneApplication.class);
        assertThatThrownBy(() -> app.run(
                "--server.port=0",
                "--spring.datasource.url=jdbc:h2:mem:standalone_fail_closed;DB_CLOSE_DELAY=-1",
                "--spring.datasource.username=sa",
                "--spring.datasource.password=",
                "--spring.kafka.bootstrap-servers=localhost:19092",
                "--dlt.deck.ingestion.enabled=false",
                "--dlt.deck.security.fail-on-default-secrets=true"))
                .hasRootCauseInstanceOf(IllegalStateException.class);
    }
}
