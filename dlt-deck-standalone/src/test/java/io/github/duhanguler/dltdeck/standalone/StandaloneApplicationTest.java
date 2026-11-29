package io.github.duhanguler.dltdeck.standalone;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.springframework.security.test.web.servlet.request.SecurityMockMvcRequestPostProcessors.httpBasic;
import static org.springframework.security.test.web.servlet.setup.SecurityMockMvcConfigurers.springSecurity;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.header;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

import java.time.Instant;
import java.util.List;
import java.util.Map;
import org.hamcrest.Matchers;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.context.ConfigurableApplicationContext;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.http.HttpHeaders;
import org.springframework.http.MediaType;
import org.springframework.security.oauth2.client.registration.ClientRegistration;
import org.springframework.security.oauth2.client.registration.ClientRegistrationRepository;
import org.springframework.security.oauth2.client.registration.InMemoryClientRegistrationRepository;
import org.springframework.security.oauth2.core.AuthorizationGrantType;
import org.springframework.security.oauth2.jwt.Jwt;
import org.springframework.security.oauth2.jwt.JwtDecoder;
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

        // Basic auth POST without CSRF token is strictly rejected (403)
        mvc.perform(post("/dlt-deck/api/alerts/test").with(httpBasic("approver", "app-strong-pass-2026")))
                .andExpect(status().isForbidden());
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

    @Test
    void refusesToBootInOidcModeWithoutClientRegistration() {
        SpringApplication app = new SpringApplication(DltDeckStandaloneApplication.class);
        assertThatThrownBy(() -> app.run(
                "--server.port=0",
                "--spring.datasource.url=jdbc:h2:mem:standalone_oidc_fail;DB_CLOSE_DELAY=-1",
                "--spring.datasource.username=sa",
                "--spring.datasource.password=",
                "--spring.kafka.bootstrap-servers=localhost:19092",
                "--dlt.deck.ingestion.enabled=false",
                "--dlt.deck.security.fail-on-default-secrets=true",
                "--dlt.deck.storage.cursor-hmac-secret=0123456789abcdef0123456789abcdef-oidc-key",
                "--dlt.deck.standalone.auth.mode=OIDC"))
                .hasRootCauseInstanceOf(IllegalStateException.class)
                .rootCause()
                .hasMessageContaining("OIDC client registration");
    }

    @Test
    void refusesToBootInJwtModeWithoutJwtDecoder() {
        SpringApplication app = new SpringApplication(DltDeckStandaloneApplication.class);
        assertThatThrownBy(() -> app.run(
                "--server.port=0",
                "--spring.datasource.url=jdbc:h2:mem:standalone_jwt_fail;DB_CLOSE_DELAY=-1",
                "--spring.datasource.username=sa",
                "--spring.datasource.password=",
                "--spring.kafka.bootstrap-servers=localhost:19092",
                "--dlt.deck.ingestion.enabled=false",
                "--dlt.deck.security.fail-on-default-secrets=true",
                "--dlt.deck.storage.cursor-hmac-secret=0123456789abcdef0123456789abcdef-jwt-key",
                "--dlt.deck.standalone.auth.mode=JWT"))
                .hasRootCauseInstanceOf(IllegalStateException.class)
                .rootCause()
                .hasMessageContaining("JwtDecoder");
    }

    @Test
    void hybridModeSupportsOidcRedirectBearerJwtCsrfBypassAndCookieCsrfEnforcement() throws Exception {
        SpringApplication app = new SpringApplication(DltDeckStandaloneApplication.class, HybridAuthStubConfig.class);
        try (ConfigurableApplicationContext ctx = app.run(
                "--server.port=0",
                "--spring.datasource.url=jdbc:h2:mem:standalone_hybrid_ok;DB_CLOSE_DELAY=-1",
                "--spring.datasource.username=sa",
                "--spring.datasource.password=",
                "--spring.kafka.bootstrap-servers=localhost:19092",
                "--dlt.deck.ingestion.enabled=false",
                "--dlt.deck.security.fail-on-default-secrets=true",
                "--dlt.deck.storage.cursor-hmac-secret=0123456789abcdef0123456789abcdef-hybrid-key",
                "--dlt.deck.standalone.auth.mode=HYBRID",
                "--dlt.deck.standalone.users.approver.password=app-hybrid-pass-2026",
                "--dlt.deck.security.oidc.approver-groups[0]=dlt-approvers")) {

            MockMvc mvc = MockMvcBuilders.webAppContextSetup((WebApplicationContext) ctx)
                    .apply(springSecurity())
                    .build();

            // T8: OAuth2 authorization initiation route is NOT blocked by fallback denyAll
            var redirectRes = mvc.perform(get("/oauth2/authorization/keycloak"))
                    .andExpect(status().is3xxRedirection())
                    .andReturn();
            assertThat(redirectRes.getResponse().getHeader("Location"))
                    .contains("https://idp.example.test/auth");

            // Keycloak nested realm_access.roles claim maps to APPROVER + propagates groups
            mvc.perform(get("/dlt-deck/api/overview")
                            .header(HttpHeaders.AUTHORIZATION, "Bearer valid-approver-jwt"))
                    .andExpect(status().isOk())
                    .andExpect(jsonPath("$.actorId").value("alice.approver"))
                    .andExpect(jsonPath("$.actorRole").value("APPROVER"))
                    .andExpect(jsonPath("$.actorGroups", Matchers.hasItem("dlt-approvers")));

            // T8: Stateless Bearer JWT POST bypasses cookie CSRF cleanly
            mvc.perform(post("/dlt-deck/api/alerts/test")
                            .header(HttpHeaders.AUTHORIZATION, "Bearer valid-approver-jwt")
                            .contentType(MediaType.APPLICATION_JSON))
                    .andExpect(status().isOk())
                    .andExpect(jsonPath("$.alertingConfigured").value(false));

            // T8: Basic auth POST without CSRF token still strictly rejected with 403
            mvc.perform(post("/dlt-deck/api/alerts/test")
                            .with(httpBasic("approver", "app-hybrid-pass-2026")))
                    .andExpect(status().isForbidden());
        }
    }

    @Configuration(proxyBeanMethods = false)
    static class HybridAuthStubConfig {
        @Bean
        JwtDecoder stubJwtDecoder() {
            return token -> Jwt.withTokenValue(token)
                    .header("alg", "none")
                    .claim("preferred_username", "alice.approver")
                    .claim("realm_access", Map.of("roles", List.of("dlt-approvers", "team-orders")))
                    .issuedAt(Instant.now().minusSeconds(10))
                    .expiresAt(Instant.now().plusSeconds(300))
                    .build();
        }

        @Bean
        ClientRegistrationRepository stubClientRegistrationRepository() {
            ClientRegistration reg = ClientRegistration.withRegistrationId("keycloak")
                    .clientId("spring-dlt-deck")
                    .clientSecret("test-secret")
                    .authorizationGrantType(AuthorizationGrantType.AUTHORIZATION_CODE)
                    .redirectUri("{baseUrl}/login/oauth2/code/{registrationId}")
                    .scope("openid", "profile", "email")
                    .authorizationUri("https://idp.example.test/auth")
                    .tokenUri("https://idp.example.test/token")
                    .jwkSetUri("https://idp.example.test/jwks")
                    .userInfoUri("https://idp.example.test/userinfo")
                    .userNameAttributeName("preferred_username")
                    .build();
            return new InMemoryClientRegistrationRepository(reg);
        }
    }
}
