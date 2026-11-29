package io.github.duhanguler.dltdeck.standalone;

import static org.springframework.web.servlet.function.RequestPredicates.GET;
import static org.springframework.web.servlet.function.RouterFunctions.route;

import io.github.duhanguler.dltdeck.starter.config.DltDeckProperties;
import io.github.duhanguler.dltdeck.starter.security.ActorContextScopedValueFilter;
import io.github.duhanguler.dltdeck.starter.security.DltDeckSecurityConfiguration;
import io.github.duhanguler.dltdeck.starter.security.StrictCspNonceFilter;
import java.net.URI;
import java.util.ArrayList;
import java.util.List;
import org.jspecify.annotations.Nullable;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.core.Ordered;
import org.springframework.core.annotation.Order;
import org.springframework.security.config.Customizer;
import org.springframework.security.config.annotation.web.builders.HttpSecurity;
import org.springframework.security.config.http.SessionCreationPolicy;
import org.springframework.security.core.userdetails.User;
import org.springframework.security.core.userdetails.UserDetails;
import org.springframework.security.core.userdetails.UserDetailsService;
import org.springframework.security.crypto.factory.PasswordEncoderFactories;
import org.springframework.security.crypto.password.PasswordEncoder;
import org.springframework.security.oauth2.client.registration.ClientRegistrationRepository;
import org.springframework.security.oauth2.jwt.JwtDecoder;
import org.springframework.security.provisioning.InMemoryUserDetailsManager;
import org.springframework.security.web.SecurityFilterChain;
import org.springframework.security.web.access.intercept.AuthorizationFilter;
import org.springframework.security.web.authentication.UsernamePasswordAuthenticationFilter;
import org.springframework.web.servlet.function.RouterFunction;
import org.springframework.web.servlet.function.ServerResponse;

/**
 * Fail-closed enterprise security configuration for {@code dlt-deck-standalone}.
 *
 * <p>Supports 4 authentication modes via {@code dlt.deck.standalone.auth.mode}:
 * <ul>
 *   <li>{@code BASIC} (default, backward compatible): HTTP Basic credentials via env / Kubernetes Secrets.</li>
 *   <li>{@code OIDC}: Interactive OAuth2 / OIDC login ({@code /oauth2/**}, {@code /login/oauth2/**}, {@code /logout}).</li>
 *   <li>{@code JWT}: Stateless OAuth2 Resource Server JWT verification (Bearer bypasses cookie CSRF).</li>
 *   <li>{@code HYBRID}: OIDC browser login + stateless Bearer JWT + optional Basic service accounts.</li>
 * </ul>
 */
@Configuration(proxyBeanMethods = false)
@EnableConfigurationProperties(StandaloneSecurityConfiguration.StandaloneProperties.class)
public class StandaloneSecurityConfiguration {

    @Bean
    public PasswordEncoder standalonePasswordEncoder() {
        return PasswordEncoderFactories.createDelegatingPasswordEncoder();
    }

    @Bean
    public UserDetailsService standaloneUserDetailsService(
            StandaloneProperties standaloneProps,
            DltDeckProperties deckProps,
            PasswordEncoder passwordEncoder) {
        AuthMode mode = standaloneProps.getAuth().getMode();
        List<UserDetails> users = new ArrayList<>();
        addUserIfConfigured(users, standaloneProps.getUsers().getViewer(), "DLT_VIEWER", passwordEncoder);
        addUserIfConfigured(users, standaloneProps.getUsers().getOperator(), "DLT_OPERATOR", passwordEncoder);
        addUserIfConfigured(users, standaloneProps.getUsers().getApprover(), "DLT_APPROVER", passwordEncoder);
        addUserIfConfigured(users, standaloneProps.getUsers().getMcp(), "DLT_MCP", passwordEncoder);

        boolean requiresBasicUsers = mode == AuthMode.BASIC || mode == AuthMode.HYBRID;
        if (requiresBasicUsers && users.isEmpty() && deckProps.getSecurity().isFailOnDefaultSecrets()) {
            throw new IllegalStateException(
                    "dlt-deck-standalone in " + mode + " mode requires at least one user password via "
                            + "DLT_DECK_STANDALONE_USERS_{VIEWER,OPERATOR,APPROVER,MCP}_PASSWORD "
                            + "(or set dlt.deck.security.fail-on-default-secrets=false for local smoke testing).");
        }
        return new InMemoryUserDetailsManager(users);
    }

    @Bean(name = "dltDeckSecurityFilterChain")
    @Order(Ordered.HIGHEST_PRECEDENCE + 20)
    public SecurityFilterChain dltDeckSecurityFilterChain(
            HttpSecurity http,
            DltDeckProperties deckProps,
            StandaloneProperties standaloneProps,
            ObjectProvider<ClientRegistrationRepository> clientRegistrationsProvider,
            ObjectProvider<JwtDecoder> jwtDecoderProvider)
            throws Exception {
        AuthMode mode = standaloneProps.getAuth().getMode();
        boolean failClosed = deckProps.getSecurity().isFailOnDefaultSecrets();
        ClientRegistrationRepository clientRegistrations = clientRegistrationsProvider.getIfAvailable();
        JwtDecoder jwtDecoder = jwtDecoderProvider.getIfAvailable();

        if ((mode == AuthMode.OIDC || mode == AuthMode.HYBRID) && clientRegistrations == null && failClosed) {
            throw new IllegalStateException(
                    "dlt.deck.standalone.auth.mode=" + mode
                            + " requires OIDC client registration (spring.security.oauth2.client.registration.<id>.client-id "
                            + "and provider issuer-uri) while dlt.deck.security.fail-on-default-secrets=true.");
        }
        if ((mode == AuthMode.JWT || mode == AuthMode.HYBRID) && jwtDecoder == null && failClosed) {
            throw new IllegalStateException(
                    "dlt.deck.standalone.auth.mode=" + mode
                            + " requires a JwtDecoder (spring.security.oauth2.resourceserver.jwt.issuer-uri or jwk-set-uri) "
                            + "while dlt.deck.security.fail-on-default-secrets=true.");
        }

        String base = deckProps.getBasePath();
        boolean oidcEnabled = (mode == AuthMode.OIDC || mode == AuthMode.HYBRID) && clientRegistrations != null;
        boolean jwtEnabled = (mode == AuthMode.JWT || mode == AuthMode.HYBRID) && jwtDecoder != null;
        boolean basicEnabled = mode == AuthMode.BASIC || mode == AuthMode.HYBRID;

        if (mode == AuthMode.OIDC || mode == AuthMode.HYBRID) {
            http.securityMatcher(base, base + "/**", "/oauth2/**", "/login/oauth2/**", "/login", "/logout");
        } else {
            http.securityMatcher(base, base + "/**");
        }

        http.authorizeHttpRequests(auth -> {
                    if (mode == AuthMode.OIDC || mode == AuthMode.HYBRID) {
                        auth.requestMatchers("/oauth2/**", "/login/oauth2/**", "/login").permitAll();
                    }
                    DltDeckSecurityConfiguration.configureDltDeckAuthorization(auth, deckProps);
                    auth.anyRequest().denyAll();
                })
                .addFilterBefore(new StrictCspNonceFilter(base), UsernamePasswordAuthenticationFilter.class)
                .addFilterAfter(new ActorContextScopedValueFilter(deckProps), AuthorizationFilter.class);

        if (basicEnabled) {
            http.httpBasic(Customizer.withDefaults());
        }
        if (oidcEnabled) {
            http.oauth2Login(oauth2 -> oauth2.defaultSuccessUrl(base, true))
                    .logout(logout -> logout.logoutSuccessUrl(base));
        }
        if (jwtEnabled) {
            http.oauth2ResourceServer(oauth2 -> oauth2.jwt(Customizer.withDefaults()));
        }
        if (mode == AuthMode.JWT) {
            http.sessionManagement(sm -> sm.sessionCreationPolicy(SessionCreationPolicy.STATELESS));
        }

        DltDeckSecurityConfiguration.configureCsrf(http, deckProps);
        return http.build();
    }

    @Bean
    @Order(Ordered.HIGHEST_PRECEDENCE + 30)
    public SecurityFilterChain standaloneFallbackSecurityFilterChain(
            HttpSecurity http,
            StandaloneProperties standaloneProps,
            DltDeckProperties deckProps,
            ObjectProvider<JwtDecoder> jwtDecoderProvider)
            throws Exception {
        AuthMode mode = standaloneProps.getAuth().getMode();
        http.authorizeHttpRequests(auth -> {
                    auth.requestMatchers(
                                    "/",
                                    "/actuator/health",
                                    "/actuator/health/liveness",
                                    "/actuator/health/readiness",
                                    "/actuator/info")
                            .permitAll();
                    if (standaloneProps.isActuatorPublicMetrics()) {
                        auth.requestMatchers("/actuator/prometheus").permitAll();
                    } else {
                        auth.requestMatchers("/actuator/prometheus", "/actuator/dltdeck")
                                .access(DltDeckSecurityConfiguration.accessManager(deckProps, true, true, true));
                    }
                    auth.anyRequest().denyAll();
                });
        if (mode == AuthMode.BASIC || mode == AuthMode.HYBRID) {
            http.httpBasic(Customizer.withDefaults());
        }
        if ((mode == AuthMode.JWT || mode == AuthMode.HYBRID) && jwtDecoderProvider.getIfAvailable() != null) {
            http.oauth2ResourceServer(oauth2 -> oauth2.jwt(Customizer.withDefaults()));
        }
        return http.build();
    }

    @Bean
    public RouterFunction<ServerResponse> standaloneRootRedirect(DltDeckProperties deckProps) {
        URI target = URI.create(deckProps.getBasePath());
        return route(GET("/"), _ -> ServerResponse.temporaryRedirect(target).build());
    }

    private static void addUserIfConfigured(
            List<UserDetails> users,
            UserCredential cred,
            String role,
            PasswordEncoder passwordEncoder) {
        String password = cred.getPassword();
        if (password == null || password.isBlank()) {
            return;
        }
        String encoded = isEncodedPassword(password) ? password : passwordEncoder.encode(password);
        if (encoded == null) {
            throw new IllegalStateException("PasswordEncoder returned null for user " + cred.getUsername());
        }
        users.add(User.withUsername(cred.getUsername()).password(encoded).roles(role).build());
    }

    private static boolean isEncodedPassword(String raw) {
        return raw.startsWith("{") && raw.indexOf('}') > 1;
    }

    public enum AuthMode {
        BASIC,
        OIDC,
        JWT,
        HYBRID
    }

    @ConfigurationProperties(prefix = "dlt.deck.standalone")
    public static class StandaloneProperties {

        private boolean actuatorPublicMetrics = false;
        private final Auth auth = new Auth();
        private final Users users = new Users();

        public boolean isActuatorPublicMetrics() {
            return actuatorPublicMetrics;
        }

        public void setActuatorPublicMetrics(boolean actuatorPublicMetrics) {
            this.actuatorPublicMetrics = actuatorPublicMetrics;
        }

        public Auth getAuth() {
            return auth;
        }

        public Users getUsers() {
            return users;
        }
    }

    public static class Auth {
        private AuthMode mode = AuthMode.BASIC;

        public AuthMode getMode() {
            return mode;
        }

        public void setMode(AuthMode mode) {
            this.mode = mode;
        }
    }

    public static class Users {
        private final UserCredential viewer = new UserCredential("viewer");
        private final UserCredential operator = new UserCredential("operator");
        private final UserCredential approver = new UserCredential("approver");
        private final UserCredential mcp = new UserCredential("mcp");

        public UserCredential getViewer() {
            return viewer;
        }

        public UserCredential getOperator() {
            return operator;
        }

        public UserCredential getApprover() {
            return approver;
        }

        public UserCredential getMcp() {
            return mcp;
        }
    }

    public static class UserCredential {
        private String username;
        private @Nullable String password;

        public UserCredential(String defaultUsername) {
            this.username = defaultUsername;
        }

        public String getUsername() {
            return username;
        }

        public void setUsername(String username) {
            this.username = username;
        }

        public @Nullable String getPassword() {
            return password;
        }

        public void setPassword(@Nullable String password) {
            this.password = password;
        }
    }
}
