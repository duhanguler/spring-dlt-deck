package io.github.duhanguler.dltdeck.standalone;

import static org.springframework.web.servlet.function.RequestPredicates.GET;
import static org.springframework.web.servlet.function.RouterFunctions.route;

import io.github.duhanguler.dltdeck.starter.config.DltDeckProperties;
import java.net.URI;
import java.util.ArrayList;
import java.util.List;
import org.jspecify.annotations.Nullable;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.core.Ordered;
import org.springframework.core.annotation.Order;
import org.springframework.security.config.Customizer;
import org.springframework.security.config.annotation.web.builders.HttpSecurity;
import org.springframework.security.core.userdetails.User;
import org.springframework.security.core.userdetails.UserDetails;
import org.springframework.security.core.userdetails.UserDetailsService;
import org.springframework.security.crypto.factory.PasswordEncoderFactories;
import org.springframework.security.crypto.password.PasswordEncoder;
import org.springframework.security.provisioning.InMemoryUserDetailsManager;
import org.springframework.security.web.SecurityFilterChain;
import org.springframework.web.servlet.function.RouterFunction;
import org.springframework.web.servlet.function.ServerResponse;

/**
 * Fail-closed security configuration for {@code dlt-deck-standalone}.
 * Users and passwords are supplied strictly via environment variables / Kubernetes Secrets;
 * no hardcoded demo credentials exist in this production artifact.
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
        List<UserDetails> users = new ArrayList<>();
        addUserIfConfigured(users, standaloneProps.getUsers().getViewer(), "DLT_VIEWER", passwordEncoder);
        addUserIfConfigured(users, standaloneProps.getUsers().getOperator(), "DLT_OPERATOR", passwordEncoder);
        addUserIfConfigured(users, standaloneProps.getUsers().getApprover(), "DLT_APPROVER", passwordEncoder);
        addUserIfConfigured(users, standaloneProps.getUsers().getMcp(), "DLT_MCP", passwordEncoder);

        if (users.isEmpty() && deckProps.getSecurity().isFailOnDefaultSecrets()) {
            throw new IllegalStateException(
                    "dlt-deck-standalone requires at least one user password via "
                            + "DLT_DECK_STANDALONE_USERS_{VIEWER,OPERATOR,APPROVER,MCP}_PASSWORD "
                            + "(or set dlt.deck.security.fail-on-default-secrets=false for local smoke testing).");
        }
        return new InMemoryUserDetailsManager(users);
    }

    @Bean
    @Order(Ordered.HIGHEST_PRECEDENCE + 30)
    public SecurityFilterChain standaloneFallbackSecurityFilterChain(
            HttpSecurity http, StandaloneProperties standaloneProps) throws Exception {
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
                                .hasAnyRole("DLT_VIEWER", "DLT_OPERATOR", "DLT_APPROVER", "ADMIN");
                    }
                    auth.anyRequest().denyAll();
                })
                .httpBasic(Customizer.withDefaults());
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

    @ConfigurationProperties(prefix = "dlt.deck.standalone")
    public static class StandaloneProperties {

        private boolean actuatorPublicMetrics = false;
        private final Users users = new Users();

        public boolean isActuatorPublicMetrics() {
            return actuatorPublicMetrics;
        }

        public void setActuatorPublicMetrics(boolean actuatorPublicMetrics) {
            this.actuatorPublicMetrics = actuatorPublicMetrics;
        }

        public Users getUsers() {
            return users;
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
