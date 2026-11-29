package io.github.duhanguler.dltdeck.starter.security;

import io.github.duhanguler.dltdeck.starter.config.DltDeckProperties;
import org.springframework.boot.autoconfigure.condition.ConditionalOnBean;
import org.springframework.boot.autoconfigure.condition.ConditionalOnClass;
import org.springframework.boot.autoconfigure.condition.ConditionalOnMissingBean;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.context.ApplicationContext;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.core.Ordered;
import org.springframework.core.annotation.Order;
import org.springframework.http.HttpMethod;
import org.springframework.security.authorization.AuthorizationDecision;
import org.springframework.security.authorization.AuthorizationManager;
import org.springframework.security.config.Customizer;
import org.springframework.security.config.annotation.web.builders.HttpSecurity;
import org.springframework.security.config.annotation.web.configurers.AuthorizeHttpRequestsConfigurer;
import org.springframework.security.web.SecurityFilterChain;
import org.springframework.security.web.access.intercept.AuthorizationFilter;
import org.springframework.security.web.access.intercept.RequestAuthorizationContext;
import org.springframework.security.web.authentication.UsernamePasswordAuthenticationFilter;
import org.springframework.security.web.csrf.CookieCsrfTokenRepository;
import org.springframework.security.web.csrf.CsrfTokenRequestAttributeHandler;
import org.springframework.security.web.util.matcher.RequestMatcher;
import org.springframework.util.ClassUtils;

/**
 * Isolated fail-closed {@link SecurityFilterChain} scoped strictly to {@code dlt.deck.base-path/**}
 * so the host application's own security rules are never modified or overridden.
 */
@Configuration(proxyBeanMethods = false)
@ConditionalOnClass(SecurityFilterChain.class)
@ConditionalOnBean(HttpSecurity.class)
@ConditionalOnProperty(prefix = "dlt.deck.security", name = "enabled", havingValue = "true", matchIfMissing = true)
public class DltDeckSecurityConfiguration {

    private static final boolean JWT_DECODER_PRESENT = ClassUtils.isPresent(
            "org.springframework.security.oauth2.jwt.JwtDecoder",
            DltDeckSecurityConfiguration.class.getClassLoader());

    @Bean(name = "dltDeckSecurityFilterChain")
    @Order(Ordered.HIGHEST_PRECEDENCE + 20)
    @ConditionalOnMissingBean(name = "dltDeckSecurityFilterChain")
    public SecurityFilterChain dltDeckSecurityFilterChain(
            HttpSecurity http, DltDeckProperties properties, ApplicationContext applicationContext) throws Exception {
        String base = properties.getBasePath();

        http.securityMatcher(base, base + "/**")
                .authorizeHttpRequests(auth -> {
                    configureDltDeckAuthorization(auth, properties);
                    auth.anyRequest().denyAll();
                })
                .httpBasic(Customizer.withDefaults())
                .addFilterBefore(new StrictCspNonceFilter(base), UsernamePasswordAuthenticationFilter.class)
                .addFilterAfter(new ActorContextScopedValueFilter(properties), AuthorizationFilter.class);

        if (JWT_DECODER_PRESENT && JwtResourceServerHelper.hasJwtDecoderBean(applicationContext)) {
            JwtResourceServerHelper.enableJwtResourceServer(http);
        }

        configureCsrf(http, properties);
        return http.build();
    }

    public static void configureDltDeckAuthorization(
            AuthorizeHttpRequestsConfigurer<HttpSecurity>.AuthorizationManagerRequestMatcherRegistry auth,
            DltDeckProperties properties) {
        String base = properties.getBasePath();
        AuthorizationManager<RequestAuthorizationContext> approverOnly =
                accessManager(properties, true, false, false);
        AuthorizationManager<RequestAuthorizationContext> operatorOrApprover =
                accessManager(properties, true, true, false);
        AuthorizationManager<RequestAuthorizationContext> anyDeckRole =
                accessManager(properties, true, true, true);

        auth.requestMatchers(
                        HttpMethod.POST,
                        base + "/api/plans/*/approve",
                        base + "/api/plans/*/reject",
                        base + "/api/messages/*/resolve",
                        base + "/api/messages/bulk-resolve",
                        base + "/api/alerts/test")
                .access(approverOnly)
                .requestMatchers(HttpMethod.POST, base + "/api/**")
                .access(operatorOrApprover)
                .requestMatchers(HttpMethod.GET, base, base + "/", base + "/api/**")
                .access(anyDeckRole);
    }

    public static void configureCsrf(HttpSecurity http, DltDeckProperties properties) throws Exception {
        String base = properties.getBasePath();
        if (properties.getSecurity().isCsrfEnabled()) {
            CookieCsrfTokenRepository csrfRepo = CookieCsrfTokenRepository.withHttpOnlyFalse();
            csrfRepo.setCookiePath(base);
            CsrfTokenRequestAttributeHandler handler = new CsrfTokenRequestAttributeHandler();
            handler.setCsrfRequestAttributeName(null);
            // Stateless Bearer JWT API requests bypass cookie CSRF while browser sessions keep 100% CSRF protection.
            RequestMatcher bearerHeaderMatcher = request -> {
                String authHeader = request.getHeader("Authorization");
                return authHeader != null && authHeader.regionMatches(true, 0, "Bearer ", 0, 7);
            };
            http.csrf(csrf -> csrf.csrfTokenRepository(csrfRepo)
                    .csrfTokenRequestHandler(handler)
                    .ignoringRequestMatchers(bearerHeaderMatcher));
        } else {
            http.csrf(csrf -> csrf.disable());
        }
    }

    public static AuthorizationManager<RequestAuthorizationContext> accessManager(
            DltDeckProperties properties,
            boolean allowApprover,
            boolean allowOperator,
            boolean allowViewer) {
        return (authenticationSupplier, _) -> new AuthorizationDecision(
                OAuth2ClaimExtractor.hasAccess(
                        authenticationSupplier.get(), properties, allowApprover, allowOperator, allowViewer));
    }

    private static final class JwtResourceServerHelper {
        static boolean hasJwtDecoderBean(ApplicationContext context) {
            return context.getBeanNamesForType(org.springframework.security.oauth2.jwt.JwtDecoder.class).length > 0;
        }

        static void enableJwtResourceServer(HttpSecurity http) throws Exception {
            http.oauth2ResourceServer(oauth2 -> oauth2.jwt(Customizer.withDefaults()));
        }
    }
}
