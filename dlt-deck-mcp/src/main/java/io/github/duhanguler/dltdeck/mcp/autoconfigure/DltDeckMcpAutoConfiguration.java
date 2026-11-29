package io.github.duhanguler.dltdeck.mcp.autoconfigure;

import static org.springframework.web.servlet.function.RequestPredicates.DELETE;
import static org.springframework.web.servlet.function.RequestPredicates.GET;
import static org.springframework.web.servlet.function.RequestPredicates.POST;
import static org.springframework.web.servlet.function.RouterFunctions.route;

import io.github.duhanguler.dltdeck.mcp.DltDeckMcpProperties;
import io.github.duhanguler.dltdeck.mcp.DltDeckMcpService;
import io.github.duhanguler.dltdeck.mcp.DltDeckMcpToolRegistry;
import io.github.duhanguler.dltdeck.mcp.DltDeckMcpWebHandler;
import io.github.duhanguler.dltdeck.starter.autoconfigure.DltDeckWebAutoConfiguration;
import io.github.duhanguler.dltdeck.starter.config.DltDeckProperties;
import io.github.duhanguler.dltdeck.starter.service.DltDeckControlPlaneService;
import jakarta.servlet.FilterChain;
import jakarta.servlet.ServletException;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletResponse;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.util.List;
import org.jspecify.annotations.Nullable;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.boot.autoconfigure.AutoConfiguration;
import org.springframework.boot.autoconfigure.condition.ConditionalOnBean;
import org.springframework.boot.autoconfigure.condition.ConditionalOnClass;
import org.springframework.boot.autoconfigure.condition.ConditionalOnMissingBean;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.boot.autoconfigure.condition.ConditionalOnWebApplication;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.core.Ordered;
import org.springframework.core.annotation.Order;
import org.springframework.http.HttpHeaders;
import org.springframework.security.authentication.UsernamePasswordAuthenticationToken;
import org.springframework.security.config.Customizer;
import org.springframework.security.config.annotation.web.builders.HttpSecurity;
import org.springframework.security.config.http.SessionCreationPolicy;
import org.springframework.security.core.authority.SimpleGrantedAuthority;
import org.springframework.security.core.context.SecurityContextHolder;
import org.springframework.security.web.SecurityFilterChain;
import org.springframework.security.web.authentication.UsernamePasswordAuthenticationFilter;
import org.springframework.web.filter.OncePerRequestFilter;
import org.springframework.web.servlet.function.RouterFunction;
import org.springframework.web.servlet.function.ServerResponse;
import tools.jackson.databind.json.JsonMapper;

/**
 * Spring Boot auto-configuration for {@code dlt-deck-mcp}.
 *
 * <p>Programmatic {@link DltDeckMcpService} and {@link DltDeckMcpToolRegistry} beans are registered whenever
 * {@link DltDeckControlPlaneService} is present. The Streamable HTTP endpoint ({@code POST ${basePath}/mcp})
 * and its isolated {@link SecurityFilterChain} are strictly opt-in ({@code dlt.deck.mcp.enabled=true}).
 */
@AutoConfiguration(after = DltDeckWebAutoConfiguration.class)
@EnableConfigurationProperties(DltDeckMcpProperties.class)
@ConditionalOnBean(DltDeckControlPlaneService.class)
public class DltDeckMcpAutoConfiguration {

    @Bean
    @ConditionalOnMissingBean
    public DltDeckMcpService dltDeckMcpService(
            DltDeckControlPlaneService controlPlaneService, DltDeckMcpProperties mcpProperties) {
        return new DltDeckMcpService(controlPlaneService, mcpProperties);
    }

    @Bean
    @ConditionalOnMissingBean
    public DltDeckMcpToolRegistry dltDeckMcpToolRegistry(
            DltDeckMcpService mcpService, @Qualifier("dltDeckInternal") JsonMapper jsonMapper) {
        return new DltDeckMcpToolRegistry(mcpService, jsonMapper);
    }

    @Configuration(proxyBeanMethods = false)
    @ConditionalOnWebApplication(type = ConditionalOnWebApplication.Type.SERVLET)
    @ConditionalOnBean(DltDeckControlPlaneService.class)
    @ConditionalOnProperty(prefix = "dlt.deck.mcp", name = "enabled", havingValue = "true", matchIfMissing = false)
    static class StreamableHttpTransportConfig {

        @Bean
        @ConditionalOnMissingBean
        DltDeckMcpWebHandler dltDeckMcpWebHandler(
                DltDeckMcpToolRegistry toolRegistry,
                DltDeckMcpProperties mcpProperties,
                DltDeckProperties deckProperties,
                @Qualifier("dltDeckInternal") JsonMapper jsonMapper) {
            return new DltDeckMcpWebHandler(toolRegistry, mcpProperties, deckProperties, jsonMapper);
        }

        @Bean(name = "dltDeckMcpRouterFunction")
        @ConditionalOnMissingBean(name = "dltDeckMcpRouterFunction")
        RouterFunction<ServerResponse> dltDeckMcpRouterFunction(
                DltDeckMcpWebHandler handler, DltDeckProperties deckProperties, DltDeckMcpProperties mcpProperties) {
            String fullPath = resolveMcpPath(deckProperties, mcpProperties);
            return route(POST(fullPath), handler::handlePost)
                    .andRoute(GET(fullPath), handler::handleMethodNotAllowed)
                    .andRoute(DELETE(fullPath), handler::handleMethodNotAllowed);
        }

        @Configuration(proxyBeanMethods = false)
        @ConditionalOnClass(SecurityFilterChain.class)
        @ConditionalOnBean(HttpSecurity.class)
        static class McpSecurityConfig {

            @Bean(name = "dltDeckMcpSecurityFilterChain")
            @Order(Ordered.HIGHEST_PRECEDENCE + 15)
            @ConditionalOnMissingBean(name = "dltDeckMcpSecurityFilterChain")
            SecurityFilterChain dltDeckMcpSecurityFilterChain(
                    HttpSecurity http, DltDeckProperties deckProperties, DltDeckMcpProperties mcpProperties)
                    throws Exception {
                String fullPath = resolveMcpPath(deckProperties, mcpProperties);
                String mcpRole = normalizeRole(mcpProperties.getRequiredRole());

                http.securityMatcher(fullPath)
                        .csrf(csrf -> csrf.disable())
                        .sessionManagement(sm -> sm.sessionCreationPolicy(SessionCreationPolicy.STATELESS))
                        .authorizeHttpRequests(auth -> auth.anyRequest().hasAnyRole(mcpRole, "ADMIN"))
                        .httpBasic(Customizer.withDefaults())
                        .addFilterBefore(
                                new McpBearerTokenFilter(mcpProperties.getApiToken(), mcpRole),
                                UsernamePasswordAuthenticationFilter.class);
                return http.build();
            }
        }
    }

    static String resolveMcpPath(DltDeckProperties deckProperties, DltDeckMcpProperties mcpProperties) {
        String base = deckProperties.getBasePath();
        String suffix = mcpProperties.getPath();
        return "/".equals(base) ? suffix : base + suffix;
    }

    private static String normalizeRole(@Nullable String role) {
        if (role == null || role.isBlank()) {
            return "DLT_MCP";
        }
        String trimmed = role.trim();
        return trimmed.startsWith("ROLE_") ? trimmed.substring(5) : trimmed;
    }

    private static final class McpBearerTokenFilter extends OncePerRequestFilter {
        private static final String BEARER_PREFIX = "Bearer ";

        private final byte @Nullable [] expectedTokenBytes;
        private final String grantedRole;

        private McpBearerTokenFilter(@Nullable String configuredToken, String grantedRole) {
            this.expectedTokenBytes = configuredToken != null && !configuredToken.isBlank()
                    ? configuredToken.getBytes(StandardCharsets.UTF_8)
                    : null;
            this.grantedRole = grantedRole;
        }

        @Override
        protected void doFilterInternal(
                HttpServletRequest request, HttpServletResponse response, FilterChain filterChain)
                throws ServletException, IOException {
            String auth = request.getHeader(HttpHeaders.AUTHORIZATION);
            if (auth != null && auth.startsWith(BEARER_PREFIX) && expectedTokenBytes != null) {
                byte[] candidate = auth.substring(BEARER_PREFIX.length()).getBytes(StandardCharsets.UTF_8);
                if (MessageDigest.isEqual(expectedTokenBytes, candidate)) {
                    var principal = new UsernamePasswordAuthenticationToken(
                            "mcp-bearer",
                            null,
                            List.of(new SimpleGrantedAuthority("ROLE_" + grantedRole)));
                    SecurityContextHolder.getContext().setAuthentication(principal);
                } else {
                    SecurityContextHolder.clearContext();
                }
            }
            filterChain.doFilter(request, response);
        }
    }
}
