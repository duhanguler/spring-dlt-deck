package io.github.duhanguler.dltdeck.starter.security;

import io.github.duhanguler.dltdeck.core.context.ActorContext;
import io.github.duhanguler.dltdeck.core.context.ActorRole;
import io.github.duhanguler.dltdeck.starter.config.DltDeckProperties;
import jakarta.servlet.FilterChain;
import jakarta.servlet.ServletException;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletResponse;
import java.io.IOException;
import java.util.Set;
import java.util.UUID;
import org.springframework.security.core.Authentication;
import org.springframework.security.core.context.SecurityContextHolder;
import org.springframework.web.filter.OncePerRequestFilter;

/**
 * Binds the authenticated Spring Security principal (HTTP Basic, OIDC, OAuth2, or JWT) into Java 25 final
 * {@link ScopedValue} ({@link ActorContext#CURRENT}) including normalized group memberships for topic-scoped RBAC.
 */
public final class ActorContextScopedValueFilter extends OncePerRequestFilter {

    private final DltDeckProperties properties;

    public ActorContextScopedValueFilter(DltDeckProperties properties) {
        this.properties = properties;
    }

    @Override
    protected boolean shouldNotFilter(HttpServletRequest request) {
        String basePath = properties.getBasePath();
        String uri = request.getRequestURI();
        return !uri.equals(basePath) && !uri.startsWith(basePath + "/");
    }

    @Override
    protected void doFilterInternal(
            HttpServletRequest request, HttpServletResponse response, FilterChain filterChain)
            throws ServletException, IOException {
        ActorContext actor = resolveActor(request);
        try {
            ScopedValue.where(ActorContext.CURRENT, actor).call(() -> {
                filterChain.doFilter(request, response);
                return null;
            });
        } catch (ServletException | IOException | RuntimeException ex) {
            throw ex;
        } catch (Exception ex) {
            throw new ServletException("ScopedValue execution failure", ex);
        }
    }

    private ActorContext resolveActor(HttpServletRequest request) {
        String corrId = request.getHeader("X-Correlation-Id");
        if (corrId == null || corrId.isBlank()) {
            corrId = UUID.randomUUID().toString();
        }
        Authentication auth = SecurityContextHolder.getContext().getAuthentication();
        if (!OAuth2ClaimExtractor.isAuthenticatedNonAnonymous(auth) || auth == null) {
            return new ActorContext("anonymous", ActorRole.VIEWER, corrId, Set.of());
        }
        OAuth2ClaimExtractor.ExtractedIdentity identity = OAuth2ClaimExtractor.extract(auth, properties);
        return new ActorContext(identity.username(), identity.role(), corrId, identity.groups());
    }
}
