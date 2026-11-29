package io.github.duhanguler.dltdeck.starter.security;

import io.github.duhanguler.dltdeck.core.context.ActorContext;
import io.github.duhanguler.dltdeck.core.context.ActorRole;
import io.github.duhanguler.dltdeck.starter.config.DltDeckProperties;
import java.lang.reflect.Array;
import java.util.Collection;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import org.jspecify.annotations.Nullable;
import org.springframework.security.authentication.AnonymousAuthenticationToken;
import org.springframework.security.core.Authentication;
import org.springframework.security.core.GrantedAuthority;
import org.springframework.util.ClassUtils;

/**
 * Classpath-safe identity &amp; group claim extractor for Spring Security {@link Authentication},
 * seamlessly supporting HTTP Basic / Form users as well as optional OAuth2 / OIDC / JWT principals
 * without requiring OAuth2 JARs on the host classpath when unused.
 */
public final class OAuth2ClaimExtractor {

    private static final boolean JWT_AUTH_TOKEN_PRESENT = ClassUtils.isPresent(
            "org.springframework.security.oauth2.server.resource.authentication.JwtAuthenticationToken",
            OAuth2ClaimExtractor.class.getClassLoader());
    private static final boolean JWT_PRESENT = ClassUtils.isPresent(
            "org.springframework.security.oauth2.jwt.Jwt", OAuth2ClaimExtractor.class.getClassLoader());
    private static final boolean OAUTH2_PRINCIPAL_PRESENT = ClassUtils.isPresent(
            "org.springframework.security.oauth2.core.OAuth2AuthenticatedPrincipal",
            OAuth2ClaimExtractor.class.getClassLoader());
    private static final boolean OIDC_USER_PRESENT = ClassUtils.isPresent(
            "org.springframework.security.oauth2.core.oidc.user.OidcUser",
            OAuth2ClaimExtractor.class.getClassLoader());

    private OAuth2ClaimExtractor() {}

    public static ExtractedIdentity extract(Authentication auth, DltDeckProperties properties) {
        Map<String, Object> claims = extractClaimsMap(auth);
        boolean oauth2Backed = !claims.isEmpty();

        DltDeckProperties.Oidc oidc = properties.getSecurity().getOidc();
        String username = resolveUsername(auth, claims, oidc.getUsernameClaims());

        LinkedHashSet<String> groups = new LinkedHashSet<>();
        for (GrantedAuthority ga : auth.getAuthorities()) {
            String authority = ga.getAuthority();
            if (authority != null && !authority.isBlank()) {
                addGroupBounded(groups, authority.trim());
            }
        }
        for (String claimPath : oidc.getGroupsClaims()) {
            Object raw = resolveClaimPath(claims, claimPath);
            collectClaimStrings(groups, raw);
        }

        ActorRole role = resolveRole(auth.getAuthorities(), groups, properties);
        return new ExtractedIdentity(username, role, Set.copyOf(groups), oauth2Backed);
    }

    public static boolean isAuthenticatedNonAnonymous(@Nullable Authentication auth) {
        return auth != null
                && auth.isAuthenticated()
                && !(auth instanceof AnonymousAuthenticationToken)
                && !"anonymousUser".equals(auth.getName());
    }

    public static boolean hasAccess(
            @Nullable Authentication auth,
            DltDeckProperties properties,
            boolean allowApprover,
            boolean allowOperator,
            boolean allowViewer) {
        if (!isAuthenticatedNonAnonymous(auth) || auth == null) {
            return false;
        }
        ExtractedIdentity identity = extract(auth, properties);
        Set<String> groups = identity.groups();
        DltDeckProperties.Security sec = properties.getSecurity();
        DltDeckProperties.Oidc oidc = sec.getOidc();

        boolean isApprover = hasRoleAuthority(auth.getAuthorities(), normalizeRole(sec.getApproverRole(), "DLT_APPROVER"))
                || hasRoleAuthority(auth.getAuthorities(), "ADMIN")
                || intersects(groups, oidc.getApproverGroups());
        if (allowApprover && isApprover) {
            return true;
        }
        boolean isOperator = hasRoleAuthority(auth.getAuthorities(), normalizeRole(sec.getOperatorRole(), "DLT_OPERATOR"))
                || intersects(groups, oidc.getOperatorGroups());
        if (allowOperator && isOperator) {
            return true;
        }
        boolean isViewer = hasRoleAuthority(auth.getAuthorities(), normalizeRole(sec.getViewerRole(), "DLT_VIEWER"))
                || intersects(groups, oidc.getViewerGroups());
        return allowViewer && isViewer;
    }

    public static ActorRole resolveRole(
            Collection<? extends GrantedAuthority> authorities,
            Set<String> groups,
            DltDeckProperties properties) {
        DltDeckProperties.Security sec = properties.getSecurity();
        DltDeckProperties.Oidc oidc = sec.getOidc();
        String approverRole = normalizeRole(sec.getApproverRole(), "DLT_APPROVER");
        String operatorRole = normalizeRole(sec.getOperatorRole(), "DLT_OPERATOR");

        if (hasRoleAuthority(authorities, approverRole)
                || hasRoleAuthority(authorities, "ADMIN")
                || intersects(groups, oidc.getApproverGroups())) {
            return ActorRole.APPROVER;
        }
        if (hasRoleAuthority(authorities, operatorRole) || intersects(groups, oidc.getOperatorGroups())) {
            return ActorRole.OPERATOR;
        }
        return ActorRole.VIEWER;
    }

    private static boolean hasRoleAuthority(Collection<? extends GrantedAuthority> authorities, String roleName) {
        String prefixed = roleName.startsWith("ROLE_") ? roleName : "ROLE_" + roleName;
        String bare = roleName.startsWith("ROLE_") ? roleName.substring(5) : roleName;
        for (GrantedAuthority ga : authorities) {
            String name = ga.getAuthority();
            if (name != null && (name.equals(bare) || name.equals(prefixed))) {
                return true;
            }
        }
        return false;
    }

    private static boolean intersects(Set<String> actorGroups, List<String> configuredGroups) {
        if (actorGroups.isEmpty() || configuredGroups.isEmpty()) {
            return false;
        }
        for (String target : configuredGroups) {
            if (target != null && !target.isBlank() && actorGroups.contains(target.trim())) {
                return true;
            }
        }
        return false;
    }

    private static String resolveUsername(
            Authentication auth, Map<String, Object> claims, List<String> usernameClaims) {
        for (String claimPath : usernameClaims) {
            Object val = resolveClaimPath(claims, claimPath);
            if (val instanceof String s && !s.isBlank()) {
                String trimmed = s.trim();
                return trimmed.length() > 128 ? trimmed.substring(0, 128) : trimmed;
            }
        }
        String fallback = auth.getName();
        if (fallback == null || fallback.isBlank()) {
            return "unknown";
        }
        String trimmed = fallback.trim();
        return trimmed.length() > 128 ? trimmed.substring(0, 128) : trimmed;
    }

    private static @Nullable Object resolveClaimPath(Map<String, Object> claims, @Nullable String path) {
        if (claims.isEmpty() || path == null || path.isBlank()) {
            return null;
        }
        String trimmed = path.trim();
        if (claims.containsKey(trimmed)) {
            return claims.get(trimmed);
        }
        if (!trimmed.contains(".")) {
            return null;
        }
        String[] parts = trimmed.split("\\.", -1);
        Object current = claims;
        for (String part : parts) {
            if (current instanceof Map<?, ?> map && map.containsKey(part)) {
                current = map.get(part);
            } else {
                return null;
            }
        }
        return current;
    }

    private static void collectClaimStrings(Set<String> target, @Nullable Object raw) {
        if (raw == null || target.size() >= ActorContext.MAX_GROUPS) {
            return;
        }
        if (raw instanceof String s) {
            if (s.contains(",")) {
                for (String part : s.split(",", -1)) {
                    addGroupBounded(target, part.trim());
                }
            } else {
                addGroupBounded(target, s.trim());
            }
        } else if (raw instanceof Collection<?> col) {
            for (Object item : col) {
                if (item != null) {
                    addGroupBounded(target, String.valueOf(item).trim());
                }
            }
        } else if (raw.getClass().isArray()) {
            int len = Array.getLength(raw);
            for (int i = 0; i < len; i++) {
                Object item = Array.get(raw, i);
                if (item != null) {
                    addGroupBounded(target, String.valueOf(item).trim());
                }
            }
        }
    }

    private static void addGroupBounded(Set<String> target, String candidate) {
        if (candidate.isEmpty() || candidate.length() > 128 || target.size() >= ActorContext.MAX_GROUPS) {
            return;
        }
        target.add(candidate);
    }

    private static String normalizeRole(@Nullable String configured, String fallback) {
        if (configured == null || configured.isBlank()) {
            return fallback;
        }
        String trimmed = configured.trim();
        return trimmed.startsWith("ROLE_") ? trimmed.substring(5) : trimmed;
    }

    private static Map<String, Object> extractClaimsMap(Authentication auth) {
        if (JWT_AUTH_TOKEN_PRESENT) {
            Map<String, Object> fromToken = JwtAuthTokenHelper.extract(auth);
            if (!fromToken.isEmpty()) {
                return fromToken;
            }
        }
        Object principal = auth.getPrincipal();
        if (principal == null) {
            return Map.of();
        }
        if (JWT_PRESENT) {
            Map<String, Object> fromJwt = JwtPrincipalHelper.extract(principal);
            if (!fromJwt.isEmpty()) {
                return fromJwt;
            }
        }
        if (OIDC_USER_PRESENT) {
            Map<String, Object> fromOidc = OidcUserHelper.extract(principal);
            if (!fromOidc.isEmpty()) {
                return fromOidc;
            }
        }
        if (OAUTH2_PRINCIPAL_PRESENT) {
            return OAuth2PrincipalHelper.extract(principal);
        }
        return Map.of();
    }

    private static final class JwtAuthTokenHelper {
        static Map<String, Object> extract(Authentication auth) {
            if (auth instanceof org.springframework.security.oauth2.server.resource.authentication.JwtAuthenticationToken jwtAuth) {
                return jwtAuth.getToken().getClaims();
            }
            return Map.of();
        }
    }

    private static final class JwtPrincipalHelper {
        static Map<String, Object> extract(Object principal) {
            if (principal instanceof org.springframework.security.oauth2.jwt.Jwt jwt) {
                return jwt.getClaims();
            }
            return Map.of();
        }
    }

    private static final class OidcUserHelper {
        static Map<String, Object> extract(Object principal) {
            if (principal instanceof org.springframework.security.oauth2.core.oidc.user.OidcUser oidcUser) {
                return oidcUser.getClaims();
            }
            return Map.of();
        }
    }

    private static final class OAuth2PrincipalHelper {
        static Map<String, Object> extract(Object principal) {
            if (principal instanceof org.springframework.security.oauth2.core.OAuth2AuthenticatedPrincipal oauth2Principal) {
                return oauth2Principal.getAttributes();
            }
            return Map.of();
        }
    }

    public record ExtractedIdentity(
            String username, ActorRole role, Set<String> groups, boolean oauth2Backed) {}
}
