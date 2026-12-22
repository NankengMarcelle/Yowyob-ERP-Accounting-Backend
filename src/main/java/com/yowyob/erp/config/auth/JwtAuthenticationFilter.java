package com.yowyob.erp.config.auth;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.yowyob.erp.config.organization.ReactiveOrganizationContext;
import com.yowyob.erp.shared.infrastructure.dto.ApiResponseWrapper;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.lang.NonNull;
import org.springframework.security.authentication.UsernamePasswordAuthenticationToken;
import org.springframework.security.core.authority.SimpleGrantedAuthority;
import org.springframework.security.core.context.ReactiveSecurityContextHolder;
import org.springframework.stereotype.Component;
import org.springframework.web.server.ServerWebExchange;
import org.springframework.web.server.WebFilter;
import org.springframework.web.server.WebFilterChain;
import reactor.core.publisher.Mono;

import java.util.List;
import java.util.UUID;

/**
 * Authenticates the request from the kernel-issued JWT and binds the <b>tenant</b> derived from the
 * token's {@code tid} claim to the reactive context (as a fallback when no {@code X-Tenant-Id}
 * header is present — {@link com.yowyob.erp.config.organization.OrganizationWebFilter} takes
 * precedence).
 *
 * <p>This filter no longer resolves the <b>organization</b>: organization is a per-request concept
 * carried by the {@code X-Organization-Id} header (the kernel JWT has no organization claim), and is
 * resolved solely by {@code OrganizationWebFilter}. Conflating the tenant header with the
 * organization is exactly the bug this change removes.
 *
 * <p>Roles are kept only when the kernel granted them in the requested space (organization or
 * agency), and a requested agency must belong to the requested organization.
 */
@Component
@RequiredArgsConstructor
@Slf4j
public class JwtAuthenticationFilter implements WebFilter {

    private final AuthService authService;
    private final AgenceDirectory agences;
    private final ObjectMapper objectMapper;

    @Override
    @NonNull
    public Mono<Void> filter(@NonNull ServerWebExchange exchange, @NonNull WebFilterChain chain) {
        String token = extractToken(exchange);
        if (token == null) {
            return chain.filter(exchange);
        }
        return authService.validateToken(token)
                .onErrorResume(error -> {
                    log.error("Error validating token", error);
                    return Mono.just(AuthValidationResponse.invalid());
                })
                .flatMap(authResponse -> {
                    if (!authResponse.isValid()) {
                        return chain.filter(exchange);
                    }
                    return Mono.deferContextual(ctx -> {
                        UUID organisation = ctx.getOrDefault(ReactiveOrganizationContext.ORGANIZATION_ID_KEY, null);
                        UUID agence = ctx.getOrDefault(ReactiveOrganizationContext.AGENCY_ID_KEY, null);
                        Mono<Void> suite = Mono.defer(() ->
                                continuer(exchange, chain, authResponse, organisation, agence));
                        return agence == null || sansAgence(exchange)
                                ? suite
                                : controlerAgence(exchange, suite, token, organisation, agence);
                    });
                });
    }

    /** Relais vers le Kernel et routes publiques : l'agence n'y sert pas, le Kernel a ses propres règles. */
    private static boolean sansAgence(ServerWebExchange exchange) {
        String chemin = exchange.getRequest().getPath().pathWithinApplication().value();
        return !chemin.startsWith("/api/") || chemin.startsWith("/api/kernel/") || chemin.startsWith("/api/auth/")
                || chemin.startsWith("/api/legal-documents/") || chemin.startsWith("/api/public/");
    }

    /** L'agence doit appartenir à l'organisation demandée, et la structure commune ne s'y modifie pas. */
    private Mono<Void> controlerAgence(ServerWebExchange exchange, Mono<Void> suite, String token,
            UUID organisation, UUID agence) {
        if (organisation == null) {
            return refuser(exchange, HttpStatus.BAD_REQUEST, "Choisissez l'organisation de cette agence.");
        }
        return agences.appartient(agence, organisation, token)
                .map(oui -> oui ? "" : "Cette agence ne fait pas partie de vos agences dans cette organisation.")
                .onErrorReturn("?")
                .flatMap(motif -> {
                    if (motif.equals("?")) {
                        return refuser(exchange, HttpStatus.SERVICE_UNAVAILABLE,
                                "Impossible de vérifier votre agence pour le moment. Réessayez dans un instant.");
                    }
                    if (!motif.isEmpty()) {
                        return refuser(exchange, HttpStatus.FORBIDDEN, motif);
                    }
                    if (AccountingAccessRules.reserveeAOrganisation(exchange.getRequest().getMethod(),
                            exchange.getRequest().getPath().pathWithinApplication().value())) {
                        return refuser(exchange, HttpStatus.FORBIDDEN,
                                "Ce réglage est commun à toutes les agences : il se modifie dans l'espace de l'organisation.");
                    }
                    return suite;
                });
    }

    private Mono<Void> continuer(ServerWebExchange exchange, WebFilterChain chain,
            AuthValidationResponse authResponse, UUID organisation, UUID agence) {
        Mono<Void> downstream = chain.filter(exchange).contextWrite(ReactiveSecurityContextHolder
                .withAuthentication(createAuthentication(authResponse, organisation, agence)));

        // Bind the tenant from the JWT `tid` claim as a fallback. The outer
        // OrganizationWebFilter overrides this with the X-Tenant-Id header when present.
        UUID tenantId = parseUuid(authResponse.getTenantId());
        if (tenantId != null) {
            downstream = downstream.contextWrite(ctx ->
                    ctx.put(ReactiveOrganizationContext.TENANT_ID_KEY, tenantId));
        }
        String userId = authResponse.getUserId();
        if (userId != null && !userId.isBlank()) {
            downstream = downstream.contextWrite(ctx ->
                    ctx.put(ReactiveOrganizationContext.USER_ID_KEY, userId));
        }
        return downstream;
    }

    private Mono<Void> refuser(ServerWebExchange exchange, HttpStatus statut, String message) {
        byte[] corps;
        try {
            corps = objectMapper.writeValueAsBytes(ApiResponseWrapper.error(message, statut.value()));
        } catch (JsonProcessingException e) {
            corps = new byte[0];
        }
        var reponse = exchange.getResponse();
        reponse.setStatusCode(statut);
        reponse.getHeaders().setContentType(MediaType.APPLICATION_JSON);
        return reponse.writeWith(Mono.just(reponse.bufferFactory().wrap(corps)));
    }

    private UUID parseUuid(String value) {
        if (value == null || value.isEmpty()) {
            return null;
        }
        try {
            return UUID.fromString(value);
        } catch (IllegalArgumentException e) {
            log.warn("JWT carries a non-UUID tenant id: {}", value);
            return null;
        }
    }

    private String extractToken(ServerWebExchange exchange) {
        String bearerToken = exchange.getRequest().getHeaders().getFirst("Authorization");
        if (bearerToken != null && bearerToken.startsWith("Bearer ")) {
            return bearerToken.substring(7);
        }
        // EventSource (SSE) cannot send custom headers — token is passed as query param
        String queryToken = exchange.getRequest().getQueryParams().getFirst("token");
        if (queryToken != null && !queryToken.isBlank()) {
            return queryToken.trim();
        }
        return null;
    }

    private UsernamePasswordAuthenticationToken createAuthentication(AuthValidationResponse authResponse,
            UUID organisation, UUID agence) {
        // Seuls les rôles donnés dans l'espace demandé comptent : voir PorteeRoles.
        List<SimpleGrantedAuthority> authorities = PorteeRoles
                .autorites(authResponse.getRoles(), organisation, agence).stream()
                .map(SimpleGrantedAuthority::new)
                .toList();
        return new UsernamePasswordAuthenticationToken(authResponse.getUserId(), null, authorities);
    }
}
