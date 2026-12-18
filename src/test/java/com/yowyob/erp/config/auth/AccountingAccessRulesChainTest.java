package com.yowyob.erp.config.auth;

import static org.junit.jupiter.api.Assertions.assertEquals;

import java.util.Arrays;
import java.util.List;

import org.junit.jupiter.api.Test;
import org.springframework.http.HttpMethod;
import org.springframework.http.HttpStatus;
import org.springframework.mock.http.server.reactive.MockServerHttpRequest;
import org.springframework.mock.web.server.MockServerWebExchange;
import org.springframework.security.authentication.UsernamePasswordAuthenticationToken;
import org.springframework.security.config.web.server.SecurityWebFiltersOrder;
import org.springframework.security.config.web.server.ServerHttpSecurity;
import org.springframework.security.core.authority.SimpleGrantedAuthority;
import org.springframework.security.core.context.ReactiveSecurityContextHolder;
import org.springframework.security.web.server.SecurityWebFilterChain;
import org.springframework.security.web.server.WebFilterChainProxy;
import org.springframework.security.web.server.authentication.HttpStatusServerEntryPoint;
import org.springframework.security.web.server.context.NoOpServerSecurityContextRepository;

import reactor.core.publisher.Mono;

/**
 * Vérifie la matrice dans une vraie chaîne Spring Security : ordre des règles, 401 sans
 * session, 403 quand le rôle ne suffit pas. Les rôles sont passés par l'en-tête de test
 * {@code X-Roles}, à la place du jeton.
 */
class AccountingAccessRulesChainTest {

    private static final WebFilterChainProxy PROXY = new WebFilterChainProxy(chaine());

    private static SecurityWebFilterChain chaine() {
        ServerHttpSecurity http = ServerHttpSecurity.http();
        return http
                .csrf(ServerHttpSecurity.CsrfSpec::disable)
                .securityContextRepository(NoOpServerSecurityContextRepository.getInstance())
                .exceptionHandling(spec -> spec.authenticationEntryPoint(
                        new HttpStatusServerEntryPoint(HttpStatus.UNAUTHORIZED)))
                .authorizeExchange(echanges -> {
                    AccountingAccessRules.appliquer(echanges);
                    echanges.anyExchange().permitAll();
                })
                // Remplace le filtre JWT : authentifie avec les rôles de l'en-tête X-Roles.
                .addFilterAt((exchange, suite) -> {
                    String roles = exchange.getRequest().getHeaders().getFirst("X-Roles");
                    if (roles == null) {
                        return suite.filter(exchange);
                    }
                    List<SimpleGrantedAuthority> autorites = Arrays.stream(roles.split(","))
                            .filter(r -> !r.isBlank())
                            .map(r -> new SimpleGrantedAuthority("ROLE_" + r.trim()))
                            .toList();
                    return suite.filter(exchange).contextWrite(ReactiveSecurityContextHolder.withAuthentication(
                            new UsernamePasswordAuthenticationToken("utilisateur", null, autorites)));
                }, SecurityWebFiltersOrder.AUTHENTICATION)
                .build();
    }

    private static int statut(HttpMethod methode, String chemin, String roles) {
        MockServerHttpRequest.BaseBuilder<?> requete = MockServerHttpRequest.method(methode, chemin);
        if (roles != null) {
            requete.header("X-Roles", roles);
        }
        MockServerWebExchange exchange = MockServerWebExchange.from(requete);
        PROXY.filter(exchange, ex -> {
            ex.getResponse().setStatusCode(HttpStatus.OK);
            return Mono.empty();
        }).block();
        return exchange.getResponse().getStatusCode().value();
    }

    @Test
    void sansSessionLaComptabiliteRepond401() {
        assertEquals(401, statut(HttpMethod.GET, "/api/accounting/comptes", null));
        assertEquals(401, statut(HttpMethod.POST, "/api/v1/accounting/cash-movements", null));
    }

    @Test
    void leProprietaireSansRoleComptableEstRefuse() {
        assertEquals(403, statut(HttpMethod.GET, "/api/accounting/comptes", "OWNER,ORGANIZATION_ADMIN"));
        assertEquals(403, statut(HttpMethod.PUT, "/api/accounting/settings", "OWNER"));
        assertEquals(200, statut(HttpMethod.GET, "/api/accounting/comptes", "OWNER,RESPONSABLE_COMPTABLE"));
    }

    @Test
    void aideComptable() {
        assertEquals(200, statut(HttpMethod.GET, "/api/accounting/comptes", "AIDE_COMPTABLE"));
        assertEquals(200, statut(HttpMethod.POST, "/api/accounting/ecritures", "AIDE_COMPTABLE"));
        assertEquals(403, statut(HttpMethod.POST, "/api/accounting/ecritures/e1/validate", "AIDE_COMPTABLE"));
        assertEquals(403, statut(HttpMethod.POST, "/api/accounting/comptes", "AIDE_COMPTABLE"));
        assertEquals(403, statut(HttpMethod.GET, "/api/accounting/audit/logs", "AIDE_COMPTABLE"));
    }

    @Test
    void comptable() {
        assertEquals(200, statut(HttpMethod.POST, "/api/accounting/ecritures/e1/validate", "COMPTABLE"));
        assertEquals(200, statut(HttpMethod.POST, "/api/accounting/comptes", "COMPTABLE"));
        assertEquals(403, statut(HttpMethod.PUT, "/api/accounting/periodes/p1/close", "COMPTABLE"));
        assertEquals(403, statut(HttpMethod.POST, "/api/comptable/cloture/annuelle/x1", "COMPTABLE"));
    }

    @Test
    void responsableComptable() {
        assertEquals(200, statut(HttpMethod.PUT, "/api/accounting/periodes/p1/close", "RESPONSABLE_COMPTABLE"));
        assertEquals(200, statut(HttpMethod.PUT, "/api/accounting/settings", "RESPONSABLE_COMPTABLE"));
        // Les opérations techniques ne sont pas comptables.
        assertEquals(403, statut(HttpMethod.POST, "/api/comptable/sync/elasticsearch", "RESPONSABLE_COMPTABLE"));
        assertEquals(403, statut(HttpMethod.GET, "/api/debug/organization/info", "RESPONSABLE_COMPTABLE"));
    }

    @Test
    void administrateurDeLaPlateformeEtIntegrations() {
        assertEquals(200, statut(HttpMethod.POST, "/api/comptable/sync/elasticsearch", "ADMIN"));
        assertEquals(403, statut(HttpMethod.GET, "/api/accounting/comptes", "ADMIN"));
        // Une autre application Yowyob, avec une session valide sans rôle comptable.
        assertEquals(200, statut(HttpMethod.POST, "/api/v1/accounting/cash-movements", "CASHIER"));
    }
}
