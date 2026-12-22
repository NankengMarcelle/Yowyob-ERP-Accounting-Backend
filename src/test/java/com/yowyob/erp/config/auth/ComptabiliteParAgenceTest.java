package com.yowyob.erp.config.auth;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import java.util.ArrayList;
import java.util.List;
import java.util.UUID;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.yowyob.erp.config.organization.ReactiveOrganizationContext;
import org.junit.jupiter.api.Test;
import org.springframework.http.HttpMethod;
import org.springframework.http.HttpStatus;
import org.springframework.mock.http.server.reactive.MockServerHttpRequest;
import org.springframework.mock.web.server.MockServerWebExchange;
import org.springframework.security.core.GrantedAuthority;
import org.springframework.security.core.context.ReactiveSecurityContextHolder;
import reactor.core.publisher.Mono;
import reactor.util.context.Context;

/** Un rôle comptable ne vaut que dans l'espace où il a été donné, et une agence reste dans son organisation. */
class ComptabiliteParAgenceTest {

    private static final UUID ORG = UUID.randomUUID();
    private static final UUID AUTRE_ORG = UUID.randomUUID();
    private static final UUID AGENCE = UUID.randomUUID();
    private static final UUID AUTRE_AGENCE = UUID.randomUUID();

    private static List<String> roles(UUID org, UUID agence, String... permissions) {
        return PorteeRoles.autorites(permissions, org, agence);
    }

    @Test
    void unRoleDOrganisationNeVautQueDansCetteOrganisation() {
        String role = "ROLE_COMPTABLE#ORGANIZATION:" + ORG;
        assertEquals(List.of("ROLE_COMPTABLE"), roles(ORG, null, role));
        assertTrue(roles(AUTRE_ORG, null, role).isEmpty());
        assertTrue(roles(ORG, AGENCE, role).isEmpty());
        assertTrue(roles(null, null, role).isEmpty());
    }

    @Test
    void unRoleDAgenceNOuvreNiLeRecapitulatifNiUneAutreAgence() {
        String role = "ROLE_RESPONSABLE_COMPTABLE#AGENCY:" + AGENCE;
        assertEquals(List.of("ROLE_RESPONSABLE_COMPTABLE"), roles(ORG, AGENCE, role));
        assertTrue(roles(ORG, null, role).isEmpty());
        assertTrue(roles(ORG, AUTRE_AGENCE, role).isEmpty());
    }

    @Test
    void unRoleComptableDeToutLEspaceClientNOuvreRien() {
        assertTrue(roles(ORG, null, "ROLE_COMPTABLE", "ROLE_COMPTABLE#TENANT", "COMPTABLE", "comptable#SYSTEM").isEmpty());
        assertEquals(List.of("ROLE_ADMIN"), roles(ORG, null, "ROLE_ADMIN", "ROLE_ADMIN#SYSTEM"));
        assertTrue(roles(ORG, null, "ROLE_ADMIN#ORGANIZATION:" + AUTRE_ORG, "ROLE_ADMIN#INCONNU").isEmpty());
    }

    @Test
    void laStructureCommuneSeModifieDansLEspaceDeLOrganisation() {
        assertTrue(AccountingAccessRules.reserveeAOrganisation(HttpMethod.POST, "/api/accounting/exercices"));
        assertTrue(AccountingAccessRules.reserveeAOrganisation(HttpMethod.PUT, "/api/accounting/periodes/p1/close"));
        assertTrue(AccountingAccessRules.reserveeAOrganisation(HttpMethod.POST, "/api/accounting/setup/packs"));
        assertTrue(AccountingAccessRules.reserveeAOrganisation(HttpMethod.DELETE, "/api/accounting/comptes/c1"));
        assertTrue(AccountingAccessRules.reserveeAOrganisation(HttpMethod.PUT, "/api/accounting/journals/j1"));
        assertFalse(AccountingAccessRules.reserveeAOrganisation(HttpMethod.POST, "/api/accounting/comptes"));
        assertFalse(AccountingAccessRules.reserveeAOrganisation(HttpMethod.GET, "/api/accounting/exercices"));
        assertFalse(AccountingAccessRules.reserveeAOrganisation(HttpMethod.PUT, "/api/accounting/ecritures/e1"));
        assertFalse(AccountingAccessRules.reserveeAOrganisation(HttpMethod.POST, "/api/accounting/budgets"));
    }

    @Test
    void lAgenceEstCherchéeDansSonOrganisationSeulement() throws Exception {
        var reponse = new ObjectMapper().readTree("""
                {"success":true,"data":{"contexts":[
                  {"organizationId":"%s","agencies":[{"agencyId":"%s","name":"Centre"}]},
                  {"organizationId":"%s","agencies":[{"agencyId":"%s"}]},
                  {"organizationId":null,"agencies":[]}]}}
                """.formatted(ORG, AGENCE, AUTRE_ORG, AUTRE_AGENCE));
        assertTrue(AgenceDirectory.contient(reponse, AGENCE, ORG));
        assertFalse(AgenceDirectory.contient(reponse, AUTRE_AGENCE, ORG));
        assertFalse(AgenceDirectory.contient(new ObjectMapper().readTree("{}"), AGENCE, ORG));
    }

    // ── Filtre complet ──

    private final List<String> autoritesVues = new ArrayList<>();

    private int appeler(HttpMethod methode, String chemin, UUID agence, Mono<Boolean> kernel) {
        AuthService auth = mock(AuthService.class);
        when(auth.validateToken("jeton")).thenReturn(Mono.just(AuthValidationResponse.builder().valid(true)
                .userId("u1").tenantId("").roles(new String[] { "ROLE_COMPTABLE#AGENCY:" + AGENCE }).build()));
        AgenceDirectory agences = mock(AgenceDirectory.class);
        when(agences.appartient(any(), any(), any())).thenReturn(kernel);
        var filtre = new JwtAuthenticationFilter(auth, agences, new ObjectMapper().findAndRegisterModules());

        var exchange = MockServerWebExchange.from(MockServerHttpRequest.method(methode, chemin)
                .header("Authorization", "Bearer jeton"));
        autoritesVues.clear();
        Context contexte = Context.of(ReactiveOrganizationContext.ORGANIZATION_ID_KEY, ORG);
        filtre.filter(exchange, ex -> ReactiveSecurityContextHolder.getContext()
                .doOnNext(c -> c.getAuthentication().getAuthorities().stream()
                        .map(GrantedAuthority::getAuthority).forEach(autoritesVues::add))
                .then(Mono.fromRunnable(() -> ex.getResponse().setStatusCode(HttpStatus.OK))))
                .contextWrite(agence == null ? contexte
                        : contexte.put(ReactiveOrganizationContext.AGENCY_ID_KEY, agence))
                .block();
        return exchange.getResponse().getStatusCode().value();
    }

    @Test
    void lAgenceDeLaPersonneSOuvreAvecSonRole() {
        assertEquals(200, appeler(HttpMethod.GET, "/api/accounting/ecritures", AGENCE, Mono.just(true)));
        assertEquals(List.of("ROLE_COMPTABLE"), autoritesVues);
    }

    @Test
    void sansAgenceLeRoleDAgenceNeDonneRien() {
        assertEquals(200, appeler(HttpMethod.GET, "/api/accounting/ecritures", null, Mono.just(false)));
        assertTrue(autoritesVues.isEmpty());
    }

    @Test
    void uneAgenceDUneAutreOrganisationEstRefusee() {
        assertEquals(403, appeler(HttpMethod.POST, "/api/v1/accounting/cash-movements", AUTRE_AGENCE, Mono.just(false)));
    }

    @Test
    void sansReponseDuKernelLAccesEstRefuse() {
        assertEquals(503, appeler(HttpMethod.GET, "/api/accounting/ecritures", AGENCE,
                Mono.error(new IllegalStateException("injoignable"))));
    }

    @Test
    void uneAgenceNeCloturePasLesPeriodesCommunes() {
        assertEquals(403, appeler(HttpMethod.PUT, "/api/accounting/periodes/p1/close", AGENCE, Mono.just(true)));
    }

    @Test
    void leRelaisVersLeKernelNEstPasBloque() {
        assertEquals(200, appeler(HttpMethod.GET, "/api/kernel/organizations", AUTRE_AGENCE, Mono.just(false)));
    }
}
