package com.yowyob.erp.config.auth;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.List;

import org.junit.jupiter.api.Test;
import org.springframework.http.HttpMethod;

import com.yowyob.erp.config.auth.AccountingAccessRules.Niveau;

/** Matrice des droits appliquée par le serveur (cf. document « Rôles et droits »). */
class AccountingAccessRulesTest {

    private static final List<String> AIDE = List.of("ROLE_AIDE_COMPTABLE");
    private static final List<String> COMPTABLE = List.of("ROLE_COMPTABLE");
    private static final List<String> RESPONSABLE = List.of("ROLE_RESPONSABLE_COMPTABLE");
    private static final List<String> PROPRIETAIRE = List.of("ROLE_OWNER", "ROLE_ORGANIZATION_ADMIN");

    private static Niveau niveau(HttpMethod m, String chemin) {
        return AccountingAccessRules.niveauRequis(m, chemin);
    }

    @Test
    void lectureOuverteATousLesRolesComptablesEtFermeeAuProprietaireSansRole() {
        Niveau n = niveau(HttpMethod.GET, "/api/accounting/comptes");
        assertEquals(Niveau.LECTURE, n);
        assertTrue(n.autorise(AIDE));
        assertFalse(n.autorise(PROPRIETAIRE));
        assertFalse(n.autorise(List.of()));
    }

    @Test
    void uneEcritureSansRegleParticuliereExigeAuMoinsComptable() {
        Niveau n = niveau(HttpMethod.POST, "/api/accounting/comptes");
        assertEquals(Niveau.GESTION, n);
        assertFalse(n.autorise(AIDE));
        assertTrue(n.autorise(COMPTABLE));
        assertTrue(n.autorise(RESPONSABLE));
        // Une route inconnue (ajoutée plus tard) est protégée par défaut.
        assertEquals(Niveau.GESTION, niveau(HttpMethod.POST, "/api/accounting/nouvelle-route/42"));
        assertEquals(Niveau.LECTURE, niveau(HttpMethod.GET, "/api/accounting/nouvelle-route/42"));
    }

    @Test
    void laideComptableSaisitDesPiecesMaisNeLesValidePas() {
        assertEquals(Niveau.SAISIE, niveau(HttpMethod.POST, "/api/accounting/ecritures"));
        assertEquals(Niveau.SAISIE, niveau(HttpMethod.PUT, "/api/accounting/ecritures/e1"));
        assertEquals(Niveau.SAISIE, niveau(HttpMethod.DELETE, "/api/accounting/ecritures/e1"));
        assertEquals(Niveau.GESTION, niveau(HttpMethod.POST, "/api/accounting/ecritures/e1/validate"));
        assertEquals(Niveau.GESTION, niveau(HttpMethod.POST, "/api/accounting/ecritures/generate"));
        assertEquals(Niveau.GESTION, niveau(HttpMethod.PATCH, "/api/accounting/ecritures/e1/cancel"));

        assertEquals(Niveau.SAISIE, niveau(HttpMethod.POST, "/api/accounting/brouillards/upload"));
        assertEquals(Niveau.SAISIE, niveau(HttpMethod.PUT, "/api/accounting/brouillards/b1"));
        assertEquals(Niveau.GESTION, niveau(HttpMethod.POST, "/api/accounting/brouillards/b1/validate"));
        assertEquals(Niveau.GESTION, niveau(HttpMethod.POST, "/api/accounting/brouillards/b1/reject"));
    }

    @Test
    void immobilisationsEtAnalytique() {
        assertEquals(Niveau.SAISIE, niveau(HttpMethod.POST, "/api/accounting/immobilisations"));
        assertEquals(Niveau.GESTION, niveau(HttpMethod.PUT, "/api/accounting/immobilisations/i1"));
        assertEquals(Niveau.GESTION, niveau(HttpMethod.POST, "/api/accounting/immobilisations/i1/cession"));

        assertEquals(Niveau.SAISIE, niveau(HttpMethod.POST, "/api/accounting/analytique/charges"));
        assertEquals(Niveau.SAISIE, niveau(HttpMethod.PUT, "/api/accounting/analytique/charges/c1"));
        assertEquals(Niveau.GESTION, niveau(HttpMethod.DELETE, "/api/accounting/analytique/charges/c1"));
        assertEquals(Niveau.SAISIE, niveau(HttpMethod.PUT, "/api/accounting/analytique/ecritures/a1"));
        assertEquals(Niveau.GESTION, niveau(HttpMethod.POST, "/api/accounting/analytique/ecritures/a1/valider"));
        assertEquals(Niveau.GESTION, niveau(HttpMethod.POST, "/api/accounting/analytique/journaux"));
        assertEquals(Niveau.SUPERVISION, niveau(HttpMethod.PUT, "/api/accounting/analytique/config"));
        assertEquals(Niveau.SUPERVISION, niveau(HttpMethod.POST, "/api/accounting/analytique/periodes"));
    }

    @Test
    void leResponsableSeulClotureVerrouilleEtParametre() {
        for (String[] r : new String[][] {
                { "PUT", "/api/accounting/periodes/p1/close" },
                { "POST", "/api/accounting/exercices/x1/close" },
                { "POST", "/api/comptable/cloture/mensuelle/p1" },
                { "PUT", "/api/accounting/settings" },
                { "POST", "/api/accounting/setup" },
                { "POST", "/api/accounting/currencies" },
                { "PUT", "/api/accounting/budgets/b1/validate" },
                { "POST", "/api/accounting/plan-comptable/import" } }) {
            Niveau n = niveau(HttpMethod.valueOf(r[0]), r[1]);
            assertEquals(Niveau.SUPERVISION, n, r[0] + " " + r[1]);
            assertFalse(n.autorise(COMPTABLE), r[1]);
            assertTrue(n.autorise(RESPONSABLE), r[1]);
            assertFalse(n.autorise(PROPRIETAIRE), r[1]);
        }
        // Les lectures correspondantes restent ouvertes (formulaires de saisie).
        assertEquals(Niveau.LECTURE, niveau(HttpMethod.GET, "/api/accounting/currencies"));
        assertEquals(Niveau.LECTURE, niveau(HttpMethod.GET, "/api/accounting/periodes"));
        assertEquals(Niveau.GESTION, niveau(HttpMethod.POST, "/api/accounting/plan-comptable"));
    }

    @Test
    void salairesEtDeclarationsFiscalesReservesAuComptable() {
        for (String chemin : List.of("/api/accounting/paie", "/api/accounting/paie/1",
                "/api/accounting/tax-declarations", "/api/accounting/tax-declarations/type/TVA")) {
            Niveau n = niveau(HttpMethod.GET, chemin);
            assertEquals(Niveau.GESTION, n, chemin);
            assertFalse(n.autorise(AIDE), chemin);
        }
        assertEquals(Niveau.LECTURE, niveau(HttpMethod.GET, "/api/accounting/bank-statements"));
        assertEquals(Niveau.LECTURE, niveau(HttpMethod.GET, "/api/accounting/immobilisations"));
    }

    @Test
    void journalDAuditReserveAuComptable() {
        Niveau n = niveau(HttpMethod.GET, "/api/accounting/audit/logs");
        assertEquals(Niveau.GESTION, n);
        assertFalse(n.autorise(AIDE));
    }

    @Test
    void operationsTechniquesReserveesAlAdministrateurDeLaPlateforme() {
        for (String[] r : new String[][] {
                { "POST", "/api/comptable/sync/elasticsearch" },
                { "GET", "/api/comptable/sync/status" },
                { "DELETE", "/api/debug/redis/clear/cle" },
                { "GET", "/api/debug/organization/info" } }) {
            Niveau n = niveau(HttpMethod.valueOf(r[0]), r[1]);
            assertEquals(Niveau.TECHNIQUE, n, r[1]);
            assertFalse(n.autorise(RESPONSABLE), r[1]);
            assertFalse(n.autorise(PROPRIETAIRE), r[1]);
            assertTrue(n.autorise(List.of("ROLE_ADMIN")), r[1]);
        }
    }

    @Test
    void integrationsDesAutresApplications() {
        assertEquals(Niveau.INTEGRATION, niveau(HttpMethod.POST, "/api/v1/accounting/cash-movements"));
        assertEquals(Niveau.INTEGRATION, niveau(HttpMethod.POST, "/api/accounting/invoices/sale"));
        assertEquals(Niveau.SAISIE, niveau(HttpMethod.POST, "/api/accounting/invoices/upload"));
        assertEquals(Niveau.GESTION, niveau(HttpMethod.POST, "/api/accounting/invoices/upload/comptabiliser"));
    }

    @Test
    void horsDesZonesComptables() {
        assertNull(niveau(HttpMethod.GET, "/api/auth/sso/config"));
        assertNull(niveau(HttpMethod.GET, "/api/legal-documents/cgu"));
    }
}
