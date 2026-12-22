package com.yowyob.erp.config.auth;

import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.List;

import org.springframework.http.HttpMethod;
import org.springframework.http.server.PathContainer;
import org.springframework.security.config.web.server.ServerHttpSecurity;
import org.springframework.web.util.pattern.PathPattern;
import org.springframework.web.util.pattern.PathPatternParser;

/**
 * Matrice des droits comptables, appliquée par le serveur à CHAQUE requête.
 *
 * <p>Source fonctionnelle : la matrice de l'interface ({@code src/lib/auth/roles.ts} du front)
 * et le document « Rôles et droits dans KSM Accounting ». Seuls trois codes de rôle du Kernel
 * ouvrent la comptabilité : {@code AIDE_COMPTABLE}, {@code COMPTABLE} et
 * {@code RESPONSABLE_COMPTABLE}. Le propriétaire ou l'administrateur d'organisation
 * (OWNER, ORGANIZATION_ADMIN) n'a aucun accès automatique : il lui faut l'un de ces rôles.</p>
 *
 * <p>Fonctionnement : les règles sont lues dans l'ordre, la première qui correspond (méthode
 * HTTP + chemin) fixe le niveau exigé. Sans règle particulière, une lecture (GET) exige un
 * rôle comptable quelconque et une écriture exige au moins COMPTABLE : une route ajoutée plus
 * tard est donc protégée par défaut. Les {@code @PreAuthorize} existants restent appliqués en
 * plus.</p>
 */
public final class AccountingAccessRules {

    private AccountingAccessRules() {
    }

    /** Niveaux de droit, du plus large au plus restreint. */
    public enum Niveau {
        /** Consulter : tous les rôles comptables. */
        LECTURE("AIDE_COMPTABLE", "COMPTABLE", "RESPONSABLE_COMPTABLE"),
        /** Saisir (brouillons, créations courantes) : tous les rôles comptables, aide-comptable compris. */
        SAISIE("AIDE_COMPTABLE", "COMPTABLE", "RESPONSABLE_COMPTABLE"),
        /** Gérer et valider : comptable et responsable. */
        GESTION("COMPTABLE", "RESPONSABLE_COMPTABLE"),
        /** Superviser (clôtures, périodes, paramètres, structure) : responsable comptable. */
        SUPERVISION("RESPONSABLE_COMPTABLE"),
        /** Opérations techniques (cache, index de recherche, débogage) : administrateur de la plateforme. */
        TECHNIQUE("ADMIN"),
        /**
         * Points d'entrée appelés par d'autres applications Yowyob (caisse, facturation, stock) :
         * une session valide suffit, le contrôle métier est fait par l'application appelante.
         */
        INTEGRATION();

        private final String[] roles;

        Niveau(String... roles) {
            this.roles = roles;
        }

        public String[] roles() {
            return roles.clone();
        }

        /** {@code autorites} : autorités Spring, préfixées {@code ROLE_}. */
        public boolean autorise(Collection<String> autorites) {
            if (this == INTEGRATION) {
                return true;
            }
            for (String role : roles) {
                if (autorites.contains("ROLE_" + role)) {
                    return true;
                }
            }
            return false;
        }
    }

    /** Une règle : méthode HTTP ({@code null} = toutes), motif de chemin (syntaxe Spring), niveau. */
    public record Regle(HttpMethod methode, String motif, Niveau niveau) {
    }

    /** Zones comptables couvertes par les niveaux par défaut. */
    static final String[] ZONES = { "/api/accounting/**", "/api/comptable/**", "/api/v1/accounting/**" };

    private static final String A = "/api/accounting";
    private static final HttpMethod[] ECRITURES = { HttpMethod.POST, HttpMethod.PUT, HttpMethod.PATCH, HttpMethod.DELETE };

    /** Opérations analytiques courantes : l'aide-comptable crée et modifie, le comptable supprime. */
    private static final String[] OPERATIONS_ANALYTIQUES = { "charges", "charges-ventilees", "repartitions",
            "couts-produits", "fiches-cout-standard", "methodes-calcul-cout", "prix-cessions",
            "regles-incorporation", "regles-valorisation-stock", "unites-oeuvre" };

    private static final List<Regle> REGLES;

    static {
        List<Regle> r = new ArrayList<>();

        // ── Technique : administrateur de la plateforme uniquement ──
        tout(r, "/api/comptable/sync/**", Niveau.TECHNIQUE);
        tout(r, "/api/debug/**", Niveau.TECHNIQUE);

        // ── Intégrations appelées par les autres applications ──
        r.add(new Regle(HttpMethod.POST, "/api/v1/accounting/cash-movements", Niveau.INTEGRATION));
        r.add(new Regle(HttpMethod.POST, A + "/invoices/purchase", Niveau.INTEGRATION));
        r.add(new Regle(HttpMethod.POST, A + "/invoices/sale", Niveau.INTEGRATION));
        r.add(new Regle(HttpMethod.POST, "/api/comptable/stock/mouvement", Niveau.INTEGRATION));

        // ── Supervision : responsable comptable ──
        ecrire(r, A + "/settings/**", Niveau.SUPERVISION);
        ecrire(r, A + "/setup/**", Niveau.SUPERVISION);
        ecrire(r, A + "/subscriptions/**", Niveau.SUPERVISION);
        ecrire(r, "/api/comptable/cloture/**", Niveau.SUPERVISION);
        ecrire(r, A + "/exercices/**", Niveau.SUPERVISION);
        ecrire(r, A + "/periodes/**", Niveau.SUPERVISION);
        ecrire(r, A + "/currencies/**", Niveau.SUPERVISION);
        r.add(new Regle(HttpMethod.PUT, A + "/budgets/*/validate", Niveau.SUPERVISION));
        r.add(new Regle(HttpMethod.PUT, A + "/budgets/*/activate", Niveau.SUPERVISION));
        r.add(new Regle(HttpMethod.PUT, A + "/budgets/*/deactivate", Niveau.SUPERVISION));
        ecrire(r, A + "/analytique/periodes/**", Niveau.SUPERVISION);
        ecrire(r, A + "/analytique/config/**", Niveau.SUPERVISION);
        r.add(new Regle(HttpMethod.POST, A + "/plan-comptable/admin/**", Niveau.SUPERVISION));
        r.add(new Regle(HttpMethod.POST, A + "/plan-comptable/import", Niveau.SUPERVISION));
        // Organisations et agences : gérées par le Kernel ; les copies locales ne changent que par le responsable.
        ecrire(r, A + "/organizations/**", Niveau.SUPERVISION);
        ecrire(r, A + "/agences/**", Niveau.SUPERVISION);

        // ── Lectures réservées : audit, salaires et déclarations fiscales (comptable et responsable) ──
        r.add(new Regle(HttpMethod.GET, A + "/audit/**", Niveau.GESTION));
        r.add(new Regle(HttpMethod.GET, A + "/paie/**", Niveau.GESTION));
        r.add(new Regle(HttpMethod.GET, A + "/tax-declarations/**", Niveau.GESTION));

        // ── Saisie : ouverte à l'aide-comptable ──
        // Pièces comptables : créer, modifier et supprimer un brouillon ; la validation reste au comptable.
        r.add(new Regle(HttpMethod.POST, A + "/ecritures", Niveau.SAISIE));
        r.add(new Regle(HttpMethod.PUT, A + "/ecritures/*", Niveau.SAISIE));
        r.add(new Regle(HttpMethod.DELETE, A + "/ecritures/*", Niveau.SAISIE));
        // Brouillards (saisie semi-automatique)
        r.add(new Regle(HttpMethod.POST, A + "/brouillards/upload", Niveau.SAISIE));
        r.add(new Regle(HttpMethod.PUT, A + "/brouillards/*", Niveau.SAISIE));
        r.add(new Regle(HttpMethod.DELETE, A + "/brouillards/*", Niveau.SAISIE));
        // Immobilisations : création seulement
        r.add(new Regle(HttpMethod.POST, A + "/immobilisations", Niveau.SAISIE));
        // Axes et comptes analytiques : créer, modifier
        r.add(new Regle(HttpMethod.POST, A + "/analytics", Niveau.SAISIE));
        r.add(new Regle(HttpMethod.PUT, A + "/analytics/*", Niveau.SAISIE));
        r.add(new Regle(HttpMethod.POST, A + "/analytics/comptes", Niveau.SAISIE));
        r.add(new Regle(HttpMethod.PUT, A + "/analytics/comptes/*", Niveau.SAISIE));
        // Écritures analytiques : créer, modifier (valider, rejeter, supprimer : comptable)
        r.add(new Regle(HttpMethod.POST, A + "/analytique/ecritures", Niveau.SAISIE));
        r.add(new Regle(HttpMethod.PUT, A + "/analytique/ecritures/*", Niveau.SAISIE));
        // Opérations analytiques courantes : créer, modifier
        for (String op : OPERATIONS_ANALYTIQUES) {
            r.add(new Regle(HttpMethod.POST, A + "/analytique/" + op, Niveau.SAISIE));
            r.add(new Regle(HttpMethod.PUT, A + "/analytique/" + op + "/*", Niveau.SAISIE));
        }
        // Pièces jointes, factures déposées pour brouillon, notifications, envoi hors ligne
        r.add(new Regle(HttpMethod.POST, A + "/attachments/upload", Niveau.SAISIE));
        r.add(new Regle(HttpMethod.POST, A + "/invoices/upload", Niveau.SAISIE));
        r.add(new Regle(HttpMethod.POST, A + "/notifications/*/read", Niveau.SAISIE));
        r.add(new Regle(HttpMethod.POST, A + "/sync/push", Niveau.SAISIE));

        REGLES = Collections.unmodifiableList(r);
    }

    private static void tout(List<Regle> r, String motif, Niveau niveau) {
        r.add(new Regle(null, motif, niveau));
    }

    private static void ecrire(List<Regle> r, String motif, Niveau niveau) {
        for (HttpMethod m : ECRITURES) {
            r.add(new Regle(m, motif, niveau));
        }
    }

    public static List<Regle> regles() {
        return REGLES;
    }

    /**
     * Branche la matrice dans la chaîne de sécurité. À appeler après les routes publiques et
     * avant la règle générale {@code /api/**}.
     */
    public static void appliquer(ServerHttpSecurity.AuthorizeExchangeSpec echanges) {
        for (Regle regle : REGLES) {
            accorder(regle.methode() == null
                    ? echanges.pathMatchers(regle.motif())
                    : echanges.pathMatchers(regle.methode(), regle.motif()), regle.niveau());
        }
        accorder(echanges.pathMatchers(HttpMethod.GET, ZONES), Niveau.LECTURE);
        accorder(echanges.pathMatchers(HttpMethod.HEAD, ZONES), Niveau.LECTURE);
        accorder(echanges.pathMatchers(ZONES), Niveau.GESTION);
    }

    private static void accorder(ServerHttpSecurity.AuthorizeExchangeSpec.Access acces, Niveau niveau) {
        if (niveau == Niveau.INTEGRATION) {
            acces.authenticated();
        } else {
            acces.hasAnyRole(niveau.roles());
        }
    }

    // ── Lecture de la matrice hors chaîne de sécurité (tests, documentation) ──

    private static final PathPatternParser PARSEUR = PathPatternParser.defaultInstance;

    /**
     * Niveau exigé pour une requête, selon les mêmes règles et le même ordre que la chaîne de
     * sécurité ; {@code null} hors des zones comptables.
     */
    public static Niveau niveauRequis(HttpMethod methode, String chemin) {
        PathContainer path = PathContainer.parsePath(chemin);
        for (Regle regle : REGLES) {
            if ((regle.methode() == null || regle.methode().equals(methode)) && motif(regle.motif()).matches(path)) {
                return regle.niveau();
            }
        }
        for (String zone : ZONES) {
            if (motif(zone).matches(path)) {
                return HttpMethod.GET.equals(methode) || HttpMethod.HEAD.equals(methode)
                        ? Niveau.LECTURE : Niveau.GESTION;
            }
        }
        return null;
    }

    // ── Structure commune : modifiable seulement dans l'espace de l'organisation ──

    /** Réglages, exercices, périodes et clôtures : communs à toutes les agences. */
    private static final String[] COMMUN = { A + "/settings/**", A + "/setup/**", A + "/subscriptions/**",
            "/api/comptable/cloture/**", A + "/exercices/**", A + "/periodes/**", A + "/currencies/**",
            A + "/analytique/periodes/**", A + "/analytique/config/**", A + "/plan-comptable/admin/**",
            A + "/plan-comptable/import", A + "/organizations/**", A + "/agences/**" };

    /** Une agence peut y ajouter un élément, mais pas modifier ni supprimer ceux que toutes partagent. */
    private static final String[] COMMUN_AJOUT_PERMIS = { A + "/plan-comptable/**", A + "/comptes/**",
            A + "/journals/**", A + "/taxes/**", A + "/operations/**", A + "/exchange-rates/**", A + "/analytics/**",
            A + "/analytique/journaux/**", A + "/analytique/unites-oeuvre/**", A + "/analytique/repartitions/**",
            A + "/analytique/fiches-cout-standard/**", A + "/analytique/methodes-calcul-cout/**",
            A + "/analytique/prix-cessions/**", A + "/analytique/regles-incorporation/**",
            A + "/analytique/regles-valorisation-stock/**" };

    /**
     * {@code true} si cette requête modifie un élément commun à toutes les agences : elle est alors
     * refusée dans l'espace d'une agence, quel que soit le rôle.
     */
    public static boolean reserveeAOrganisation(HttpMethod methode, String chemin) {
        if (HttpMethod.GET.equals(methode) || HttpMethod.HEAD.equals(methode) || HttpMethod.OPTIONS.equals(methode)) {
            return false;
        }
        PathContainer path = PathContainer.parsePath(chemin);
        for (String motif : COMMUN) {
            if (motif(motif).matches(path)) {
                return true;
            }
        }
        if (!HttpMethod.POST.equals(methode)) {
            for (String motif : COMMUN_AJOUT_PERMIS) {
                if (motif(motif).matches(path)) {
                    return true;
                }
            }
        }
        return false;
    }

    private static PathPattern motif(String motif) {
        return PARSEUR.parse(motif);
    }
}
