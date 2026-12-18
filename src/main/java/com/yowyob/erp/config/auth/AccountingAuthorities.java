package com.yowyob.erp.config.auth;

/**
 * Expressions SpEL réutilisables pour {@code @PreAuthorize} sur les endpoints comptables.
 *
 * <p>Source unique de vérité, alignée sur la matrice de rôles du frontend
 * ({@code FRONTEND/src/lib/auth/roles.ts}) et la spécification fonctionnelle :</p>
 * <ul>
 *   <li><b>AIDE_COMPTABLE</b>       : lecture + saisie de brouillons</li>
 *   <li><b>COMPTABLE</b>            : + gestion comptes/journaux/taxes + validation</li>
 *   <li><b>RESPONSABLE_COMPTABLE</b>: accès intégral au module (clôtures, paramètres, périodes)</li>
 * </ul>
 *
 * <p>Décision du 17/12/2026 : le propriétaire ou l'administrateur d'organisation (OWNER,
 * ORGANIZATION_ADMIN) n'a plus d'accès automatique ; il lui faut l'un des trois rôles comptables.
 * Seules les opérations techniques restent à l'administrateur de la plateforme (ADMIN).
 * La matrice complète, appliquée à chaque route, est dans {@link AccountingAccessRules}.</p>
 *
 * <p>Rappel chaîne d'auth : le claim JWT {@code permissions} du Kernel contient la chaîne
 * brute (ex. {@code COMPTABLE}) ; {@code JwtAuthenticationFilter} préfixe {@code ROLE_} →
 * {@code hasRole('COMPTABLE')} teste l'autorité {@code ROLE_COMPTABLE}.</p>
 */
public final class AccountingAuthorities {

    private AccountingAuthorities() {
    }

    /** Lecture / consultation — tous les rôles comptables. */
    public static final String READ =
            "hasAnyRole('RESPONSABLE_COMPTABLE','COMPTABLE','AIDE_COMPTABLE')";

    /** Saisie de brouillons (pièces en attente) — inclut l'aide-comptable. */
    public static final String DRAFT = READ;

    /** Gestion comptable (comptes, journaux, taxes, validation) — comptable et au-dessus. */
    public static final String MANAGE =
            "hasAnyRole('RESPONSABLE_COMPTABLE','COMPTABLE')";

    /** Opérations sensibles (clôtures, paramètres, verrouillage de période) — responsable comptable. */
    public static final String SUPERVISE =
            "hasRole('RESPONSABLE_COMPTABLE')";

    /** Opérations purement techniques (synchronisation, purge de cache) — administrateur de la plateforme. */
    public static final String ADMIN_ONLY = "hasRole('ADMIN')";
}
