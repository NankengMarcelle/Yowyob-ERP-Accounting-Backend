package com.yowyob.erp.config.auth;

import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.Set;
import java.util.UUID;

/**
 * Rôles valables dans l'espace demandé.
 *
 * <p>Le Kernel écrit la portée de chaque rôle dans le jeton signé :
 * {@code ROLE_COMPTABLE#ORGANIZATION:<id>}, {@code ROLE_COMPTABLE#AGENCY:<id>}. Un rôle comptable ne
 * vaut que là où il a été donné :</p>
 * <ul>
 *   <li>espace d'une agence : seuls les rôles donnés dans cette agence ;</li>
 *   <li>espace de l'organisation : seuls les rôles donnés dans cette organisation ;</li>
 *   <li>un rôle comptable donné sur tout l'espace client (tenant) n'ouvre aucune comptabilité.</li>
 * </ul>
 * Les autres rôles (administrateur de la plateforme…) gardent leur portée large.
 */
public final class PorteeRoles {

    private static final Set<String> COMPTABLES = Set.of("AIDE_COMPTABLE", "COMPTABLE", "RESPONSABLE_COMPTABLE");

    private PorteeRoles() {
    }

    /** Autorités Spring (préfixées {@code ROLE_}) valables pour l'organisation et l'agence demandées. */
    public static List<String> autorites(String[] permissions, UUID organisation, UUID agence) {
        List<String> autorites = new ArrayList<>();
        if (permissions == null) {
            return autorites;
        }
        for (String permission : permissions) {
            if (permission == null) {
                continue;
            }
            String[] parties = permission.trim().split("#", 2);
            String role = parties[0].trim();
            if (role.isEmpty()) {
                continue;
            }
            String portee = parties.length > 1 ? parties[1].trim() : "";
            String autorite = role.startsWith("ROLE_") ? role : "ROLE_" + role;
            boolean comptable = COMPTABLES.contains(autorite.substring("ROLE_".length()).toUpperCase(Locale.ROOT));
            if (vaut(portee, comptable, organisation, agence) && !autorites.contains(autorite)) {
                autorites.add(autorite);
            }
        }
        return autorites;
    }

    private static boolean vaut(String portee, boolean comptable, UUID organisation, UUID agence) {
        String p = portee.toUpperCase(Locale.ROOT);
        if (p.startsWith("AGENCY:")) {
            return agence != null && memeId(p.substring("AGENCY:".length()), agence);
        }
        if (p.startsWith("ORGANIZATION:")) {
            return agence == null && organisation != null && memeId(p.substring("ORGANIZATION:".length()), organisation);
        }
        // Sans portée, #TENANT ou #SYSTEM ; une portée inconnue n'ouvre rien.
        return !comptable && (p.isEmpty() || p.equals("TENANT") || p.equals("SYSTEM"));
    }

    private static boolean memeId(String texte, UUID id) {
        return texte.trim().equalsIgnoreCase(id.toString());
    }
}
