package com.yowyob.erp.accounting.application.service;

import java.math.BigDecimal;
import java.time.LocalDate;
import java.util.Map;
import java.util.UUID;

import com.yowyob.erp.accounting.infrastructure.web.dto.CompteDto;
import com.yowyob.erp.accounting.infrastructure.web.dto.RecapitulatifAgenceDto;
import com.yowyob.erp.config.organization.ReactiveOrganizationContext;
import lombok.RequiredArgsConstructor;
import org.springframework.r2dbc.core.DatabaseClient;
import org.springframework.stereotype.Service;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

/**
 * Chiffres propres à chaque agence.
 *
 * <p>Aucune requête ne filtre ici sur l'agence : la base ne montre que les lignes de l'espace ouvert
 * (voir {@code AgenceConnectionFactory}).</p>
 */
@Service
@RequiredArgsConstructor
public class ComptabiliteAgenceService {

    private final DatabaseClient databaseClient;

    /** Totaux par agence, pour le récapitulatif de l'organisation. Dates facultatives, incluses. */
    public Flux<RecapitulatifAgenceDto> recapitulatif(UUID organisation, LocalDate debut, LocalDate fin) {
        return databaseClient.sql("""
                WITH lignes AS (
                    SELECT de.ecriture_id,
                           SUM(CASE WHEN c.no_compte LIKE '7%' OR c.no_compte SIMILAR TO '8[2468]%'
                                    THEN COALESCE(de.montant_credit, 0) - COALESCE(de.montant_debit, 0) ELSE 0 END) AS produits,
                           SUM(CASE WHEN c.no_compte LIKE '6%' OR c.no_compte SIMILAR TO '8[13579]%'
                                    THEN COALESCE(de.montant_debit, 0) - COALESCE(de.montant_credit, 0) ELSE 0 END) AS charges
                    FROM details_ecritures de
                    JOIN comptes c ON c.id = de.compte_id
                    WHERE de.organization_id = :organisation
                    GROUP BY de.ecriture_id
                )
                SELECT ec.agence_id,
                       COUNT(*) AS pieces,
                       COUNT(*) FILTER (WHERE ec.validee) AS validees,
                       COALESCE(SUM(l.produits) FILTER (WHERE ec.validee), 0) AS produits,
                       COALESCE(SUM(l.charges) FILTER (WHERE ec.validee), 0) AS charges
                FROM ecritures_comptables ec
                LEFT JOIN lignes l ON l.ecriture_id = ec.id
                WHERE ec.organization_id = :organisation
                  AND COALESCE(ec.actif, true)
                  AND ec.date_ecriture BETWEEN :debut AND :fin
                GROUP BY ec.agence_id
                ORDER BY ec.agence_id NULLS LAST
                """)
                .bind("organisation", organisation)
                .bind("debut", debut != null ? debut : LocalDate.of(1900, 1, 1))
                .bind("fin", fin != null ? fin : LocalDate.of(9999, 12, 31))
                .map((ligne, meta) -> {
                    BigDecimal produits = ligne.get("produits", BigDecimal.class);
                    BigDecimal charges = ligne.get("charges", BigDecimal.class);
                    return new RecapitulatifAgenceDto(ligne.get("agence_id", UUID.class),
                            ligne.get("pieces", Long.class), ligne.get("validees", Long.class),
                            produits, charges, produits.subtract(charges));
                })
                .all();
    }

    /**
     * Les comptes sont communs à l'organisation, et leur solde enregistré aussi. Dans l'espace d'une
     * agence, il est remplacé par celui que donnent les pièces validées de l'agence.
     */
    public Flux<CompteDto> avecSoldesDeLEspace(UUID organisation, Flux<CompteDto> comptes) {
        return ReactiveOrganizationContext.dansUneAgence().flatMapMany(agence -> !agence ? comptes
                : mouvements(organisation).flatMapMany(m -> comptes.map(compte -> {
                    // Débit moins crédit ; même convention de signe que CompteService.updateBalances.
                    BigDecimal net = m.getOrDefault(compte.getId(), BigDecimal.ZERO);
                    boolean debiteur = "ACTIF".equals(compte.getType_compte())
                            || "CHARGE".equals(compte.getType_compte());
                    compte.setSolde(debiteur ? net : net.negate());
                    return compte;
                })));
    }

    private Mono<Map<UUID, BigDecimal>> mouvements(UUID organisation) {
        return databaseClient.sql("""
                SELECT de.compte_id, SUM(COALESCE(de.montant_debit, 0) - COALESCE(de.montant_credit, 0)) AS net
                FROM details_ecritures de
                JOIN ecritures_comptables ec ON ec.id = de.ecriture_id
                WHERE de.organization_id = :organisation AND ec.validee = true AND de.compte_id IS NOT NULL
                GROUP BY de.compte_id
                """)
                .bind("organisation", organisation)
                .map((ligne, meta) -> Map.entry(ligne.get("compte_id", UUID.class), ligne.get("net", BigDecimal.class)))
                .all()
                .collectMap(Map.Entry::getKey, Map.Entry::getValue);
    }
}
