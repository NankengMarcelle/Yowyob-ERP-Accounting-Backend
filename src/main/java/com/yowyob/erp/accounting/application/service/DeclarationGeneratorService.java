package com.yowyob.erp.accounting.application.service;

import java.math.BigDecimal;
import java.time.LocalDate;
import java.util.List;
import java.util.UUID;

import org.springframework.r2dbc.core.DatabaseClient;
import org.springframework.stereotype.Service;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.yowyob.erp.accounting.infrastructure.web.dto.DeclarationFiscaleDto;
import com.yowyob.erp.shared.domain.exception.BusinessException;

import lombok.RequiredArgsConstructor;
import reactor.core.publisher.Mono;

/**
 * Calcul de la déclaration de TVA à partir des écritures validées de la période.
 *
 * <p>TVA collectée (crédits moins débits) moins TVA récupérable (débits moins crédits). Un avoir
 * diminue donc bien la TVA. Les comptes sont ceux des taxes de l'organisation, complétés par ceux du
 * plan SYSCOHADA (443 et 445). L'écriture de liquidation, qui solde ces comptes par le 444, est
 * laissée de côté : sinon la TVA de la période tomberait à zéro.</p>
 */
@Service
@RequiredArgsConstructor
public class DeclarationGeneratorService {

    private final DatabaseClient db;
    private final ObjectMapper json;

    /** Détail d'un compte de TVA, conservé avec la déclaration. */
    public record CompteTva(String numero, String libelle, boolean collectee, BigDecimal montant) {
    }

    private record Detail(BigDecimal totalCollecte, BigDecimal totalDeductible, List<CompteTva> comptes) {
    }

    public Mono<DeclarationFiscaleDto> tva(UUID organisationId, LocalDate debut, LocalDate fin) {
        return db.sql("""
                WITH tva AS (
                    SELECT c.id, c.no_compte, c.libelle,
                           (c.no_compte LIKE '443%' OR c.no_compte LIKE '4457%'
                            OR EXISTS (SELECT 1 FROM taxes t WHERE t.organization_id = :org AND t.actif
                                       AND t.type_taxe = 'TVA' AND t.compte_collecte = c.no_compte)) AS collectee
                    FROM comptes c
                    WHERE c.organization_id = :org
                      AND (c.no_compte LIKE '443%' OR c.no_compte LIKE '445%'
                           OR EXISTS (SELECT 1 FROM taxes t WHERE t.organization_id = :org AND t.actif
                                      AND t.type_taxe = 'TVA'
                                      AND c.no_compte IN (t.compte_collecte, t.compte_deductible)))
                )
                SELECT tva.no_compte, tva.libelle, tva.collectee,
                       SUM(CASE WHEN tva.collectee THEN d.montant_credit - d.montant_debit
                                ELSE d.montant_debit - d.montant_credit END) AS montant
                FROM details_ecritures d
                JOIN tva ON tva.id = d.compte_id
                JOIN ecritures_comptables e ON e.id = d.ecriture_id
                WHERE d.organization_id = :org AND e.validee = true AND e.statut <> 'ANNULE'
                  AND COALESCE(d.date_ecriture::date, e.date_ecriture)
                      BETWEEN CAST(:debut AS date) AND CAST(:fin AS date)
                  AND NOT EXISTS (SELECT 1 FROM details_ecritures l JOIN comptes cl ON cl.id = l.compte_id
                                  WHERE l.ecriture_id = e.id AND cl.no_compte LIKE '444%')
                GROUP BY tva.no_compte, tva.libelle, tva.collectee ORDER BY tva.no_compte
                """)
            .bind("org", organisationId).bind("debut", debut).bind("fin", fin)
            .map(l -> new CompteTva(l.get("no_compte", String.class), l.get("libelle", String.class),
                Boolean.TRUE.equals(l.get("collectee", Boolean.class)), l.get("montant", BigDecimal.class)))
            .all().collectList()
            .map(comptes -> {
                BigDecimal collecte = total(comptes, true);
                BigDecimal deductible = total(comptes, false);
                return DeclarationFiscaleDto.builder().type_declaration("TVA").periode_debut(debut).periode_fin(fin)
                    .montant_total(collecte.subtract(deductible).doubleValue()).date_generation(LocalDate.now())
                    .statut(DeclarationFiscaleService.BROUILLON)
                    .donnees_declaration(ecrire(new Detail(collecte, deductible, comptes))).build();
            });
    }

    private static BigDecimal total(List<CompteTva> comptes, boolean collectee) {
        return comptes.stream().filter(c -> c.collectee() == collectee).map(CompteTva::montant)
            .reduce(BigDecimal.ZERO, BigDecimal::add);
    }

    private String ecrire(Detail detail) {
        try {
            return json.writeValueAsString(detail);
        } catch (JsonProcessingException e) {
            throw new BusinessException("Le détail de la déclaration n'a pas pu être enregistré.");
        }
    }
}
