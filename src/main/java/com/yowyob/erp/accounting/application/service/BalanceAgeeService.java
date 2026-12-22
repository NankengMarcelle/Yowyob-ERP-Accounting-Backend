package com.yowyob.erp.accounting.application.service;

import java.math.BigDecimal;
import java.time.LocalDate;
import java.util.List;
import java.util.UUID;

import org.springframework.r2dbc.core.DatabaseClient;
import org.springframework.stereotype.Service;

import com.yowyob.erp.accounting.infrastructure.web.dto.report.BalanceAgeeDto;
import com.yowyob.erp.accounting.infrastructure.web.dto.report.BalanceAgeeDto.LigneBalanceAgeeDto;

import lombok.RequiredArgsConstructor;
import reactor.core.publisher.Mono;

/**
 * Balance âgée : ce que les clients doivent encore (41) et ce qui reste dû aux fournisseurs (40),
 * selon l'ancienneté des pièces.
 *
 * <p>Seules comptent les lignes validées et non lettrées à la date choisie : une facture réglée et
 * lettrée n'y figure plus. Un montant positif est toujours une somme restant due, côté clients comme
 * côté fournisseurs ; un montant négatif est un avoir ou un règlement pas encore lettré.</p>
 */
@Service
@RequiredArgsConstructor
public class BalanceAgeeService {

    private final DatabaseClient db;

    private record Ligne(boolean client, LigneBalanceAgeeDto valeurs) {
    }

    public Mono<BalanceAgeeDto> calculer(UUID organisationId, LocalDate dateReference) {
        return db.sql("""
                WITH ouvertes AS (
                    SELECT c.no_compte, c.libelle,
                           CASE WHEN c.no_compte LIKE '41%' THEN d.montant_debit - d.montant_credit
                                ELSE d.montant_credit - d.montant_debit END AS du,
                           CAST(:date AS date) - COALESCE(d.date_ecriture::date, e.date_ecriture) AS age
                    FROM details_ecritures d
                    JOIN ecritures_comptables e ON e.id = d.ecriture_id
                    JOIN comptes c ON c.id = d.compte_id
                    WHERE d.organization_id = :org AND e.validee = true AND e.statut <> 'ANNULE'
                      AND (c.no_compte LIKE '40%' OR c.no_compte LIKE '41%')
                      AND COALESCE(d.date_ecriture::date, e.date_ecriture) <= CAST(:date AS date)
                      AND (COALESCE(d.lettree, false) = false OR d.date_lettrage > CAST(:date AS date))
                )
                SELECT no_compte, libelle, SUM(du) AS total,
                       COALESCE(SUM(du) FILTER (WHERE age <= 30), 0) AS t30,
                       COALESCE(SUM(du) FILTER (WHERE age BETWEEN 31 AND 60), 0) AS t60,
                       COALESCE(SUM(du) FILTER (WHERE age BETWEEN 61 AND 90), 0) AS t90,
                       COALESCE(SUM(du) FILTER (WHERE age > 90), 0) AS plus
                FROM ouvertes GROUP BY no_compte, libelle
                HAVING SUM(du) <> 0 OR SUM(ABS(du)) <> 0 ORDER BY no_compte
                """)
            .bind("org", organisationId).bind("date", dateReference)
            .map(l -> new Ligne(l.get("no_compte", String.class).startsWith("41"), LigneBalanceAgeeDto.builder()
                .noCompte(l.get("no_compte", String.class)).libelle(l.get("libelle", String.class))
                .soldeTotal(l.get("total", BigDecimal.class)).tranche0_30(l.get("t30", BigDecimal.class))
                .tranche31_60(l.get("t60", BigDecimal.class)).tranche61_90(l.get("t90", BigDecimal.class))
                .tranches90Plus(l.get("plus", BigDecimal.class)).build()))
            .all().collectList()
            .map(lignes -> BalanceAgeeDto.builder().dateReference(dateReference)
                .clients(choisir(lignes, true)).fournisseurs(choisir(lignes, false)).build());
    }

    private static List<LigneBalanceAgeeDto> choisir(List<Ligne> lignes, boolean clients) {
        return lignes.stream().filter(l -> l.client() == clients).map(Ligne::valeurs).toList();
    }
}
