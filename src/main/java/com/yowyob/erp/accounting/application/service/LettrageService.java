package com.yowyob.erp.accounting.application.service;

import java.math.BigDecimal;
import java.time.LocalDate;
import java.time.temporal.ChronoUnit;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashSet;
import java.util.List;
import java.util.Objects;
import java.util.Set;
import java.util.UUID;

import org.springframework.r2dbc.core.DatabaseClient;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import com.yowyob.erp.accounting.infrastructure.web.dto.CompteALettrerDto;
import com.yowyob.erp.accounting.infrastructure.web.dto.LigneTiersDto;
import com.yowyob.erp.config.organization.ReactiveOrganizationContext;
import com.yowyob.erp.shared.domain.exception.BusinessException;

import lombok.RequiredArgsConstructor;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

/**
 * Lettrage : associer une facture et son règlement sur un compte de tiers.
 *
 * <p>Les lignes lettrées ensemble portent le même code et s'équilibrent toujours. Seules les pièces
 * validées sont concernées.</p>
 */
@Service
@RequiredArgsConstructor
public class LettrageService {

    /** Au-delà, deux montants égaux sont trop éloignés pour être associés sans regarder. */
    private static final long JOURS_MAX = 120;

    /** Comptes de tiers : fournisseurs, clients, personnel, organismes sociaux, cessions et divers. */
    private static final String COMPTES_DE_TIERS = "c.no_compte ~ '^4(0|1|2|3|6|8)'";
    private static final String PIECE_VALIDEE = "e.validee = true AND e.statut <> 'ANNULE'";

    private final DatabaseClient db;

    /** Ligne candidate au lettrage automatique. */
    record Candidate(UUID id, UUID compteId, UUID ecritureId, UUID agenceId, LocalDate date, String reference,
            BigDecimal debit, BigDecimal credit) {
    }

    record Paire(UUID debitId, UUID creditId) {
    }

    /**
     * Associe chaque débit à un seul crédit de même montant, sur le même compte et dans la même agence.
     * À montant égal, la même référence passe avant, puis la date la plus proche.
     */
    static List<Paire> apparier(List<Candidate> lignes) {
        List<Candidate> debits = lignes.stream().filter(l -> l.debit().signum() > 0)
            .sorted(Comparator.comparing(Candidate::date)).toList();
        List<Candidate> credits = lignes.stream().filter(l -> l.credit().signum() > 0).toList();
        Set<UUID> pris = new HashSet<>();
        List<Paire> paires = new ArrayList<>();
        for (boolean memeReference : new boolean[] { true, false }) {
            for (Candidate d : debits) {
                if (pris.contains(d.id())) {
                    continue;
                }
                credits.stream()
                    .filter(c -> !pris.contains(c.id()) && compatibles(d, c))
                    .filter(c -> !memeReference || d.reference() != null && !d.reference().isBlank()
                        && d.reference().equalsIgnoreCase(c.reference()))
                    .min(Comparator.comparingLong(c -> ecart(d, c)))
                    .ifPresent(c -> {
                        pris.add(d.id());
                        pris.add(c.id());
                        paires.add(new Paire(d.id(), c.id()));
                    });
            }
        }
        return paires;
    }

    private static boolean compatibles(Candidate d, Candidate c) {
        return d.compteId().equals(c.compteId()) && !d.ecritureId().equals(c.ecritureId())
            && Objects.equals(d.agenceId(), c.agenceId()) && d.debit().compareTo(c.credit()) == 0
            && ecart(d, c) <= JOURS_MAX;
    }

    private static long ecart(Candidate d, Candidate c) {
        return Math.abs(ChronoUnit.DAYS.between(d.date(), c.date()));
    }

    /** Lettre toutes les paires évidentes et retourne leur nombre. */
    @Transactional
    public Mono<Integer> lettrerAutomatiquement() {
        return ReactiveOrganizationContext.getOrganizationId().flatMap(org -> db.sql("""
                SELECT d.id, d.compte_id, d.ecriture_id, d.agence_id, d.date_ecriture::date AS jour,
                       e.reference_externe, d.montant_debit, d.montant_credit
                FROM details_ecritures d
                JOIN ecritures_comptables e ON e.id = d.ecriture_id
                JOIN comptes c ON c.id = d.compte_id
                WHERE d.organization_id = :org AND COALESCE(d.lettree, false) = false AND d.date_ecriture IS NOT NULL
                  AND %s AND %s
                """.formatted(COMPTES_DE_TIERS, PIECE_VALIDEE))
            .bind("org", org)
            .map(l -> new Candidate(l.get("id", UUID.class), l.get("compte_id", UUID.class),
                l.get("ecriture_id", UUID.class), l.get("agence_id", UUID.class), l.get("jour", LocalDate.class),
                l.get("reference_externe", String.class), l.get("montant_debit", BigDecimal.class),
                l.get("montant_credit", BigDecimal.class)))
            .all().collectList()
            .flatMapMany(lignes -> Flux.fromIterable(apparier(lignes)))
            .concatMap(p -> marquer(org, List.of(p.debitId(), p.creditId())))
            .count().map(Long::intValue));
    }

    /** Lettre les lignes choisies : même compte, non lettrées, et débit égal au crédit. */
    @Transactional
    public Mono<String> lettrer(List<UUID> ligneIds) {
        if (ligneIds == null || ligneIds.stream().distinct().count() < 2) {
            return Mono.error(new BusinessException("Choisissez au moins deux lignes à lettrer ensemble."));
        }
        List<UUID> ids = ligneIds.stream().distinct().toList();
        return ReactiveOrganizationContext.getOrganizationId().flatMap(org -> db.sql("""
                SELECT COUNT(*) AS n, COUNT(DISTINCT d.compte_id) AS comptes,
                       COUNT(*) FILTER (WHERE d.lettree) AS lettrees,
                       COUNT(*) FILTER (WHERE NOT (%s)) AS non_validees,
                       COALESCE(SUM(d.montant_debit - d.montant_credit), 0) AS ecart
                FROM details_ecritures d JOIN ecritures_comptables e ON e.id = d.ecriture_id
                WHERE d.organization_id = :org AND d.id IN (:ids)
                """.formatted(PIECE_VALIDEE))
            .bind("org", org).bind("ids", ids)
            .map(l -> {
                if (l.get("n", Long.class) != ids.size()) {
                    return "Une des lignes choisies est introuvable.";
                }
                if (l.get("comptes", Long.class) != 1) {
                    return "Les lignes à lettrer doivent être sur le même compte.";
                }
                if (l.get("lettrees", Long.class) > 0) {
                    return "Une des lignes choisies est déjà lettrée.";
                }
                if (l.get("non_validees", Long.class) > 0) {
                    return "Validez d'abord les pièces : un brouillon ne peut pas être lettré.";
                }
                BigDecimal ecart = l.get("ecart", BigDecimal.class);
                return ecart.signum() == 0 ? ""
                    : "Le total des débits doit être égal au total des crédits (écart : " + ecart.toPlainString() + ").";
            }).one()
            .flatMap(erreur -> erreur.isEmpty() ? marquer(org, ids) : Mono.error(new BusinessException(erreur))));
    }

    /** Retire le lettrage d'un groupe ; retourne le nombre de lignes rouvertes. */
    @Transactional
    public Mono<Long> delettrer(UUID compteId, String code) {
        return ReactiveOrganizationContext.getOrganizationId().flatMap(org -> db.sql("""
                UPDATE details_ecritures SET lettree = false, date_lettrage = NULL, code_lettrage = NULL,
                       updated_at = NOW()
                WHERE organization_id = :org AND compte_id = :compte AND code_lettrage = :code
                """)
            .bind("org", org).bind("compte", compteId).bind("code", code)
            .fetch().rowsUpdated()
            .flatMap(n -> n > 0 ? Mono.just(n)
                : Mono.error(new BusinessException("Aucune ligne ne porte ce code de lettrage."))));
    }

    /** Comptes de tiers mouvementés, ceux qui ont le plus de lignes ouvertes d'abord. */
    public Flux<CompteALettrerDto> comptes() {
        return ReactiveOrganizationContext.getOrganizationId().flatMapMany(org -> db.sql("""
                SELECT c.id, c.no_compte, c.libelle,
                       COUNT(*) FILTER (WHERE NOT COALESCE(d.lettree, false)) AS ouvertes,
                       COUNT(*) FILTER (WHERE d.lettree) AS lettrees,
                       COALESCE(SUM(d.montant_debit) FILTER (WHERE NOT COALESCE(d.lettree, false)), 0) AS debit,
                       COALESCE(SUM(d.montant_credit) FILTER (WHERE NOT COALESCE(d.lettree, false)), 0) AS credit
                FROM details_ecritures d
                JOIN ecritures_comptables e ON e.id = d.ecriture_id
                JOIN comptes c ON c.id = d.compte_id
                WHERE d.organization_id = :org AND %s AND %s
                GROUP BY c.id, c.no_compte, c.libelle ORDER BY ouvertes DESC, c.no_compte
                """.formatted(COMPTES_DE_TIERS, PIECE_VALIDEE))
            .bind("org", org)
            .map(l -> new CompteALettrerDto(l.get("id", UUID.class), l.get("no_compte", String.class),
                l.get("libelle", String.class), l.get("ouvertes", Long.class), l.get("lettrees", Long.class),
                l.get("debit", BigDecimal.class), l.get("credit", BigDecimal.class)))
            .all());
    }

    /** Lignes validées d'un compte, lettrées ou non. */
    public Flux<LigneTiersDto> lignes(UUID compteId, boolean lettrees) {
        return ReactiveOrganizationContext.getOrganizationId().flatMapMany(org -> db.sql(LIGNES + """
                  AND COALESCE(d.lettree, false) = :lettrees
                ORDER BY d.code_lettrage DESC NULLS LAST, d.date_ecriture, e.numero_ecriture
                """)
            .bind("org", org).bind("compte", compteId).bind("lettrees", lettrees)
            .map(LettrageService::ligne).all());
    }

    static final String LIGNES = """
            SELECT d.id, d.ecriture_id, e.numero_ecriture, COALESCE(d.date_ecriture::date, e.date_ecriture) AS jour,
                   d.libelle, COALESCE(d.reference_bancaire, e.reference_externe) AS reference,
                   d.montant_debit, d.montant_credit, d.code_lettrage, d.date_lettrage,
                   COALESCE(d.pointee, false) AS pointee
            FROM details_ecritures d JOIN ecritures_comptables e ON e.id = d.ecriture_id
            WHERE d.organization_id = :org AND d.compte_id = :compte AND e.validee = true AND e.statut <> 'ANNULE'
            """;

    static LigneTiersDto ligne(io.r2dbc.spi.Readable l) {
        return new LigneTiersDto(l.get("id", UUID.class), l.get("ecriture_id", UUID.class),
            l.get("numero_ecriture", String.class), l.get("jour", LocalDate.class), l.get("libelle", String.class),
            l.get("reference", String.class), l.get("montant_debit", BigDecimal.class),
            l.get("montant_credit", BigDecimal.class), l.get("code_lettrage", String.class),
            l.get("date_lettrage", LocalDate.class), Boolean.TRUE.equals(l.get("pointee", Boolean.class)));
    }

    private Mono<String> marquer(UUID org, List<UUID> ids) {
        return db.sql("SELECT nextval('lettrage_seq') AS n").map(l -> code(l.get("n", Long.class))).one()
            .flatMap(code -> db.sql("""
                    UPDATE details_ecritures SET lettree = true, date_lettrage = CURRENT_DATE, code_lettrage = :code,
                           updated_at = NOW()
                    WHERE organization_id = :org AND id IN (:ids) AND COALESCE(lettree, false) = false
                    """)
                .bind("code", code).bind("org", org).bind("ids", ids)
                .fetch().rowsUpdated()
                .flatMap(n -> n == ids.size() ? Mono.just(code) : Mono.error(new BusinessException(
                    "Ces lignes viennent d'être modifiées. Actualisez la page et recommencez."))));
    }

    /** 1 → A, 26 → Z, 27 → AA : les codes en lettres d'usage en comptabilité. */
    static String code(long n) {
        StringBuilder code = new StringBuilder();
        for (long reste = n; reste > 0; reste = (reste - 1) / 26) {
            code.insert(0, (char) ('A' + (reste - 1) % 26));
        }
        return code.toString();
    }
}
