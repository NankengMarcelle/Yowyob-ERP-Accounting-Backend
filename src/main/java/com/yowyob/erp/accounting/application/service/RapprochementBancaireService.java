package com.yowyob.erp.accounting.application.service;

import java.math.BigDecimal;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.util.List;
import java.util.UUID;

import org.springframework.r2dbc.core.DatabaseClient;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import com.yowyob.erp.accounting.application.service.CsvReleveBancaireService.Operation;
import com.yowyob.erp.accounting.domain.port.in.RapprochementBancaireUseCase;
import com.yowyob.erp.accounting.infrastructure.web.dto.EtatRapprochementDto;
import com.yowyob.erp.accounting.infrastructure.web.dto.ImportReleveDto;
import com.yowyob.erp.accounting.infrastructure.web.dto.LigneTiersDto;
import com.yowyob.erp.accounting.infrastructure.web.dto.ReleveBancaireDto;
import com.yowyob.erp.config.organization.ReactiveOrganizationContext;
import com.yowyob.erp.shared.domain.exception.BusinessException;

import lombok.RequiredArgsConstructor;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

/**
 * Rapprochement bancaire.
 *
 * <p>Le relevé est écrit du point de vue de la banque : un <b>crédit</b> du relevé (argent reçu)
 * correspond à un <b>débit</b> du compte 52 dans nos livres, et inversement.</p>
 */
@Service
@RequiredArgsConstructor
public class RapprochementBancaireService implements RapprochementBancaireUseCase {

    /** Un chèque peut être débité plusieurs semaines après son enregistrement. */
    private static final int JOURS_PROPOSITION = 30;
    /** Le rapprochement automatique reste prudent. */
    private static final int JOURS_AUTOMATIQUE = 7;

    private final DatabaseClient db;
    private final CsvReleveBancaireService lecteur;

    @Override
    @Transactional
    public Mono<ImportReleveDto> importerFichier(UUID compteId, byte[] contenu) {
        return Mono.fromCallable(() -> lecteur.lire(contenu)).flatMap(releve -> {
            if (releve.operations().isEmpty()) {
                return Mono.error(new BusinessException("Aucune opération lisible dans ce fichier."));
            }
            return enregistrer(compteId, releve.operations(), releve.rejets());
        });
    }

    @Override
    @Transactional
    public Mono<ImportReleveDto> importerReleve(List<ReleveBancaireDto> lignes) {
        if (lignes == null || lignes.isEmpty()) {
            return Mono.error(new BusinessException("Le relevé est vide."));
        }
        UUID compteId = lignes.get(0).getCompteId();
        if (compteId == null || lignes.stream().anyMatch(l -> !compteId.equals(l.getCompteId())
            || l.getMontant() == null || l.getMontant().signum() == 0 || l.getDateOperation() == null
            || l.getLibelle() == null || l.getSens() == null)) {
            return Mono.error(new BusinessException(
                "Chaque ligne doit avoir un compte, une date, un libellé, un montant et un sens ; "
                    + "un import ne concerne qu'un seul compte de banque."));
        }
        return enregistrer(compteId, lignes.stream().map(l -> new Operation(l.getDateOperation().toLocalDate(),
            l.getDateValeur() == null ? null : l.getDateValeur().toLocalDate(), l.getLibelle(),
            l.getReference() == null ? "" : l.getReference(), l.getMontant().abs(),
            l.getSens().toUpperCase().startsWith("C"),
            l.getCategorieDetectee() == null ? "AUTRE" : l.getCategorieDetectee())).toList(), List.of());
    }

    /** Une opération déjà importée n'est pas ajoutée deux fois : on peut réimporter un relevé plus long. */
    private Mono<ImportReleveDto> enregistrer(UUID compteId, List<Operation> operations, List<String> rejets) {
        java.util.Map<Operation, Integer> rangs = new java.util.HashMap<>();
        return ReactiveOrganizationContext.getOrganizationId().flatMap(org -> verifierBanque(org, compteId)
            .thenMany(Flux.fromIterable(operations).concatMap(o -> {
                int rang = rangs.merge(o, 1, Integer::sum);
                var requete = db.sql("""
                        INSERT INTO releve_bancaire (releve_bancaire_id, organization_id, compte_id, date_operation,
                                                     date_valeur, libelle, reference, montant, sens, categorie, rapproche)
                        SELECT gen_random_uuid(), :org, :compte, CAST(:date AS date), CAST(:valeur AS date), :libelle,
                               :reference, :montant, :sens, :categorie, false
                        WHERE (SELECT COUNT(*) FROM releve_bancaire
                               WHERE organization_id = :org AND compte_id = :compte AND libelle = :libelle
                                 AND date_operation::date = CAST(:date AS date) AND montant = :montant AND sens = :sens
                                 AND COALESCE(reference, '') = :reference) < :rang
                        """)
                    .bind("org", org).bind("compte", compteId).bind("date", o.date()).bind("libelle", o.libelle())
                    .bind("reference", o.reference()).bind("montant", o.montant())
                    .bind("sens", o.credit() ? "CREDIT" : "DEBIT").bind("categorie", o.categorie()).bind("rang", rang);
                requete = o.dateValeur() == null ? requete.bindNull("valeur", LocalDate.class)
                    : requete.bind("valeur", o.dateValeur());
                return requete.fetch().rowsUpdated();
            }))
            .reduce(0L, Long::sum)
            .map(n -> new ImportReleveDto(n.intValue(), operations.size() - n.intValue(), rejets)));
    }

    private Mono<Void> verifierBanque(UUID org, UUID compteId) {
        return db.sql("SELECT no_compte FROM comptes WHERE id = :id AND organization_id = :org")
            .bind("id", compteId).bind("org", org).map(l -> l.get("no_compte", String.class)).one()
            .switchIfEmpty(Mono.error(new BusinessException("Ce compte n'existe pas dans cette organisation.")))
            .flatMap(numero -> numero.startsWith("5") ? Mono.empty()
                : Mono.error(new BusinessException("Choisissez un compte de trésorerie (classe 5).")));
    }

    @Override
    public Flux<ReleveBancaireDto> lignesReleve(UUID compteId, Boolean rapproche) {
        return ReactiveOrganizationContext.getOrganizationId().flatMapMany(org -> db.sql("""
                SELECT * FROM releve_bancaire WHERE organization_id = :org AND compte_id = :compte
                  AND (:tout OR rapproche = :rapproche)
                ORDER BY date_operation DESC, libelle
                """)
            .bind("org", org).bind("compte", compteId).bind("tout", rapproche == null)
            .bind("rapproche", Boolean.TRUE.equals(rapproche))
            .map(l -> ReleveBancaireDto.builder().id(l.get("releve_bancaire_id", UUID.class)).organizationId(org)
                .compteId(compteId).dateOperation(l.get("date_operation", LocalDateTime.class))
                .dateValeur(l.get("date_valeur", LocalDateTime.class)).libelle(l.get("libelle", String.class))
                .reference(l.get("reference", String.class)).montant(l.get("montant", BigDecimal.class))
                .sens(l.get("sens", String.class)).categorieDetectee(l.get("categorie", String.class))
                .rapproche(Boolean.TRUE.equals(l.get("rapproche", Boolean.class)))
                .dateRapprochement(l.get("date_rapprochement", LocalDateTime.class))
                .detailEcritureId(l.get("detail_ecriture_id", UUID.class)).build())
            .all());
    }

    @Override
    public Flux<LigneTiersDto> lignesComptablesEnAttente(UUID compteId) {
        return ReactiveOrganizationContext.getOrganizationId().flatMapMany(org -> db.sql(LettrageService.LIGNES + """
                  AND COALESCE(d.pointee, false) = false ORDER BY jour DESC, e.numero_ecriture
                """)
            .bind("org", org).bind("compte", compteId).map(LettrageService::ligne).all());
    }

    @Override
    public Flux<LigneTiersDto> proposerRapprochement(UUID releveId) {
        return ReactiveOrganizationContext.getOrganizationId()
            .flatMapMany(org -> ligneReleve(org, releveId).flatMapMany(r -> r.rapproche() ? Flux.empty()
                : candidats(org, r, JOURS_PROPOSITION)));
    }

    private Flux<LigneTiersDto> candidats(UUID org, LigneReleve r, int jours) {
        return db.sql(LettrageService.LIGNES + """
                  AND COALESCE(d.pointee, false) = false
                  AND CASE WHEN :credit THEN d.montant_debit ELSE d.montant_credit END = :montant
                  AND ABS(COALESCE(d.date_ecriture::date, e.date_ecriture) - CAST(:date AS date)) <= :jours
                ORDER BY ABS(COALESCE(d.date_ecriture::date, e.date_ecriture) - CAST(:date AS date)), e.numero_ecriture
                LIMIT 10
                """)
            .bind("org", org).bind("compte", r.compteId()).bind("credit", r.credit()).bind("montant", r.montant())
            .bind("date", r.date()).bind("jours", jours)
            .map(LettrageService::ligne).all();
    }

    @Override
    @Transactional
    public Mono<Void> validerRapprochement(UUID releveId, UUID detailId) {
        return ReactiveOrganizationContext.getOrganizationId().flatMap(org -> ligneReleve(org, releveId).flatMap(r -> {
            if (r.rapproche()) {
                return Mono.error(new BusinessException("Cette ligne du relevé est déjà rapprochée."));
            }
            return db.sql(LettrageService.LIGNES + " AND d.id = :detail")
                .bind("org", org).bind("compte", r.compteId()).bind("detail", detailId)
                .map(LettrageService::ligne).one()
                .switchIfEmpty(Mono.error(new BusinessException(
                    "Cette ligne comptable n'est pas une ligne validée de ce compte de banque.")))
                .flatMap(d -> {
                    if (d.pointee()) {
                        return Mono.error(new BusinessException("Cette ligne comptable est déjà rapprochée."));
                    }
                    if ((r.credit() ? d.debit() : d.credit()).compareTo(r.montant()) != 0) {
                        return Mono.error(new BusinessException(
                            "Le montant et le sens doivent être les mêmes sur le relevé et en comptabilité."));
                    }
                    return lier(org, r, detailId);
                });
        }));
    }

    private Mono<Void> lier(UUID org, LigneReleve r, UUID detailId) {
        return db.sql("""
                UPDATE releve_bancaire SET rapproche = true, date_rapprochement = NOW(), detail_ecriture_id = :detail
                WHERE releve_bancaire_id = :id AND organization_id = :org AND rapproche = false
                """).bind("detail", detailId).bind("id", r.id()).bind("org", org).then()
            .then(db.sql("""
                UPDATE details_ecritures SET pointee = true, reference_bancaire = :reference, updated_at = NOW()
                WHERE id = :detail AND organization_id = :org
                """).bind("reference", r.reference().isBlank() ? r.libelle() : r.reference())
                .bind("detail", detailId).bind("org", org).then());
    }

    @Override
    @Transactional
    public Mono<Void> annulerRapprochement(UUID releveId) {
        return ReactiveOrganizationContext.getOrganizationId().flatMap(org -> ligneReleve(org, releveId).flatMap(r -> {
            if (!r.rapproche()) {
                return Mono.error(new BusinessException("Cette ligne n'est pas rapprochée."));
            }
            return db.sql("""
                    UPDATE details_ecritures SET pointee = false, reference_bancaire = NULL, updated_at = NOW()
                    WHERE organization_id = :org
                      AND id = (SELECT detail_ecriture_id FROM releve_bancaire WHERE releve_bancaire_id = :id)
                    """).bind("org", org).bind("id", releveId).then()
                .then(db.sql("""
                    UPDATE releve_bancaire SET rapproche = false, date_rapprochement = NULL, detail_ecriture_id = NULL
                    WHERE releve_bancaire_id = :id AND organization_id = :org
                    """).bind("id", releveId).bind("org", org).then());
        }));
    }

    @Override
    @Transactional
    public Mono<Integer> rapprocherAutomatiquement(UUID compteId) {
        return ReactiveOrganizationContext.getOrganizationId().flatMap(org -> verifierBanque(org, compteId)
            .thenMany(db.sql(RELEVE + " AND compte_id = :compte AND rapproche = false ORDER BY date_operation, libelle")
                .bind("org", org).bind("compte", compteId).map(RapprochementBancaireService::ligneReleve).all())
            .collectList()
            .flatMapMany(lignes -> Flux.fromIterable(lignes).filter(r -> seule(r, lignes)))
            .concatMap(r -> candidats(org, r, JOURS_AUTOMATIQUE).collectList()
                .filter(c -> c.size() == 1)
                .flatMap(c -> lier(org, r, c.get(0).id()).thenReturn(1)))
            .count().map(Long::intValue));
    }

    /** Faux si une autre ligne du relevé, proche en date, a le même montant : à vérifier à la main. */
    private static boolean seule(LigneReleve r, List<LigneReleve> lignes) {
        return lignes.stream().noneMatch(a -> !a.id().equals(r.id()) && a.credit() == r.credit()
            && a.montant().compareTo(r.montant()) == 0
            && Math.abs(java.time.temporal.ChronoUnit.DAYS.between(a.date(), r.date())) <= 2 * JOURS_AUTOMATIQUE);
    }

    @Override
    @Transactional
    public Mono<Void> supprimerLigne(UUID releveId) {
        return ReactiveOrganizationContext.getOrganizationId().flatMap(org -> ligneReleve(org, releveId).flatMap(r -> r
            .rapproche() ? Mono.error(new BusinessException("Annulez d'abord le rapprochement de cette ligne."))
                : db.sql("DELETE FROM releve_bancaire WHERE releve_bancaire_id = :id AND organization_id = :org")
                    .bind("id", releveId).bind("org", org).then()));
    }

    @Override
    public Mono<EtatRapprochementDto> etat(UUID compteId, LocalDate date) {
        LocalDate jour = date != null ? date : LocalDate.now();
        return ReactiveOrganizationContext.getOrganizationId().flatMap(org -> db.sql("""
                WITH livres AS (
                    SELECT d.montant_debit AS debit, d.montant_credit AS credit, COALESCE(d.pointee, false) AS pointee
                    FROM details_ecritures d JOIN ecritures_comptables e ON e.id = d.ecriture_id
                    WHERE d.organization_id = :org AND d.compte_id = :compte AND e.validee = true
                      AND e.statut <> 'ANNULE' AND COALESCE(d.date_ecriture::date, e.date_ecriture) <= CAST(:jour AS date)
                ), releve AS (
                    SELECT montant, sens FROM releve_bancaire
                    WHERE organization_id = :org AND compte_id = :compte AND rapproche = false
                      AND date_operation::date <= CAST(:jour AS date)
                )
                SELECT (SELECT COALESCE(SUM(debit - credit), 0) FROM livres) AS solde,
                       (SELECT COUNT(*) FROM livres WHERE NOT pointee) AS nb_livres,
                       (SELECT COALESCE(SUM(debit), 0) FROM livres WHERE NOT pointee) AS encaissements,
                       (SELECT COALESCE(SUM(credit), 0) FROM livres WHERE NOT pointee) AS decaissements,
                       (SELECT COUNT(*) FROM releve) AS nb_releve,
                       (SELECT COALESCE(SUM(montant), 0) FROM releve WHERE sens = 'CREDIT') AS credits,
                       (SELECT COALESCE(SUM(montant), 0) FROM releve WHERE sens = 'DEBIT') AS debits
                """)
            .bind("org", org).bind("compte", compteId).bind("jour", jour)
            .map(l -> {
                BigDecimal solde = l.get("solde", BigDecimal.class);
                BigDecimal encaissements = l.get("encaissements", BigDecimal.class);
                BigDecimal decaissements = l.get("decaissements", BigDecimal.class);
                BigDecimal credits = l.get("credits", BigDecimal.class);
                BigDecimal debits = l.get("debits", BigDecimal.class);
                return new EtatRapprochementDto(solde, l.get("nb_livres", Long.class), encaissements, decaissements,
                    l.get("nb_releve", Long.class), credits, debits,
                    solde.subtract(encaissements).add(decaissements).add(credits).subtract(debits));
            }).one());
    }

    private record LigneReleve(UUID id, UUID compteId, LocalDate date, String libelle, String reference,
            BigDecimal montant, boolean credit, boolean rapproche) {
    }

    private static final String RELEVE = """
            SELECT releve_bancaire_id, compte_id, date_operation::date AS jour, libelle, reference, montant, sens, rapproche
            FROM releve_bancaire WHERE organization_id = :org""";

    private static LigneReleve ligneReleve(io.r2dbc.spi.Readable l) {
        String reference = l.get("reference", String.class);
        return new LigneReleve(l.get("releve_bancaire_id", UUID.class), l.get("compte_id", UUID.class),
            l.get("jour", LocalDate.class), l.get("libelle", String.class), reference == null ? "" : reference,
            l.get("montant", BigDecimal.class), l.get("sens", String.class).startsWith("C"),
            Boolean.TRUE.equals(l.get("rapproche", Boolean.class)));
    }

    private Mono<LigneReleve> ligneReleve(UUID org, UUID id) {
        return db.sql(RELEVE + " AND releve_bancaire_id = :id").bind("org", org).bind("id", id)
            .map(RapprochementBancaireService::ligneReleve).one()
            .switchIfEmpty(Mono.error(new BusinessException("Ligne de relevé introuvable.")));
    }
}
