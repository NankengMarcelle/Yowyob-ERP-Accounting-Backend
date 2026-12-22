package com.yowyob.erp.accounting.application.service;

import java.math.BigDecimal;
import java.math.RoundingMode;
import java.time.LocalDate;
import java.time.format.DateTimeFormatter;
import java.util.List;
import java.util.UUID;

import org.springframework.r2dbc.core.DatabaseClient;
import org.springframework.stereotype.Service;

import com.yowyob.erp.config.redis.RedisService;
import com.yowyob.erp.shared.domain.constants.AppConstants;
import com.yowyob.erp.shared.domain.exception.BusinessException;

import lombok.RequiredArgsConstructor;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

/**
 * Écritures passées par l'application elle-même : amortissements, cessions, paie, régularisations.
 *
 * <p>Une seule façon de faire, pour que ces pièces respectent les mêmes règles qu'une pièce saisie :
 * équilibrée, datée dans une période ouverte, rattachée à un journal, tracée dans l'audit et
 * rangée dans la bonne agence.</p>
 */
@Service
@RequiredArgsConstructor
public class EcritureSystemeService {

    private static final DateTimeFormatter JOUR = DateTimeFormatter.ofPattern("dd/MM/yyyy");
    private static final String CODE_JOURNAL_OD = "OD";

    private final DatabaseClient db;
    private final RedisService redis;

    /** Une ligne au débit ou au crédit. */
    public record Ligne(UUID compteId, BigDecimal debit, BigDecimal credit, String libelle) {
        public static Ligne debit(UUID compteId, BigDecimal montant, String libelle) {
            return new Ligne(compteId, arrondi(montant), BigDecimal.ZERO, libelle);
        }

        public static Ligne credit(UUID compteId, BigDecimal montant, String libelle) {
            return new Ligne(compteId, BigDecimal.ZERO, arrondi(montant), libelle);
        }

        boolean nulle() {
            return debit.signum() == 0 && credit.signum() == 0;
        }
    }

    /**
     * Pièce à enregistrer. {@code agenceId} : agence propriétaire quand l'opération est lancée depuis
     * l'organisation ; dans l'espace d'une agence, c'est toujours cette agence.
     */
    public record Piece(UUID organisationId, LocalDate date, String prefixe, String libelle, String utilisateur,
            UUID agenceId, List<Ligne> lignes) {
    }

    /** Refuse une pièce déséquilibrée ou vide, et retire les lignes à zéro. */
    static List<Ligne> verifier(List<Ligne> lignes) {
        List<Ligne> utiles = lignes.stream().filter(l -> !l.nulle()).toList();
        BigDecimal debit = utiles.stream().map(Ligne::debit).reduce(BigDecimal.ZERO, BigDecimal::add);
        BigDecimal credit = utiles.stream().map(Ligne::credit).reduce(BigDecimal.ZERO, BigDecimal::add);
        if (utiles.size() < 2) {
            throw new BusinessException("L'écriture n'a aucun montant à enregistrer.");
        }
        if (utiles.stream().anyMatch(l -> l.debit().signum() < 0 || l.credit().signum() < 0)) {
            throw new BusinessException("Une écriture ne peut pas contenir de montant négatif.");
        }
        if (debit.compareTo(credit) != 0) {
            throw new BusinessException("Écriture déséquilibrée : débit " + debit + ", crédit " + credit + ".");
        }
        return utiles;
    }

    /** Enregistre la pièce, déjà validée, et retourne son identifiant. */
    public Mono<UUID> enregistrer(Piece piece) {
        return Mono.fromCallable(() -> verifier(piece.lignes()))
            .flatMap(lignes -> verifierComptes(piece.organisationId(), lignes)
                .then(periodeOuverte(piece.organisationId(), piece.date()))
                .flatMap(periodeId -> journalOperationsDiverses(piece.organisationId(), piece.utilisateur())
                    .flatMap(journalId -> inserer(piece, lignes, periodeId, journalId))));
    }

    /**
     * Passe l'écriture inverse d'une pièce existante (mêmes comptes, débit et crédit échangés).
     * La pièce d'origine reste dans les livres : c'est la trace exigée d'une correction.
     */
    public Mono<UUID> contrepasser(UUID organisationId, UUID ecritureId, LocalDate date, String prefixe,
            String libelle, String utilisateur) {
        Mono<UUID[]> agence = db.sql("SELECT agence_id FROM ecritures_comptables WHERE id = :id AND organization_id = :org")
            .bind("id", ecritureId).bind("org", organisationId)
            .map(l -> new UUID[] { l.get("agence_id", UUID.class) }).one()
            .switchIfEmpty(Mono.error(new BusinessException("L'écriture d'origine est introuvable.")));
        return agence.flatMap(a -> db.sql("""
                SELECT compte_id, montant_debit, montant_credit, libelle FROM details_ecritures
                WHERE ecriture_id = :id AND organization_id = :org ORDER BY created_at, id
                """)
            .bind("id", ecritureId).bind("org", organisationId)
            .map(l -> new Ligne(l.get("compte_id", UUID.class), arrondi(l.get("montant_credit", BigDecimal.class)),
                arrondi(l.get("montant_debit", BigDecimal.class)), l.get("libelle", String.class)))
            .all().collectList()
            .flatMap(lignes -> enregistrer(
                new Piece(organisationId, date, prefixe, libelle, utilisateur, a[0], lignes))));
    }

    /** Agence à laquelle appartient une ligne ; vide si elle est rattachée à l'organisation. */
    public Mono<UUID> agenceDe(Source source, UUID id) {
        return db.sql("SELECT agence_id FROM " + source.table + " WHERE id = :id").bind("id", id)
            .map(l -> java.util.Optional.ofNullable(l.get("agence_id", UUID.class))).one()
            .flatMap(Mono::justOrEmpty);
    }

    public enum Source {
        IMMOBILISATION("immobilisations"), PAIE("lignes_paie"), REGULARISATION("regularisations_comptables");

        private final String table;

        Source(String table) {
            this.table = table;
        }
    }

    /** Période ouverte qui contient cette date ; message clair si elle manque ou si elle est clôturée. */
    public Mono<UUID> periodeOuverte(UUID organisationId, LocalDate date) {
        return db.sql("""
                SELECT p.id, (COALESCE(p.cloturee, false) OR COALESCE(e.cloture, false)
                              OR COALESCE(e.statut, '') IN ('CLOS', 'ARCHIVE')) AS fermee
                FROM periodes_comptables p LEFT JOIN exercices_comptables e ON e.id = p.exercice_id
                WHERE p.organization_id = :org AND CAST(:date AS date) BETWEEN p.date_debut AND p.date_fin
                ORDER BY fermee, p.date_debut DESC LIMIT 1
                """)
            .bind("org", organisationId).bind("date", date)
            .map(l -> new Object[] { l.get("id", UUID.class), l.get("fermee", Boolean.class) }).one()
            .switchIfEmpty(Mono.error(() -> new BusinessException("Aucune période comptable ne couvre le "
                + JOUR.format(date) + ". Créez d'abord l'exercice et ses périodes.")))
            .flatMap(p -> Boolean.TRUE.equals(p[1])
                ? Mono.error(new BusinessException("La période du " + JOUR.format(date) + " est clôturée."))
                : Mono.just((UUID) p[0]));
    }

    /**
     * Compte de l'organisation pour un usage donné, cherché par racine de numéro (ex. 4313 puis 431).
     * Le compte exact (431000 pour 431) passe avant un sous-compte (431300), même s'il faut l'ouvrir
     * depuis le plan comptable. Si rien ne convient, le message dit quel compte créer.
     */
    public Mono<UUID> compte(UUID organisationId, String utilisateur, String usage, String... racines) {
        return Flux.fromArray(racines)
            .concatMap(r -> compteOuvert(organisationId, r, true)
                .switchIfEmpty(Mono.defer(() -> ouvrirDepuisLePlan(organisationId, utilisateur, r, true)))
                .switchIfEmpty(Mono.defer(() -> compteOuvert(organisationId, r, false)))
                .switchIfEmpty(Mono.defer(() -> ouvrirDepuisLePlan(organisationId, utilisateur, r, false))))
            .next()
            .switchIfEmpty(Mono.error(() -> new BusinessException("Il manque le compte " + racines[0]
                + " (" + usage + "). Créez-le dans « Comptes comptables », puis recommencez.")));
    }

    private Mono<UUID> compteOuvert(UUID organisationId, String racine, boolean exact) {
        return db.sql("""
                SELECT id FROM comptes
                WHERE organization_id = :org AND COALESCE(actif, true) AND no_compte ~ :motif
                ORDER BY no_compte LIMIT 1
                """)
            .bind("org", organisationId).bind("motif", motif(racine, exact))
            .map(l -> l.get("id", UUID.class)).one();
    }

    private Mono<UUID> ouvrirDepuisLePlan(UUID organisationId, String utilisateur, String racine, boolean exact) {
        return db.sql("""
                INSERT INTO comptes (id, organization_id, no_compte, libelle, classe, type_compte, solde, actif,
                                     created_by, updated_by)
                SELECT gen_random_uuid(), organization_id, no_compte, libelle, classe, :type, 0, true, :user, :user
                FROM plans_comptables
                WHERE organization_id = :org AND COALESCE(actif, true) AND no_compte ~ :motif
                  AND LENGTH(no_compte) >= 3
                ORDER BY no_compte LIMIT 1
                ON CONFLICT (organization_id, no_compte) DO UPDATE SET actif = true
                RETURNING id
                """)
            .bind("org", organisationId).bind("motif", motif(racine, exact))
            .bind("type", typeDeCompte(racine)).bind("user", utilisateur)
            .map(l -> l.get("id", UUID.class)).one()
            .flatMap(id -> redis.delete("compte:all:" + organisationId).thenReturn(id));
    }

    /** Exact : la racine seule ou complétée de zéros (431, 431000). Sinon : tout compte qui commence ainsi. */
    private static String motif(String racine, boolean exact) {
        return "^" + racine + (exact ? "0*$" : "");
    }

    static String typeDeCompte(String numero) {
        if (numero.startsWith("6") || numero.matches("8[13579].*")) {
            return "CHARGE";
        }
        if (numero.startsWith("7") || numero.startsWith("8")) {
            return "PRODUIT";
        }
        boolean actif = numero.startsWith("2") && !numero.startsWith("28") && !numero.startsWith("29")
            || numero.startsWith("3") || numero.startsWith("41") || numero.startsWith("485")
            || numero.startsWith("476") || numero.startsWith("445") || numero.startsWith("5");
        return actif ? "ACTIF" : "PASSIF";
    }

    private Mono<Void> verifierComptes(UUID organisationId, List<Ligne> lignes) {
        List<UUID> ids = lignes.stream().map(Ligne::compteId).distinct().toList();
        return db.sql("SELECT COUNT(*) AS n FROM comptes WHERE organization_id = :org AND id IN (:ids)")
            .bind("org", organisationId).bind("ids", ids)
            .map(l -> l.get("n", Long.class)).one()
            .flatMap(n -> n == ids.size() ? Mono.empty()
                : Mono.error(new BusinessException("Un des comptes choisis n'existe pas dans cette organisation.")));
    }

    private Mono<UUID> journalOperationsDiverses(UUID organisationId, String utilisateur) {
        return db.sql("""
                SELECT id FROM journaux_comptables
                WHERE organization_id = :org AND COALESCE(actif, true)
                  AND (code_journal = :code OR type_journal = :type)
                ORDER BY (code_journal = :code) DESC, code_journal LIMIT 1
                """)
            .bind("org", organisationId).bind("code", CODE_JOURNAL_OD).bind("type", AppConstants.JournalTypes.GENERAL)
            .map(l -> l.get("id", UUID.class)).one()
            .switchIfEmpty(Mono.defer(() -> db.sql("""
                    INSERT INTO journaux_comptables (id, organization_id, code_journal, libelle, type_journal,
                                                     actif, created_by, updated_by)
                    VALUES (gen_random_uuid(), :org, :code, 'Journal des Opérations Diverses', :type, true, :user, :user)
                    RETURNING id
                    """)
                .bind("org", organisationId).bind("code", CODE_JOURNAL_OD)
                .bind("type", AppConstants.JournalTypes.GENERAL).bind("user", utilisateur)
                .map(l -> l.get("id", UUID.class)).one()));
    }

    private Mono<UUID> inserer(Piece piece, List<Ligne> lignes, UUID periodeId, UUID journalId) {
        UUID id = UUID.randomUUID();
        BigDecimal total = lignes.stream().map(Ligne::debit).reduce(BigDecimal.ZERO, BigDecimal::add);
        String numero = piece.prefixe() + "-" + piece.date().toString().substring(0, 7) + "-"
            + id.toString().substring(0, 8).toUpperCase();
        var insertion = db.sql("""
                INSERT INTO ecritures_comptables
                    (id, organization_id, agence_id, journal_id, periode_id, numero_ecriture, libelle, date_ecriture,
                     montant_total_debit, montant_total_credit, validee, statut, actif, date_validation, validated_by,
                     created_at, updated_at, created_by, updated_by)
                VALUES (:id, :org, COALESCE(agence_courante(), CAST(:agence AS uuid)), :journal, :periode, :numero,
                        :libelle, :date, :total, :total, true, 'VALIDE', true, NOW(), :user, NOW(), NOW(), :user, :user)
                """)
            .bind("id", id).bind("org", piece.organisationId()).bind("journal", journalId).bind("periode", periodeId)
            .bind("numero", numero).bind("libelle", court(piece.libelle())).bind("date", piece.date())
            .bind("total", total).bind("user", piece.utilisateur());
        insertion = piece.agenceId() == null ? insertion.bindNull("agence", UUID.class)
            : insertion.bind("agence", piece.agenceId());
        return insertion.then()
            .thenMany(Flux.fromIterable(lignes).concatMap(l -> insererLigne(piece, id, l)))
            .then(tracer(piece, id))
            .then(redis.delete("ecritures:all:" + piece.organisationId()))
            .thenReturn(id);
    }

    private Mono<Void> insererLigne(Piece piece, UUID ecritureId, Ligne ligne) {
        return db.sql("""
                INSERT INTO details_ecritures
                    (id, organization_id, ecriture_id, compte_id, libelle, sens, montant_debit, montant_credit,
                     date_ecriture, created_at, updated_at, created_by, updated_by)
                VALUES (gen_random_uuid(), :org, :ecriture, :compte, :libelle, :sens, :debit, :credit,
                        CAST(:date AS date), clock_timestamp(), NOW(), :user, :user)
                """)
            .bind("org", piece.organisationId()).bind("ecriture", ecritureId).bind("compte", ligne.compteId())
            .bind("libelle", court(ligne.libelle() != null ? ligne.libelle() : piece.libelle()))
            .bind("sens", ligne.debit().signum() > 0 ? "DEBIT" : "CREDIT")
            .bind("debit", ligne.debit()).bind("credit", ligne.credit())
            .bind("date", piece.date()).bind("user", piece.utilisateur())
            .then();
    }

    private Mono<Void> tracer(Piece piece, UUID ecritureId) {
        return db.sql("""
                INSERT INTO journal_audit (journal_audit_id, organization_id, ecriture_id, action, utilisateur, details,
                                           created_by, updated_by)
                VALUES (gen_random_uuid(), :org, :ecriture, 'ECRITURE_AUTO_GENERATED', :user, :details, :user, :user)
                """)
            .bind("org", piece.organisationId()).bind("ecriture", ecritureId)
            .bind("user", piece.utilisateur()).bind("details", piece.libelle())
            .then();
    }

    private static BigDecimal arrondi(BigDecimal montant) {
        return montant == null ? BigDecimal.ZERO : montant.setScale(2, RoundingMode.HALF_UP);
    }

    private static String court(String texte) {
        return texte.length() <= 255 ? texte : texte.substring(0, 255);
    }
}
