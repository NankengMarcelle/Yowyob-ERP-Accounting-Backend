package com.yowyob.erp.accounting.application.service;

import java.math.BigDecimal;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.format.DateTimeFormatter;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.UUID;

import org.springframework.dao.DuplicateKeyException;
import org.springframework.r2dbc.core.DatabaseClient;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import com.yowyob.erp.accounting.application.service.EcritureSystemeService.Ligne;
import com.yowyob.erp.accounting.application.service.EcritureSystemeService.Piece;
import com.yowyob.erp.accounting.application.service.EcritureSystemeService.Source;
import com.yowyob.erp.accounting.domain.model.AmortissementLigne;
import com.yowyob.erp.accounting.domain.model.Immobilisation;
import com.yowyob.erp.accounting.domain.port.in.ImmobilisationUseCase;
import com.yowyob.erp.accounting.infrastructure.persistence.repository.AmortissementLigneRepository;
import com.yowyob.erp.accounting.infrastructure.persistence.repository.ExerciceComptableRepository;
import com.yowyob.erp.accounting.infrastructure.persistence.repository.ImmobilisationRepository;
import com.yowyob.erp.accounting.infrastructure.web.dto.AmortissementLigneDto;
import com.yowyob.erp.accounting.infrastructure.web.dto.ImmobilisationDto;
import com.yowyob.erp.config.organization.ReactiveOrganizationContext;
import com.yowyob.erp.shared.domain.exception.BusinessException;
import com.yowyob.erp.shared.domain.exception.ResourceNotFoundException;

import lombok.RequiredArgsConstructor;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

/**
 * Immobilisations : fiche du bien, tableau d'amortissement, dotations de l'exercice, cession et
 * mise au rebut. Méthodes : LINEAIRE, DEGRESSIF, UNITES_PRODUCTION.
 */
@Service
@RequiredArgsConstructor
public class ImmobilisationService implements ImmobilisationUseCase {

    private static final DateTimeFormatter JOUR = DateTimeFormatter.ofPattern("dd/MM/yyyy");
    private static final String ACTIF = "ACTIF";
    private static final String CEDE = "CEDE";
    private static final String MISE_AU_REBUT = "MISE_AU_REBUT";
    private static final String UNITES_PRODUCTION = "UNITES_PRODUCTION";

    private final ImmobilisationRepository immoRepository;
    private final AmortissementLigneRepository amortRepository;
    private final ExerciceComptableRepository exerciceRepository;
    private final EcritureSystemeService ecritures;
    private final DatabaseClient db;

    /** Organisation et personne de la requête. */
    private record Contexte(UUID org, String user) {
    }

    private static Mono<Contexte> contexte() {
        return ReactiveOrganizationContext.getOrganizationId()
            .zipWith(ReactiveOrganizationContext.getCurrentUser().defaultIfEmpty("system"), Contexte::new);
    }

    // ── Fiche du bien ──

    @Override
    @Transactional
    public Mono<ImmobilisationDto> create(ImmobilisationDto dto) {
        return contexte().flatMap(c -> {
            verifierFiche(dto);
            Immobilisation immo = new Immobilisation();
            remplir(immo, dto);
            immo.setId(UUID.randomUUID());
            immo.setOrganizationId(c.org());
            immo.setStatut(ACTIF);
            immo.setCreatedBy(c.user());
            immo.setCreatedAt(LocalDateTime.now());
            immo.setUpdatedAt(LocalDateTime.now());
            return verifierComptes(c.org(), dto)
                .then(Mono.defer(() -> immoRepository.save(immo)))
                .onErrorMap(DuplicateKeyException.class, e -> codeDejaPris(dto))
                .flatMap(enregistree -> calculerPlan(enregistree).thenReturn(enregistree))
                .flatMap(this::avecCumul);
        });
    }

    @Override
    public Flux<ImmobilisationDto> findAll() {
        return contexte().flatMapMany(c -> cumuls(c.org()).flatMapMany(cumuls -> immoRepository
            .findByOrganizationId(c.org())
            .sort(Comparator.comparing(Immobilisation::getCode))
            .map(i -> toDto(i, cumuls.getOrDefault(i.getId(), BigDecimal.ZERO)))));
    }

    @Override
    public Flux<ImmobilisationDto> findByStatut(String statut) {
        return findAll().filter(i -> statut.equals(i.getStatut()));
    }

    @Override
    public Mono<ImmobilisationDto> findById(UUID id) {
        return contexte().flatMap(c -> bien(c.org(), id)).flatMap(this::avecCumul);
    }

    @Override
    @Transactional
    public Mono<ImmobilisationDto> update(UUID id, ImmobilisationDto dto) {
        return contexte().flatMap(c -> bienActif(c.org(), id).flatMap(immo -> {
            verifierFiche(dto);
            boolean recalcul = changeLeCalcul(immo, dto);
            return dejaComptabilise(id).flatMap(comptabilise -> {
                if (recalcul && comptabilise) {
                    return Mono.error(new BusinessException("Des amortissements de ce bien sont déjà comptabilisés : "
                        + "sa valeur, sa date, sa durée, sa méthode et ses comptes ne peuvent plus changer."));
                }
                remplir(immo, dto);
                immo.setUpdatedAt(LocalDateTime.now());
                immo.setUpdatedBy(c.user());
                immo.setNotNew();
                return verifierComptes(c.org(), dto)
                    .then(Mono.defer(() -> immoRepository.save(immo)))
                    .onErrorMap(DuplicateKeyException.class, e -> codeDejaPris(dto))
                    .flatMap(e -> recalcul ? calculerPlan(e).thenReturn(e) : Mono.just(e))
                    .flatMap(this::avecCumul);
            });
        }));
    }

    @Override
    @Transactional
    public Mono<Void> delete(UUID id) {
        return contexte().flatMap(c -> bienActif(c.org(), id)).flatMap(immo -> dejaComptabilise(id)
            .flatMap(comptabilise -> comptabilise
                ? Mono.error(new BusinessException(
                    "Impossible de supprimer : des amortissements ont déjà été comptabilisés."))
                : immoRepository.delete(immo)));
    }

    // ── Tableau d'amortissement ──

    @Override
    public Flux<AmortissementLigneDto> getTableauAmortissement(UUID id) {
        return contexte().flatMap(c -> bien(c.org(), id))
            .flatMapMany(immo -> lignes(id)).map(this::toDto);
    }

    @Override
    @Transactional
    public Mono<Void> genererTableauAmortissement(UUID id) {
        return contexte().flatMap(c -> bienActif(c.org(), id)).flatMap(immo -> {
            if (UNITES_PRODUCTION.equals(immo.getMethodeAmortissement())) {
                return Mono.error(new BusinessException(
                    "Pour ce bien, indiquez d'abord la production prévue chaque année."));
            }
            return refuserSiComptabilise(id).then(Mono.defer(() -> calculerPlan(immo)));
        });
    }

    @Override
    @Transactional
    public Mono<Void> genererTableauAmortissementUnitesProduction(UUID id, List<BigDecimal> unitesParAnnee) {
        return contexte().flatMap(c -> bienActif(c.org(), id)).flatMap(immo -> {
            if (!UNITES_PRODUCTION.equals(immo.getMethodeAmortissement())) {
                return Mono.error(new BusinessException("Ce bien ne s'amortit pas selon la production."));
            }
            List<PlanAmortissement.Annuite> plan = PlanAmortissement.unitesProduction(immo.getValeurOrigine(),
                immo.getValeurResiduelle(), immo.getDateAcquisition(), immo.getCapaciteTotaleProduction(), unitesParAnnee);
            return refuserSiComptabilise(id).then(Mono.defer(() -> remplacerPlan(id, plan)));
        });
    }

    private Mono<Void> calculerPlan(Immobilisation immo) {
        BigDecimal valeur = immo.getValeurOrigine();
        BigDecimal residuelle = immo.getValeurResiduelle();
        return switch (immo.getMethodeAmortissement()) {
            case "LINEAIRE" -> remplacerPlan(immo.getId(),
                PlanAmortissement.lineaire(valeur, residuelle, immo.getDureeVie(), immo.getDateAcquisition()));
            case "DEGRESSIF" -> remplacerPlan(immo.getId(), PlanAmortissement.degressif(valeur, residuelle,
                immo.getDureeVie(), immo.getDateAcquisition(), immo.getCoefficientDegressif()));
            // La production de chaque année est donnée ensuite.
            case UNITES_PRODUCTION -> remplacerPlan(immo.getId(), List.of());
            default -> Mono.error(new BusinessException(
                "Méthode d'amortissement inconnue : " + immo.getMethodeAmortissement()));
        };
    }

    private Mono<Void> remplacerPlan(UUID immoId, List<PlanAmortissement.Annuite> plan) {
        return db.sql("DELETE FROM amortissements_lignes WHERE immo_id = :immo").bind("immo", immoId).then()
            .thenMany(Flux.fromIterable(plan).concatMap(a -> db.sql("""
                    INSERT INTO amortissements_lignes (id, immo_id, date_echeance, base_calcul, taux, annuite,
                                                       cumul_amortissement, valeur_nette_comptable, comptabilisee)
                    VALUES (gen_random_uuid(), :immo, :date, :base, :taux, :annuite, :cumul, :nette, false)
                    """)
                .bind("immo", immoId).bind("date", a.dateEcheance()).bind("base", a.base()).bind("taux", a.taux())
                .bind("annuite", a.montant()).bind("cumul", a.cumul()).bind("nette", a.valeurNette()).then()))
            .then();
    }

    // ── Dotations de l'exercice ──

    /** Passe une écriture par bien pour l'exercice, et retourne le nombre de dotations enregistrées. */
    @Override
    @Transactional
    public Mono<Integer> comptabiliserAmortissements(UUID exerciceId) {
        return contexte().flatMap(c -> exerciceRepository.findById(exerciceId)
            .filter(e -> c.org().equals(e.getOrganizationId()))
            .switchIfEmpty(Mono.error(new BusinessException("Exercice introuvable.")))
            .flatMap(exercice -> amortRepository
                .findAComptabiliser(c.org(), exercice.getDate_debut(), exercice.getDate_fin())
                .collectList()
                .flatMapMany(Flux::fromIterable)
                .concatMap(ligne -> bien(c.org(), ligne.getImmoId()).flatMap(immo ->
                    comptabiliserDotation(c, immo, ligne, exerciceId, ligne.getDateEcheance(), ligne.getAnnuite())
                        .thenReturn(ligne)))
                .count().map(Long::intValue)));
    }

    private Mono<Void> comptabiliserDotation(Contexte c, Immobilisation immo, AmortissementLigne ligne,
            UUID exerciceId, LocalDate date, BigDecimal montant) {
        String libelle = "Dotation aux amortissements " + date.getYear() + " - " + immo.getLibelle();
        return agence(immo).flatMap(agence -> ecritures.enregistrer(new Piece(c.org(), date, "AMORT", libelle, c.user(),
                agence.orElse(null), List.of(
                    Ligne.debit(immo.getCompteDotationId(), montant, libelle),
                    Ligne.credit(immo.getCompteAmortId(), montant, libelle)))))
            .flatMap(ecritureId -> {
                ligne.setComptabilisee(true);
                ligne.setEcritureId(ecritureId);
                ligne.setExerciceId(exerciceId);
                return amortRepository.save(ligne);
            })
            .then();
    }

    // ── Sortie du bien ──

    /**
     * Cession : dotation de l'année jusqu'au jour de la vente, sortie du bien (81), puis prix de
     * vente hors taxes (82) au débit du compte 485.
     */
    @Override
    @Transactional
    public Mono<ImmobilisationDto> ceder(UUID id, ImmobilisationDto dto) {
        if (dto.getDateCession() == null || dto.getPrixCession() == null) {
            return Mono.error(new BusinessException("Indiquez la date et le prix de cession."));
        }
        if (dto.getPrixCession().signum() < 0) {
            return Mono.error(new BusinessException("Le prix de cession ne peut pas être négatif."));
        }
        return sortir(id, dto.getDateCession(), dto.getPrixCession(), CEDE);
    }

    /** Mise au rebut : le bien sort des livres sans prix de vente. */
    @Override
    @Transactional
    public Mono<ImmobilisationDto> mettreAuRebut(UUID id, LocalDate date) {
        return sortir(id, date != null ? date : LocalDate.now(), BigDecimal.ZERO, MISE_AU_REBUT);
    }

    private Mono<ImmobilisationDto> sortir(UUID id, LocalDate date, BigDecimal prix, String statut) {
        return contexte().flatMap(c -> bienActif(c.org(), id).flatMap(immo -> {
            if (date.isBefore(immo.getDateAcquisition())) {
                return Mono.error(new BusinessException("Le bien a été acquis le "
                    + JOUR.format(immo.getDateAcquisition()) + " : il ne peut pas sortir avant."));
            }
            return amortirJusquA(c, immo, date)
                .flatMap(cumul -> ecritureDeSortie(c, immo, date, prix, cumul, statut))
                .flatMap(ecritureId -> {
                    immo.setStatut(statut);
                    immo.setDateSortie(date);
                    immo.setPrixCession(prix);
                    immo.setEcritureSortieId(ecritureId);
                    immo.setUpdatedAt(LocalDateTime.now());
                    immo.setUpdatedBy(c.user());
                    immo.setNotNew();
                    return immoRepository.save(immo);
                })
                .flatMap(this::avecCumul);
        }));
    }

    /** Amortit le bien jusqu'au jour de sa sortie, efface les annuités suivantes et retourne le cumul. */
    private Mono<BigDecimal> amortirJusquA(Contexte c, Immobilisation immo, LocalDate sortie) {
        return lignes(immo.getId()).collectList().flatMap(lignes -> {
            boolean amortissable = immo.getValeurOrigine().compareTo(immo.getValeurResiduelle()) > 0;
            if (lignes.isEmpty() && amortissable) {
                return Mono.error(new BusinessException("Calculez d'abord le tableau d'amortissement de ce bien."));
            }
            LocalDate debutAnnee = LocalDate.of(sortie.getYear(), 1, 1);
            LocalDate finAnnee = LocalDate.of(sortie.getYear(), 12, 31);
            BigDecimal cumul = BigDecimal.ZERO;
            AmortissementLigne enCours = null;
            for (AmortissementLigne l : lignes) {
                if (l.isComptabilisee()) {
                    if (l.getDateEcheance().isAfter(finAnnee)) {
                        return Mono.error(new BusinessException("La dotation de " + l.getDateEcheance().getYear()
                            + " est déjà comptabilisée : la date de sortie doit être plus récente."));
                    }
                    cumul = cumul.add(l.getAnnuite());
                } else if (l.getDateEcheance().isBefore(debutAnnee)) {
                    return Mono.error(new BusinessException("Comptabilisez d'abord la dotation de l'année "
                        + l.getDateEcheance().getYear() + " pour ce bien."));
                } else if (!l.getDateEcheance().isAfter(finAnnee)) {
                    enCours = l;
                }
            }
            BigDecimal cumulAvant = cumul;
            Mono<BigDecimal> dotation = enCours == null ? Mono.just(BigDecimal.ZERO)
                : dotationPartielle(c, immo, enCours, cumulAvant, sortie);
            return dotation.flatMap(d -> db
                .sql("DELETE FROM amortissements_lignes WHERE immo_id = :immo AND comptabilisee = false")
                .bind("immo", immo.getId()).then().thenReturn(cumulAvant.add(d)));
        });
    }

    private Mono<BigDecimal> dotationPartielle(Contexte c, Immobilisation immo, AmortissementLigne ligne,
            BigDecimal cumulAvant, LocalDate sortie) {
        BigDecimal montant = ligne.getAnnuite()
            .multiply(PlanAmortissement.partAcquise(immo.getDateAcquisition(), sortie))
            .setScale(2, java.math.RoundingMode.HALF_UP);
        if (montant.signum() == 0) {
            return Mono.just(BigDecimal.ZERO);
        }
        ligne.setDateEcheance(sortie);
        ligne.setAnnuite(montant);
        ligne.setCumulAmortissement(cumulAvant.add(montant));
        ligne.setValeurNetteComptable(immo.getValeurOrigine().subtract(ligne.getCumulAmortissement()));
        return exerciceRepository.findByOrganizationId(c.org())
            .filter(e -> !sortie.isBefore(e.getDate_debut()) && !sortie.isAfter(e.getDate_fin())).next()
            .switchIfEmpty(Mono.error(() -> new BusinessException(
                "Aucun exercice ne couvre le " + JOUR.format(sortie) + ".")))
            .flatMap(e -> comptabiliserDotation(c, immo, ligne, e.getId(), sortie, montant))
            .thenReturn(montant);
    }

    private Mono<UUID> ecritureDeSortie(Contexte c, Immobilisation immo, LocalDate date, BigDecimal prix,
            BigDecimal cumul, String statut) {
        String libelle = (CEDE.equals(statut) ? "Cession - " : "Mise au rebut - ") + immo.getLibelle();
        BigDecimal valeurNette = immo.getValeurOrigine().subtract(cumul);
        Mono<UUID> aucun = Mono.just(new UUID(0, 0));
        return db.sql("SELECT no_compte FROM comptes WHERE id = :id").bind("id", immo.getCompteImmoId())
            .map(l -> l.get("no_compte", String.class)).one()
            .map(ImmobilisationService::famille)
            .flatMap(f -> Mono.zip(
                valeurNette.signum() == 0 ? aucun : ecritures.compte(c.org(), c.user(),
                    "valeur comptable des biens sortis", "81" + f, "81"),
                prix.signum() == 0 ? aucun : ecritures.compte(c.org(), c.user(),
                    "produits des cessions", "82" + f, "82"),
                prix.signum() == 0 ? aucun : ecritures.compte(c.org(), c.user(),
                    "créances sur cessions d'immobilisations", "485"),
                agence(immo)))
            .flatMap(t -> {
                List<Ligne> lignes = new ArrayList<>();
                lignes.add(Ligne.debit(immo.getCompteAmortId(), cumul, "Reprise des amortissements"));
                lignes.add(Ligne.debit(t.getT1(), valeurNette, "Valeur nette du bien sorti"));
                lignes.add(Ligne.credit(immo.getCompteImmoId(), immo.getValeurOrigine(), "Sortie du bien"));
                lignes.add(Ligne.debit(t.getT3(), prix, "Prix de cession à encaisser"));
                lignes.add(Ligne.credit(t.getT2(), prix, "Prix de cession"));
                return ecritures.enregistrer(new Piece(c.org(), date, CEDE.equals(statut) ? "CESSION" : "REBUT",
                    libelle, c.user(), t.getT4().orElse(null), lignes));
            });
    }

    /** Fin des comptes 81/82 selon la nature du bien : 1 incorporel, 2 corporel, 6 financier. */
    static String famille(String numeroCompteImmo) {
        if (numeroCompteImmo.startsWith("20") || numeroCompteImmo.startsWith("21")) {
            return "1";
        }
        return numeroCompteImmo.startsWith("26") || numeroCompteImmo.startsWith("27") ? "6" : "2";
    }

    // ── Utilitaires ──

    private Mono<java.util.Optional<UUID>> agence(Immobilisation immo) {
        return ecritures.agenceDe(Source.IMMOBILISATION, immo.getId())
            .map(java.util.Optional::of).defaultIfEmpty(java.util.Optional.empty());
    }

    private Mono<Immobilisation> bien(UUID org, UUID id) {
        return immoRepository.findById(id).filter(i -> org.equals(i.getOrganizationId()))
            .switchIfEmpty(Mono.error(new ResourceNotFoundException("Immobilisation", id.toString())));
    }

    private Mono<Immobilisation> bienActif(UUID org, UUID id) {
        return bien(org, id).flatMap(i -> ACTIF.equals(i.getStatut()) ? Mono.just(i)
            : Mono.error(new BusinessException("Ce bien est déjà sorti (cédé ou mis au rebut).")));
    }

    private Flux<AmortissementLigne> lignes(UUID immoId) {
        return amortRepository.findByImmoId(immoId).sort(Comparator.comparing(AmortissementLigne::getDateEcheance));
    }

    private Mono<Boolean> dejaComptabilise(UUID immoId) {
        return amortRepository.findByImmoId(immoId).filter(AmortissementLigne::isComptabilisee).hasElements();
    }

    private Mono<Void> refuserSiComptabilise(UUID immoId) {
        return dejaComptabilise(immoId).flatMap(c -> c
            ? Mono.error(new BusinessException("Impossible de recalculer : des dotations sont déjà comptabilisées."))
            : Mono.empty());
    }

    private Mono<java.util.Map<UUID, BigDecimal>> cumuls(UUID org) {
        return db.sql("""
                SELECT l.immo_id, SUM(l.annuite) AS cumul FROM amortissements_lignes l
                JOIN immobilisations i ON i.id = l.immo_id
                WHERE i.organization_id = :org AND l.comptabilisee GROUP BY l.immo_id
                """).bind("org", org)
            .map(l -> java.util.Map.entry(l.get("immo_id", UUID.class), l.get("cumul", BigDecimal.class))).all()
            .collectMap(java.util.Map.Entry::getKey, java.util.Map.Entry::getValue);
    }

    private Mono<ImmobilisationDto> avecCumul(Immobilisation immo) {
        return amortRepository.findByImmoId(immo.getId()).filter(AmortissementLigne::isComptabilisee)
            .map(AmortissementLigne::getAnnuite).reduce(BigDecimal.ZERO, BigDecimal::add)
            .map(cumul -> toDto(immo, cumul));
    }

    private Mono<Void> verifierComptes(UUID org, ImmobilisationDto dto) {
        return db.sql("""
                SELECT id, no_compte FROM comptes WHERE organization_id = :org AND id IN (:ids)
                """).bind("org", org)
            .bind("ids", List.of(dto.getCompteImmoId(), dto.getCompteAmortId(), dto.getCompteDotationId()))
            .map(l -> java.util.Map.entry(l.get("id", UUID.class), l.get("no_compte", String.class))).all()
            .collectMap(java.util.Map.Entry::getKey, java.util.Map.Entry::getValue)
            .flatMap(numeros -> {
                if (!numeros.containsKey(dto.getCompteImmoId()) || !numeros.containsKey(dto.getCompteAmortId())
                    || !numeros.containsKey(dto.getCompteDotationId())) {
                    return Mono.error(new BusinessException(
                        "Un des comptes choisis n'existe pas dans cette organisation."));
                }
                if (numeros.size() < 3) {
                    return Mono.error(new BusinessException(
                        "Choisissez trois comptes différents : le bien, ses amortissements et la dotation."));
                }
                return Mono.empty();
            });
    }

    private static void verifierFiche(ImmobilisationDto dto) {
        BigDecimal residuelle = dto.getValeurResiduelle();
        if (residuelle != null && (residuelle.signum() < 0 || residuelle.compareTo(dto.getValeurOrigine()) > 0)) {
            throw new BusinessException("La valeur résiduelle doit être comprise entre 0 et la valeur d'origine.");
        }
    }

    private static boolean changeLeCalcul(Immobilisation immo, ImmobilisationDto dto) {
        return !memeMontant(immo.getValeurOrigine(), dto.getValeurOrigine())
            || !memeMontant(immo.getValeurResiduelle(), dto.getValeurResiduelle())
            || !memeMontant(immo.getCoefficientDegressif(), dto.getCoefficientDegressif())
            || !memeMontant(immo.getCapaciteTotaleProduction(), dto.getCapaciteTotaleProduction())
            || !immo.getDureeVie().equals(dto.getDureeVie())
            || !immo.getDateAcquisition().equals(dto.getDateAcquisition())
            || !immo.getMethodeAmortissement().equals(methode(dto))
            || !immo.getCompteImmoId().equals(dto.getCompteImmoId())
            || !immo.getCompteAmortId().equals(dto.getCompteAmortId())
            || !immo.getCompteDotationId().equals(dto.getCompteDotationId());
    }

    private static boolean memeMontant(BigDecimal a, BigDecimal b) {
        return orZero(a).compareTo(orZero(b)) == 0;
    }

    private static BigDecimal orZero(BigDecimal v) {
        return v != null ? v : BigDecimal.ZERO;
    }

    private static String methode(ImmobilisationDto dto) {
        return dto.getMethodeAmortissement() != null ? dto.getMethodeAmortissement() : "LINEAIRE";
    }

    private static BusinessException codeDejaPris(ImmobilisationDto dto) {
        return new BusinessException("Le code « " + dto.getCode() + " » est déjà utilisé par un autre bien.");
    }

    private static void remplir(Immobilisation immo, ImmobilisationDto dto) {
        immo.setCode(dto.getCode().trim());
        immo.setLibelle(dto.getLibelle().trim());
        immo.setDateAcquisition(dto.getDateAcquisition());
        immo.setValeurOrigine(dto.getValeurOrigine());
        immo.setValeurResiduelle(orZero(dto.getValeurResiduelle()));
        immo.setDureeVie(dto.getDureeVie());
        immo.setMethodeAmortissement(methode(dto));
        immo.setCoefficientDegressif(dto.getCoefficientDegressif());
        immo.setCapaciteTotaleProduction(dto.getCapaciteTotaleProduction());
        immo.setCompteImmoId(dto.getCompteImmoId());
        immo.setCompteAmortId(dto.getCompteAmortId());
        immo.setCompteDotationId(dto.getCompteDotationId());
    }

    private AmortissementLigneDto toDto(AmortissementLigne l) {
        return AmortissementLigneDto.builder()
            .id(l.getId()).immoId(l.getImmoId()).dateEcheance(l.getDateEcheance()).baseCalcul(l.getBaseCalcul())
            .taux(l.getTaux()).annuite(l.getAnnuite()).cumulAmortissement(l.getCumulAmortissement())
            .valeurNetteComptable(l.getValeurNetteComptable()).comptabilisee(l.isComptabilisee())
            .ecritureId(l.getEcritureId()).build();
    }

    private ImmobilisationDto toDto(Immobilisation e, BigDecimal cumul) {
        return ImmobilisationDto.builder()
            .id(e.getId()).code(e.getCode()).libelle(e.getLibelle()).dateAcquisition(e.getDateAcquisition())
            .valeurOrigine(e.getValeurOrigine()).valeurResiduelle(e.getValeurResiduelle()).dureeVie(e.getDureeVie())
            .methodeAmortissement(e.getMethodeAmortissement()).coefficientDegressif(e.getCoefficientDegressif())
            .capaciteTotaleProduction(e.getCapaciteTotaleProduction()).compteImmoId(e.getCompteImmoId())
            .compteAmortId(e.getCompteAmortId()).compteDotationId(e.getCompteDotationId()).statut(e.getStatut())
            .dateCession(e.getDateSortie()).prixCession(e.getPrixCession()).ecritureSortieId(e.getEcritureSortieId())
            .cumulAmortissements(cumul)
            .valeurNette(ACTIF.equals(e.getStatut()) ? e.getValeurOrigine().subtract(cumul) : BigDecimal.ZERO)
            .createdAt(e.getCreatedAt()).updatedAt(e.getUpdatedAt()).createdBy(e.getCreatedBy()).build();
    }
}
