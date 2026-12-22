package com.yowyob.erp.accounting.application.service;
import com.yowyob.erp.accounting.domain.port.in.RegularisationUseCase;

import java.time.LocalDate;
import java.time.LocalDateTime;
import java.util.List;
import java.util.UUID;

import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Service;
import org.springframework.transaction.ReactiveTransactionManager;
import org.springframework.transaction.annotation.Transactional;
import org.springframework.transaction.reactive.TransactionalOperator;

import com.yowyob.erp.accounting.application.service.EcritureSystemeService.Ligne;
import com.yowyob.erp.accounting.application.service.EcritureSystemeService.Piece;
import com.yowyob.erp.accounting.infrastructure.web.dto.RegularisationDto;
import com.yowyob.erp.accounting.domain.model.RegularisationComptable;
import com.yowyob.erp.accounting.domain.model.StatutRegularisation;
import com.yowyob.erp.accounting.domain.model.TypeRegularisation;
import com.yowyob.erp.accounting.infrastructure.persistence.repository.CompteRepository;
import com.yowyob.erp.accounting.infrastructure.persistence.repository.PeriodeComptableRepository;
import com.yowyob.erp.accounting.infrastructure.persistence.repository.RegularisationRepository;
import com.yowyob.erp.shared.domain.exception.BusinessException;
import com.yowyob.erp.shared.domain.exception.ResourceNotFoundException;
import com.yowyob.erp.config.organization.ReactiveOrganizationContext;

import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

/**
 * Gestion des régularisations de fin de période OHADA.
 *
 * Quatre types pris en charge :
 *   CCA (476)     — Charges Constatées d'Avance
 *   PCA (477)     — Produits Constatés d'Avance
 *   CAP (408/428/448) — Charges À Payer
 *   PAR (418/438) — Produits À Recevoir
 *
 * Flux :
 *   1. createRegularisation() → écriture initiale + date d'extourne = 1er jour période suivante
 *   2. extournerRegularisation() (manuelle ou automatique) → écriture inverse
 *   3. Job planifié @Scheduled → extourne automatique de toutes les régularisations dues
 */
@Service
@RequiredArgsConstructor
@Slf4j
public class RegularisationService implements RegularisationUseCase {

    private final RegularisationRepository regularisationRepository;
    private final CompteRepository compteRepository;
    private final PeriodeComptableRepository periodeRepository;
    private final EcritureSystemeService ecritures;
    private final ReactiveTransactionManager transactions;

    // ────────────────────────────────────────────────
    // CRÉATION
    // ────────────────────────────────────────────────

    @Transactional
    public Mono<RegularisationDto> createRegularisation(RegularisationDto dto) {
        return ReactiveOrganizationContext.getOrganizationId()
            .zipWith(ReactiveOrganizationContext.getCurrentUser().defaultIfEmpty("system"))
            .flatMap(tuple -> {
                UUID orgId = tuple.getT1();
                String user = tuple.getT2();
                return periodeRepository.findByOrganization_IdAndId(orgId, dto.getPeriodeId())
                    .switchIfEmpty(Mono.error(new BusinessException("Période comptable introuvable.")))
                    .flatMap(periode -> {
                        if (dto.getDateRegularisation().isBefore(periode.getDate_debut())
                            || dto.getDateRegularisation().isAfter(periode.getDate_fin())) {
                            return Mono.error(new BusinessException(
                                "La date de régularisation doit être dans la période choisie."));
                        }
                        RegularisationComptable entity = RegularisationComptable.builder()
                            .id(UUID.randomUUID())
                            .organizationId(orgId)
                            .typeRegularisation(dto.getTypeRegularisation())
                            .statut(StatutRegularisation.ACTIVE)
                            .periodeId(dto.getPeriodeId())
                            .dateRegularisation(dto.getDateRegularisation())
                            .compteChargeProduitId(dto.getCompteChargeProduitId())
                            .compteRegularisationId(dto.getCompteRegularisationId())
                            .montant(dto.getMontant())
                            .libelle(dto.getLibelle())
                            .notes(dto.getNotes())
                            // L'extourne tombe le premier jour de la période suivante.
                            .dateExtourne(periode.getDate_fin().plusDays(1))
                            .createdAt(LocalDateTime.now())
                            .updatedAt(LocalDateTime.now())
                            .createdBy(user)
                            .build();
                        return verifierComptes(entity)
                            .then(Mono.defer(() -> ecritures.enregistrer(ecritureInitiale(entity, user))))
                            .flatMap(ecritureId -> {
                                entity.setEcritureInitialeId(ecritureId);
                                return regularisationRepository.save(entity);
                            })
                            .map(this::toDto);
                    });
            });
    }

    /** Une charge se régularise avec un compte de classe 6, un produit avec un compte de classe 7. */
    private Mono<Void> verifierComptes(RegularisationComptable reg) {
        boolean charge = reg.getTypeRegularisation() == TypeRegularisation.CCA
            || reg.getTypeRegularisation() == TypeRegularisation.CAP;
        return numero(reg, reg.getCompteChargeProduitId()).zipWith(numero(reg, reg.getCompteRegularisationId()))
            .flatMap(n -> {
                if (!n.getT1().startsWith(charge ? "6" : "7")) {
                    return Mono.error(new BusinessException(charge
                        ? "Choisissez un compte de charge (classe 6)." : "Choisissez un compte de produit (classe 7)."));
                }
                return n.getT2().startsWith("4") ? Mono.<Void>empty()
                    : Mono.error(new BusinessException("Le compte de régularisation doit être un compte de classe 4."));
            });
    }

    private Mono<String> numero(RegularisationComptable reg, UUID compteId) {
        return compteRepository.findById(compteId)
            .filter(c -> reg.getOrganizationId().equals(c.getOrganizationId()))
            .map(com.yowyob.erp.accounting.domain.model.Compte::getNo_compte)
            .switchIfEmpty(Mono.error(new BusinessException(
                "Un des comptes choisis n'existe pas dans cette organisation.")));
    }

    // ────────────────────────────────────────────────
    // LECTURE
    // ────────────────────────────────────────────────

    public Flux<RegularisationDto> getAll() {
        return ReactiveOrganizationContext.getOrganizationId()
            .flatMapMany(orgId -> regularisationRepository.findByOrganizationId(orgId)
                .map(this::toDto));
    }

    public Mono<RegularisationDto> getById(UUID id) {
        return ReactiveOrganizationContext.getOrganizationId()
            .flatMap(orgId -> regularisationRepository.findByOrganizationIdAndId(orgId, id)
                .switchIfEmpty(Mono.error(new ResourceNotFoundException("Régularisation introuvable : " + id)))
                .map(this::toDto));
    }

    public Flux<RegularisationDto> getByPeriode(UUID periodeId) {
        return ReactiveOrganizationContext.getOrganizationId()
            .flatMapMany(orgId -> regularisationRepository.findByOrganizationIdAndPeriodeId(orgId, periodeId)
                .map(this::toDto));
    }

    public Flux<RegularisationDto> getByType(TypeRegularisation type) {
        return ReactiveOrganizationContext.getOrganizationId()
            .flatMapMany(orgId -> regularisationRepository.findByOrganizationIdAndType(orgId, type.name())
                .map(this::toDto));
    }

    public Flux<RegularisationDto> getByStatut(StatutRegularisation statut) {
        return ReactiveOrganizationContext.getOrganizationId()
            .flatMapMany(orgId -> regularisationRepository.findByOrganizationIdAndStatut(orgId, statut.name())
                .map(this::toDto));
    }

    // ────────────────────────────────────────────────
    // EXTOURNE MANUELLE
    // ────────────────────────────────────────────────

    @Transactional
    public Mono<RegularisationDto> extourner(UUID id) {
        return ReactiveOrganizationContext.getOrganizationId()
            .zipWith(ReactiveOrganizationContext.getCurrentUser().defaultIfEmpty("system"))
            .flatMap(tuple -> {
                UUID orgId = tuple.getT1();
                String user = tuple.getT2();
                return regularisationRepository.findByOrganizationIdAndId(orgId, id)
                    .switchIfEmpty(Mono.error(new ResourceNotFoundException("Régularisation introuvable : " + id)))
                    .flatMap(reg -> appliquerExtourne(reg, orgId, user))
                    .map(this::toDto);
            });
    }

    /**
     * Extourne toutes les régularisations actives dont la date d'extourne est arrivée
     * pour une organisation donnée. Appelable manuellement à l'ouverture d'une nouvelle période.
     */
    public Mono<Long> extournerDues(UUID orgId, String user) {
        return extournerChacune(regularisationRepository.findDuesForExtourne(orgId, LocalDate.now()), user);
    }

    /** Chaque régularisation a sa propre transaction : une période manquante n'empêche pas les autres. */
    private Mono<Long> extournerChacune(Flux<RegularisationComptable> dues, String user) {
        TransactionalOperator transaction = TransactionalOperator.create(transactions);
        return dues.collectList().flatMapMany(Flux::fromIterable)
            .concatMap(reg -> transaction.transactional(appliquerExtourne(reg, reg.getOrganizationId(), user))
                .onErrorResume(e -> {
                    log.warn("Extourne de la régularisation {} reportée : {}", reg.getId(), e.getMessage());
                    return Mono.empty();
                }))
            .count();
    }

    // ────────────────────────────────────────────────
    // ANNULATION
    // ────────────────────────────────────────────────

    @Transactional
    public Mono<Void> annuler(UUID id) {
        return ReactiveOrganizationContext.getOrganizationId()
            .zipWith(ReactiveOrganizationContext.getCurrentUser().defaultIfEmpty("system"))
            .flatMap(tuple -> {
                UUID orgId = tuple.getT1();
                String user = tuple.getT2();
                return regularisationRepository.findByOrganizationIdAndId(orgId, id)
                    .switchIfEmpty(Mono.error(new ResourceNotFoundException("Régularisation introuvable : " + id)))
                    .flatMap(reg -> {
                        if (reg.getStatut() != StatutRegularisation.ACTIVE) {
                            return Mono.error(new BusinessException(
                                "Seule une régularisation ACTIVE peut être annulée (statut actuel : " + reg.getStatut() + ")"));
                        }
                        // L'écriture passée à la création est annulée par son inverse, à la même date.
                        return ecritures.contrepasser(orgId, reg.getEcritureInitialeId(), reg.getDateRegularisation(),
                                "REG-ANN", "Annulation - " + reg.getLibelle(), user)
                            .flatMap(ecritureId -> {
                                reg.setStatut(StatutRegularisation.ANNULEE);
                                reg.setUpdatedAt(LocalDateTime.now());
                                reg.setUpdatedBy(user);
                                reg.setNotNew();
                                return regularisationRepository.save(reg);
                            })
                            .then();
                    });
            });
    }

    // ────────────────────────────────────────────────
    // JOB AUTOMATIQUE — s'exécute chaque jour à 01h00
    // ────────────────────────────────────────────────

    @Scheduled(cron = "0 0 1 * * *")
    public void jobExtourneAutomatique() {
        log.info("⏰ Démarrage du job d'extourne automatique des régularisations...");
        extournerChacune(regularisationRepository.findAllDuesForExtourne(LocalDate.now()), "system-job")
            .subscribe(
                count -> log.info("⏰ Job terminé : {} régularisation(s) extournée(s)", count),
                error -> log.error("⏰ Erreur dans le job d'extourne automatique : {}", error.getMessage())
            );
    }

    // ────────────────────────────────────────────────
    // LOGIQUE INTERNE
    // ────────────────────────────────────────────────

    private Mono<RegularisationComptable> appliquerExtourne(RegularisationComptable reg, UUID orgId, String user) {
        if (reg.getStatut() != StatutRegularisation.ACTIVE) {
            return Mono.error(new BusinessException("Cette régularisation est déjà extournée ou annulée."));
        }
        return ecritures.contrepasser(orgId, reg.getEcritureInitialeId(), reg.getDateExtourne(), "EXTOURNE",
                "Extourne " + reg.getTypeRegularisation() + " - " + reg.getLibelle(), user)
            .flatMap(ecritureExtourneId -> {
                reg.setEcritureExtourneId(ecritureExtourneId);
                reg.setStatut(StatutRegularisation.EXTOURNEE);
                reg.setExtourneePar(user);
                reg.setDateExtourneEffective(LocalDateTime.now());
                reg.setUpdatedAt(LocalDateTime.now());
                reg.setUpdatedBy(user);
                reg.setNotNew();
                return regularisationRepository.save(reg);
            });
    }

    /**
     * Écriture passée à la création :
     *   CCA : débit 476 / crédit 6xx        PCA : débit 7xx / crédit 477
     *   CAP : débit 6xx / crédit 408, 428…  PAR : débit 418, 428… / crédit 7xx
     */
    private Piece ecritureInitiale(RegularisationComptable reg, String user) {
        String libelle = reg.getTypeRegularisation() + " - " + reg.getLibelle();
        boolean regularisationAuDebit = reg.getTypeRegularisation() == TypeRegularisation.CCA
            || reg.getTypeRegularisation() == TypeRegularisation.PAR;
        UUID debit = regularisationAuDebit ? reg.getCompteRegularisationId() : reg.getCompteChargeProduitId();
        UUID credit = regularisationAuDebit ? reg.getCompteChargeProduitId() : reg.getCompteRegularisationId();
        return new Piece(reg.getOrganizationId(), reg.getDateRegularisation(), "REG", libelle, user, null, List.of(
            Ligne.debit(debit, reg.getMontant(), libelle), Ligne.credit(credit, reg.getMontant(), libelle)));
    }

    // ────────────────────────────────────────────────
    // MAPPING
    // ────────────────────────────────────────────────

    private RegularisationDto toDto(RegularisationComptable e) {
        return RegularisationDto.builder()
            .id(e.getId())
            .typeRegularisation(e.getTypeRegularisation())
            .statut(e.getStatut())
            .periodeId(e.getPeriodeId())
            .dateRegularisation(e.getDateRegularisation())
            .compteChargeProduitId(e.getCompteChargeProduitId())
            .compteRegularisationId(e.getCompteRegularisationId())
            .montant(e.getMontant())
            .libelle(e.getLibelle())
            .notes(e.getNotes())
            .ecritureInitialeId(e.getEcritureInitialeId())
            .dateExtourne(e.getDateExtourne())
            .ecritureExtourneId(e.getEcritureExtourneId())
            .extourneePar(e.getExtourneePar())
            .dateExtourneEffective(e.getDateExtourneEffective())
            .createdAt(e.getCreatedAt())
            .updatedAt(e.getUpdatedAt())
            .createdBy(e.getCreatedBy())
            .updatedBy(e.getUpdatedBy())
            .build();
    }
}
