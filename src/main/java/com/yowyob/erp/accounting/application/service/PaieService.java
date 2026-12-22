package com.yowyob.erp.accounting.application.service;

import java.math.BigDecimal;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.format.DateTimeFormatter;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.Optional;
import java.util.UUID;

import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import com.yowyob.erp.accounting.application.service.EcritureSystemeService.Ligne;
import com.yowyob.erp.accounting.application.service.EcritureSystemeService.Piece;
import com.yowyob.erp.accounting.application.service.EcritureSystemeService.Source;
import com.yowyob.erp.accounting.domain.model.ExerciceComptable;
import com.yowyob.erp.accounting.domain.model.LignePaie;
import com.yowyob.erp.accounting.domain.port.in.PaieUseCase;
import com.yowyob.erp.accounting.infrastructure.persistence.repository.ExerciceComptableRepository;
import com.yowyob.erp.accounting.infrastructure.persistence.repository.LignePaieRepository;
import com.yowyob.erp.accounting.infrastructure.web.dto.LignePaieDto;
import com.yowyob.erp.config.organization.ReactiveOrganizationContext;
import com.yowyob.erp.shared.domain.exception.BusinessException;
import com.yowyob.erp.shared.domain.exception.ResourceNotFoundException;

import lombok.RequiredArgsConstructor;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

/**
 * Paie du mois, saisie en totaux, et son écriture comptable.
 *
 * <p>Écriture passée au dernier jour du mois (plan SYSCOHADA) :</p>
 * <pre>
 *   D 6611 Salaires bruts
 *     C 4313 CNPS retenue aux salariés
 *     C 4472 Impôt sur les salaires (IRPP)
 *     C 4286 Autres retenues à reverser
 *     C 422  Salaires nets à payer
 *   D 6641 Charges sociales de l'employeur
 *     C 431  CNPS part employeur
 *     C 433  Autres charges patronales
 * </pre>
 */
@Service
@RequiredArgsConstructor
public class PaieService implements PaieUseCase {

    private static final String BROUILLON = "BROUILLON";
    private static final String COMPTABILISE = "COMPTABILISE";
    private static final DateTimeFormatter MOIS = DateTimeFormatter.ofPattern("MMMM yyyy", Locale.FRENCH);

    private final LignePaieRepository paieRepository;
    private final ExerciceComptableRepository exerciceRepository;
    private final EcritureSystemeService ecritures;

    private record Contexte(UUID org, String user) {
    }

    private static Mono<Contexte> contexte() {
        return ReactiveOrganizationContext.getOrganizationId()
            .zipWith(ReactiveOrganizationContext.getCurrentUser().defaultIfEmpty("system"), Contexte::new);
    }

    @Override
    @Transactional
    public Mono<LignePaieDto> create(LignePaieDto dto) {
        return contexte().flatMap(c -> {
            LignePaie paie = LignePaie.builder().id(UUID.randomUUID()).organizationId(c.org()).statut(BROUILLON)
                .createdAt(LocalDateTime.now()).createdBy(c.user()).build();
            return enregistrer(c, paie, dto);
        });
    }

    @Override
    @Transactional
    public Mono<LignePaieDto> update(UUID id, LignePaieDto dto) {
        return contexte().flatMap(c -> paie(c.org(), id).flatMap(paie -> {
            if (COMPTABILISE.equals(paie.getStatut())) {
                return Mono.error(new BusinessException(
                    "Cette paie est comptabilisée : annulez d'abord sa comptabilisation pour la modifier."));
            }
            paie.setNotNew();
            return enregistrer(c, paie, dto);
        }));
    }

    private Mono<LignePaieDto> enregistrer(Contexte c, LignePaie paie, LignePaieDto dto) {
        BigDecimal net = net(dto);
        LocalDate finDeMois = dto.getMoisPaie().withDayOfMonth(dto.getMoisPaie().lengthOfMonth());
        return exercice(c.org(), finDeMois).flatMap(exercice -> {
            paie.setExerciceId(exercice.getId());
            paie.setMoisPaie(finDeMois);
            paie.setLibelle(dto.getLibelle());
            paie.setSalaireBrutTotal(dto.getSalaireBrutTotal());
            paie.setRetenueCnpsSalarie(orZero(dto.getRetenueCnpsSalarie()));
            paie.setRetenueIrpp(orZero(dto.getRetenueIrpp()));
            paie.setAutresRetenues(orZero(dto.getAutresRetenues()));
            paie.setSalaireNetTotal(net);
            paie.setChargePatronaleCnps(orZero(dto.getChargePatronaleCnps()));
            paie.setAutresChargesPatronales(orZero(dto.getAutresChargesPatronales()));
            paie.setUpdatedAt(LocalDateTime.now());
            paie.setUpdatedBy(c.user());
            return paieRepository.save(paie).map(this::toDto);
        });
    }

    @Override
    @Transactional
    public Mono<Void> delete(UUID id) {
        return contexte().flatMap(c -> paie(c.org(), id)).flatMap(paie -> COMPTABILISE.equals(paie.getStatut())
            ? Mono.error(new BusinessException("Impossible de supprimer une paie comptabilisée."))
            : paieRepository.delete(paie));
    }

    @Override
    public Mono<LignePaieDto> findById(UUID id) {
        return contexte().flatMap(c -> paie(c.org(), id)).map(this::toDto);
    }

    @Override
    public Flux<LignePaieDto> findAll() {
        return contexte().flatMapMany(c -> paieRepository.findByOrganizationId(c.org()))
            .sort((a, b) -> b.getMoisPaie().compareTo(a.getMoisPaie())).map(this::toDto);
    }

    @Override
    public Flux<LignePaieDto> findByExercice(UUID exerciceId) {
        return contexte().flatMapMany(c -> paieRepository.findByOrganizationIdAndExerciceId(c.org(), exerciceId))
            .map(this::toDto);
    }

    @Override
    public Flux<LignePaieDto> findByPeriode(UUID periodeId) {
        return contexte().flatMapMany(c -> paieRepository.findByOrganizationIdAndPeriodeId(c.org(), periodeId))
            .map(this::toDto);
    }

    @Override
    @Transactional
    public Mono<LignePaieDto> comptabiliser(UUID id) {
        return contexte().flatMap(c -> paie(c.org(), id).flatMap(paie -> {
            if (COMPTABILISE.equals(paie.getStatut())) {
                return Mono.error(new BusinessException("Cette paie est déjà comptabilisée."));
            }
            return ecritures.periodeOuverte(c.org(), paie.getMoisPaie())
                .flatMap(periodeId -> lignes(c, paie).collectList()
                    .flatMap(lignes -> agence(paie).flatMap(agence -> ecritures.enregistrer(new Piece(c.org(),
                        paie.getMoisPaie(), "PAIE", "Paie de " + MOIS.format(paie.getMoisPaie())
                            + (paie.getLibelle() == null || paie.getLibelle().isBlank() ? "" : " - " + paie.getLibelle()),
                        c.user(), agence.orElse(null), lignes))))
                    .flatMap(ecritureId -> marquer(c, paie, COMPTABILISE, ecritureId, periodeId)));
        }));
    }

    @Override
    @Transactional
    public Mono<LignePaieDto> annulerComptabilisation(UUID id) {
        return contexte().flatMap(c -> paie(c.org(), id).flatMap(paie -> {
            if (!COMPTABILISE.equals(paie.getStatut())) {
                return Mono.error(new BusinessException("Cette paie n'est pas comptabilisée."));
            }
            return ecritures.contrepasser(c.org(), paie.getEcritureId(), paie.getMoisPaie(), "PAIE-ANN",
                    "Annulation - paie de " + MOIS.format(paie.getMoisPaie()), c.user())
                .then(Mono.defer(() -> marquer(c, paie, BROUILLON, null, null)));
        }));
    }

    private Mono<LignePaieDto> marquer(Contexte c, LignePaie paie, String statut, UUID ecritureId, UUID periodeId) {
        paie.setStatut(statut);
        paie.setEcritureId(ecritureId);
        paie.setPeriodeId(periodeId);
        paie.setUpdatedAt(LocalDateTime.now());
        paie.setUpdatedBy(c.user());
        paie.setNotNew();
        return paieRepository.save(paie).map(this::toDto);
    }

    private Flux<Ligne> lignes(Contexte c, LignePaie p) {
        BigDecimal chargesEmployeur = p.getChargePatronaleCnps().add(p.getAutresChargesPatronales());
        List<Mono<Ligne>> lignes = new ArrayList<>();
        ajouter(lignes, c, true, p.getSalaireBrutTotal(), "Salaires bruts", "6611", "661");
        ajouter(lignes, c, false, p.getRetenueCnpsSalarie(), "CNPS retenue aux salariés", "4313", "431");
        ajouter(lignes, c, false, p.getRetenueIrpp(), "Impôt sur les salaires (IRPP)", "4472", "447");
        ajouter(lignes, c, false, p.getAutresRetenues(), "Autres retenues à reverser", "4286", "428");
        ajouter(lignes, c, false, p.getSalaireNetTotal(), "Salaires nets à payer", "422");
        ajouter(lignes, c, true, chargesEmployeur, "Charges sociales de l'employeur", "6641", "664");
        ajouter(lignes, c, false, p.getChargePatronaleCnps(), "CNPS part employeur", "431");
        ajouter(lignes, c, false, p.getAutresChargesPatronales(), "Autres charges patronales", "433", "431");
        return Flux.fromIterable(lignes).concatMap(l -> l);
    }

    private void ajouter(List<Mono<Ligne>> lignes, Contexte c, boolean debit, BigDecimal montant, String usage,
            String... racines) {
        if (montant.signum() > 0) {
            lignes.add(ecritures.compte(c.org(), c.user(), usage, racines)
                .map(compte -> debit ? Ligne.debit(compte, montant, usage) : Ligne.credit(compte, montant, usage)));
        }
    }

    /** Net à payer = brut moins les retenues. Il est toujours calculé ici : l'écriture en dépend. */
    static BigDecimal net(LignePaieDto dto) {
        for (BigDecimal m : new BigDecimal[] { dto.getRetenueCnpsSalarie(), dto.getRetenueIrpp(),
            dto.getAutresRetenues(), dto.getChargePatronaleCnps(), dto.getAutresChargesPatronales() }) {
            if (m != null && m.signum() < 0) {
                throw new BusinessException("Les montants de la paie ne peuvent pas être négatifs.");
            }
        }
        BigDecimal net = dto.getSalaireBrutTotal().subtract(orZero(dto.getRetenueCnpsSalarie()))
            .subtract(orZero(dto.getRetenueIrpp())).subtract(orZero(dto.getAutresRetenues()));
        if (net.signum() < 0) {
            throw new BusinessException("Les retenues dépassent le salaire brut.");
        }
        return net;
    }

    private Mono<ExerciceComptable> exercice(UUID org, LocalDate date) {
        return exerciceRepository.findByOrganizationId(org)
            .filter(e -> !date.isBefore(e.getDate_debut()) && !date.isAfter(e.getDate_fin())).next()
            .switchIfEmpty(Mono.error(() -> new BusinessException(
                "Aucun exercice comptable ne couvre " + MOIS.format(date) + ".")));
    }

    private Mono<Optional<UUID>> agence(LignePaie paie) {
        return ecritures.agenceDe(Source.PAIE, paie.getId()).map(Optional::of).defaultIfEmpty(Optional.empty());
    }

    private Mono<LignePaie> paie(UUID org, UUID id) {
        return paieRepository.findByOrganizationIdAndId(org, id)
            .switchIfEmpty(Mono.error(new ResourceNotFoundException("Paie", id.toString())));
    }

    private static BigDecimal orZero(BigDecimal v) {
        return v != null ? v : BigDecimal.ZERO;
    }

    private LignePaieDto toDto(LignePaie e) {
        return LignePaieDto.builder()
            .id(e.getId()).exerciceId(e.getExerciceId()).periodeId(e.getPeriodeId()).moisPaie(e.getMoisPaie())
            .libelle(e.getLibelle()).salaireBrutTotal(e.getSalaireBrutTotal())
            .retenueCnpsSalarie(e.getRetenueCnpsSalarie()).retenueIrpp(e.getRetenueIrpp())
            .autresRetenues(e.getAutresRetenues()).salaireNetTotal(e.getSalaireNetTotal())
            .chargePatronaleCnps(e.getChargePatronaleCnps()).autresChargesPatronales(e.getAutresChargesPatronales())
            .statut(e.getStatut()).ecritureId(e.getEcritureId()).createdAt(e.getCreatedAt())
            .createdBy(e.getCreatedBy()).build();
    }
}
