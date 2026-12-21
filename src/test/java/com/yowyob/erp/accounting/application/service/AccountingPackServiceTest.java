package com.yowyob.erp.accounting.application.service;

import com.yowyob.erp.accounting.domain.model.ExerciceComptable;
import com.yowyob.erp.accounting.domain.model.JournalComptable;
import com.yowyob.erp.accounting.domain.model.PeriodeComptable;
import com.yowyob.erp.accounting.domain.model.PlanComptable;
import com.yowyob.erp.accounting.domain.model.PlanComptableTemplate;
import com.yowyob.erp.accounting.domain.model.Taxe;
import com.yowyob.erp.accounting.domain.port.in.PlanComptableUseCase;
import com.yowyob.erp.accounting.infrastructure.initialization.OperationComptableInitializationService;
import com.yowyob.erp.accounting.infrastructure.persistence.repository.BrouillardComptableRepository;
import com.yowyob.erp.accounting.infrastructure.persistence.repository.CompteRepository;
import com.yowyob.erp.accounting.infrastructure.persistence.repository.EcritureComptableRepository;
import com.yowyob.erp.accounting.infrastructure.persistence.repository.ExerciceComptableRepository;
import com.yowyob.erp.accounting.infrastructure.persistence.repository.JournalComptableRepository;
import com.yowyob.erp.accounting.infrastructure.persistence.repository.OperationComptableRepository;
import com.yowyob.erp.accounting.infrastructure.persistence.repository.PeriodeComptableRepository;
import com.yowyob.erp.accounting.infrastructure.persistence.repository.PlanComptableRepository;
import com.yowyob.erp.accounting.infrastructure.persistence.repository.PlanComptableTemplateRepository;
import com.yowyob.erp.accounting.infrastructure.persistence.repository.TaxeRepository;
import com.yowyob.erp.accounting.infrastructure.web.dto.AccountingPackRequest;
import com.yowyob.erp.accounting.infrastructure.web.dto.AccountingPackStateDto;
import com.yowyob.erp.accounting.infrastructure.web.dto.AccountingPackStateDto.Mode;
import com.yowyob.erp.accounting.infrastructure.web.dto.AccountingPackStateDto.Situation;
import com.yowyob.erp.config.redis.RedisService;
import com.yowyob.erp.shared.domain.exception.BusinessException;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

import java.time.LocalDate;
import java.time.YearMonth;
import java.util.List;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class AccountingPackServiceTest {

    private static final UUID ORG = UUID.randomUUID();
    private static final int YEAR = LocalDate.now().getYear();

    private final PlanComptableUseCase plan = mock(PlanComptableUseCase.class);
    private final OperationComptableInitializationService operationsInit =
            mock(OperationComptableInitializationService.class);
    private final PlanComptableRepository planRepo = mock(PlanComptableRepository.class);
    private final PlanComptableTemplateRepository templateRepo = mock(PlanComptableTemplateRepository.class);
    private final CompteRepository compteRepo = mock(CompteRepository.class);
    private final JournalComptableRepository journalRepo = mock(JournalComptableRepository.class);
    private final ExerciceComptableRepository exerciceRepo = mock(ExerciceComptableRepository.class);
    private final PeriodeComptableRepository periodeRepo = mock(PeriodeComptableRepository.class);
    private final OperationComptableRepository operationRepo = mock(OperationComptableRepository.class);
    private final TaxeRepository taxeRepo = mock(TaxeRepository.class);
    private final EcritureComptableRepository ecritureRepo = mock(EcritureComptableRepository.class);
    private final BrouillardComptableRepository brouillardRepo = mock(BrouillardComptableRepository.class);
    private final RedisService redis = mock(RedisService.class);

    private final AccountingPackService service = new AccountingPackService(plan, operationsInit, planRepo,
            templateRepo, compteRepo, journalRepo, exerciceRepo, periodeRepo, operationRepo, taxeRepo,
            ecritureRepo, brouillardRepo, redis);

    @BeforeEach
    void organisationVierge() {
        when(templateRepo.findAll()).thenReturn(Flux.just(modele("411000"), modele("521000")));
        when(planRepo.findByOrganization_Id(ORG)).thenReturn(Flux.empty());
        when(compteRepo.findAllByOrganization_Id(ORG)).thenReturn(Flux.empty());
        when(journalRepo.findByOrganization_Id(ORG)).thenReturn(Flux.empty());
        when(exerciceRepo.findByOrganizationId(ORG)).thenReturn(Flux.empty());
        when(periodeRepo.findByOrganization_IdOrderByDate_debutDesc(ORG)).thenReturn(Flux.empty());
        when(operationRepo.findByOrganization_IdAndType_operationAndMode_reglement(eq(ORG), anyString(), anyString()))
                .thenReturn(Mono.empty());
        when(taxeRepo.findByOrganization_Id(ORG)).thenReturn(Flux.empty());
        ecritures(0);
        when(brouillardRepo.countByOrganizationId(ORG)).thenReturn(Mono.just(0L));

        when(plan.completePlanFromTemplate(ORG)).thenReturn(Mono.just(2L));
        when(plan.resetPlanToTemplate(eq(ORG), any())).thenReturn(Mono.just(3L));
        when(operationsInit.provisionForOrganization(ORG)).thenReturn(Mono.empty());
        when(redis.delete(anyString())).thenReturn(Mono.just(1L));
        when(journalRepo.save(any())).thenAnswer(i -> Mono.just(i.getArgument(0)));
        when(exerciceRepo.save(any())).thenAnswer(i -> Mono.just(i.getArgument(0)));
        when(periodeRepo.save(any())).thenAnswer(i -> Mono.just(i.getArgument(0)));
        when(taxeRepo.save(any())).thenAnswer(i -> Mono.just(i.getArgument(0)));
    }

    @Test
    void organisationViergeProposeSeulementLInstallation() {
        AccountingPackStateDto etat = service.state(ORG, "OHADA", null).block();
        assertEquals(Situation.NOT_INITIALIZED, etat.getSituation());
        assertTrue(autorise(etat, Mode.COMPLETE));
        assertFalse(autorise(etat, Mode.RESET));
    }

    @Test
    void installationCompleteCreeToutAvecUneSeulePeriodeOuverte() {
        appliquer(Mode.COMPLETE, "CM");
        verify(plan).completePlanFromTemplate(ORG);
        verify(journalRepo, times(5)).save(any());
        verify(exerciceRepo).save(any());
        verify(operationsInit).provisionForOrganization(ORG);
        verify(taxeRepo).save(any());
        List<PeriodeComptable> creees = periodesCreees(12);
        assertEquals(1, creees.stream().filter(p -> !p.getCloturee()).count());
    }

    @Test
    void sansPaysAucuneTaxeNEstInventee() {
        appliquer(Mode.COMPLETE, null);
        verify(taxeRepo, never()).save(any());
        assertThrows(BusinessException.class, () -> appliquer(Mode.COMPLETE, "FR"));
    }

    @Test
    void completerNeDoublonneNiJournauxNiPeriodesNiTva() {
        // Journal d'achats avec un autre code, exercice au code libre, janvier déjà ouvert, TVA à 19,25 %.
        when(planRepo.findByOrganization_Id(ORG)).thenReturn(Flux.just(compte("411000"), compte("999999")));
        when(journalRepo.findByOrganization_Id(ORG)).thenReturn(Flux.just(
                JournalComptable.builder().code_journal("ACH").type_journal("ACHAT").build()));
        when(exerciceRepo.findByOrganizationId(ORG)).thenReturn(Flux.just(exercice()));
        when(periodeRepo.findByOrganization_IdOrderByDate_debutDesc(ORG)).thenReturn(Flux.just(
                PeriodeComptable.builder().code("JANV").date_debut(LocalDate.of(YEAR, 1, 1))
                        .date_fin(LocalDate.of(YEAR, 1, 31)).cloturee(false).build()));
        when(taxeRepo.findByOrganization_Id(ORG)).thenReturn(Flux.just(
                Taxe.builder().code("TVA").taux(new java.math.BigDecimal("19.250")).build()));

        AccountingPackStateDto etat = service.state(ORG, "OHADA", null).block();
        assertEquals(Situation.PARTIAL, etat.getSituation());
        assertEquals(1, etat.getCustomAccountsCount());

        appliquer(Mode.COMPLETE, "CM");
        verify(journalRepo, times(4)).save(any());
        verify(exerciceRepo, never()).save(any());
        verify(taxeRepo, never()).save(any());
        List<PeriodeComptable> creees = periodesCreees(11);
        assertTrue(creees.stream().allMatch(PeriodeComptable::getCloturee), "janvier est déjà la période ouverte");
        assertTrue(creees.stream().noneMatch(p -> p.getCode().equals(YearMonth.of(YEAR, 1).toString())));
    }

    @Test
    void retourAuStandardRefuseDesLaPremiereEcriture() {
        when(planRepo.findByOrganization_Id(ORG)).thenReturn(Flux.just(compte("411000")));
        ecritures(1);
        assertFalse(autorise(service.state(ORG, "OHADA", null).block(), Mode.RESET));
        assertThrows(BusinessException.class, () -> appliquer(Mode.RESET, null));
        verify(plan, never()).resetPlanToTemplate(any(), any());
    }

    @Test
    void unBrouillardSuffitAussiABloquerLeRetourAuStandard() {
        when(planRepo.findByOrganization_Id(ORG)).thenReturn(Flux.just(compte("411000")));
        when(brouillardRepo.countByOrganizationId(ORG)).thenReturn(Mono.just(1L));
        assertThrows(BusinessException.class, () -> appliquer(Mode.RESET, null));
    }

    @Test
    void retourAuStandardPossibleSansEcriture() {
        when(planRepo.findByOrganization_Id(ORG)).thenReturn(Flux.just(compte("411000")));
        appliquer(Mode.RESET, null);
        verify(plan).resetPlanToTemplate(eq(ORG), any());
        verify(plan, never()).completePlanFromTemplate(any());
    }

    @Test
    void unPackAnnonceMaisNonLivreNeSInstallePas() {
        assertThrows(BusinessException.class, () -> service.state(ORG, "PCG_FR", null).block());
    }

    private AccountingPackStateDto appliquer(Mode mode, String pays) {
        return service.apply(ORG, "OHADA", new AccountingPackRequest(mode, null, pays)).block();
    }

    private List<PeriodeComptable> periodesCreees(int nombre) {
        ArgumentCaptor<PeriodeComptable> captor = ArgumentCaptor.forClass(PeriodeComptable.class);
        verify(periodeRepo, times(nombre)).save(captor.capture());
        return captor.getAllValues();
    }

    private void ecritures(long nombre) {
        when(ecritureRepo.countAllByOrganizationId(ORG)).thenReturn(Mono.just(nombre));
    }

    private static boolean autorise(AccountingPackStateDto etat, Mode mode) {
        return etat.getActions().stream().anyMatch(a -> a.getMode() == mode && a.isAllowed());
    }

    private static PlanComptableTemplate modele(String numero) {
        return PlanComptableTemplate.builder().numero(numero).libelle(numero).build();
    }

    private static PlanComptable compte(String numero) {
        return PlanComptable.builder().no_compte(numero).libelle(numero).build();
    }

    private static ExerciceComptable exercice() {
        return ExerciceComptable.builder().code("EX").date_debut(LocalDate.of(YEAR, 1, 1))
                .date_fin(LocalDate.of(YEAR, 12, 31)).build();
    }
}
