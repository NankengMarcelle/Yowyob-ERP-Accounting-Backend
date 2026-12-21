package com.yowyob.erp.accounting.application.service;

import com.yowyob.erp.accounting.domain.model.Compte;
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
import com.yowyob.erp.accounting.infrastructure.web.dto.AccountingPackDto;
import com.yowyob.erp.accounting.infrastructure.web.dto.AccountingPackRequest;
import com.yowyob.erp.accounting.infrastructure.web.dto.AccountingPackStateDto;
import com.yowyob.erp.accounting.infrastructure.web.dto.AccountingPackStateDto.Action;
import com.yowyob.erp.accounting.infrastructure.web.dto.AccountingPackStateDto.Element;
import com.yowyob.erp.accounting.infrastructure.web.dto.AccountingPackStateDto.Mode;
import com.yowyob.erp.accounting.infrastructure.web.dto.AccountingPackStateDto.Situation;
import com.yowyob.erp.config.organization.ReactiveOrganizationContext;
import com.yowyob.erp.config.redis.RedisService;
import com.yowyob.erp.shared.domain.exception.BusinessException;
import com.yowyob.erp.shared.domain.exception.ResourceNotFoundException;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

import java.math.BigDecimal;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.YearMonth;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.UUID;
import java.util.stream.Collectors;
import java.util.stream.Stream;

/**
 * Packs comptables : installe d'un seul coup tout un référentiel (plan de comptes, journaux, exercice,
 * périodes, opérations types, TVA), et propose des issues sûres quand la comptabilité existe déjà.
 *
 * <p>Deux règles protègent les données : {@link Mode#COMPLETE} ne fait qu'ajouter ce qui manque, et
 * {@link Mode#RESET} est refusé dès qu'une écriture existe. Tout se joue dans une transaction : un
 * échec n'installe rien à moitié.
 */
@Service
@RequiredArgsConstructor
@Slf4j
public class AccountingPackService {

    static final String OHADA = "OHADA";

    private static final List<AccountingPackDto> CATALOGUE = List.of(
            new AccountingPackDto(OHADA, "SYSCOHADA révisé", "Afrique (17 pays OHADA)",
                    "Plan de comptes, journaux, exercice, périodes et opérations types du système comptable OHADA.",
                    true),
            new AccountingPackDto("PCG_FR", "Plan comptable général", "France",
                    "Plan comptable général français.", false),
            new AccountingPackDto("CGNC_MA", "Code général de normalisation comptable", "Maroc",
                    "Plan comptable marocain.", false),
            new AccountingPackDto("PCMN_BE", "Plan comptable minimum normalisé", "Belgique",
                    "Plan comptable belge.", false));

    /** Opérations types créées par {@link OperationComptableInitializationService}. */
    private static final List<String> STANDARD_OPERATIONS = List.of("VENTE", "ACHAT", "PAIEMENT");
    private static final String STANDARD_SETTLEMENT = "VIREMENT";

    /** Seuls les taux vérifiés figurent ici ; ailleurs, la TVA se crée dans l'écran des taxes. */
    private static final Map<String, StandardVat> STANDARD_VAT = Map.of(
            "CM", new StandardVat("TVA_CM", "TVA Cameroun (centimes additionnels compris)", new BigDecimal("19.25")));

    private final PlanComptableUseCase planComptable;
    private final OperationComptableInitializationService operationProvisioning;
    private final PlanComptableRepository planRepository;
    private final PlanComptableTemplateRepository templateRepository;
    private final CompteRepository compteRepository;
    private final JournalComptableRepository journalRepository;
    private final ExerciceComptableRepository exerciceRepository;
    private final PeriodeComptableRepository periodeRepository;
    private final OperationComptableRepository operationRepository;
    private final TaxeRepository taxeRepository;
    private final EcritureComptableRepository ecritureRepository;
    private final BrouillardComptableRepository brouillardRepository;
    private final RedisService redis;

    public List<AccountingPackDto> catalogue() {
        return CATALOGUE;
    }

    // ---------------------------------------------------------------------------------------------
    // État des lieux
    // ---------------------------------------------------------------------------------------------

    public Mono<AccountingPackStateDto> state(UUID organizationId, String code, Integer requestedYear) {
        return Mono.defer(() -> {
            requireAvailable(code);
            return snapshot(organizationId, resolveYear(requestedYear)).map(AccountingPackService::toState);
        });
    }

    private Mono<Snapshot> snapshot(UUID organizationId, int year) {
        Mono<Long> entries = Mono.zip(
                ecritureRepository.countAllByOrganizationId(organizationId).defaultIfEmpty(0L),
                brouillardRepository.countByOrganizationId(organizationId).defaultIfEmpty(0L),
                Long::sum);
        Mono<Long> operations = Flux.fromIterable(STANDARD_OPERATIONS)
                .concatMap(type -> operationRepository.findByOrganization_IdAndType_operationAndMode_reglement(
                        organizationId, type, STANDARD_SETTLEMENT))
                .count();
        return Mono.zip(
                templateRepository.findAll().map(PlanComptableTemplate::getNumero).collect(Collectors.toSet()),
                planRepository.findByOrganization_Id(organizationId).map(PlanComptable::getNo_compte)
                        .collect(Collectors.toSet()),
                journalRepository.findByOrganization_Id(organizationId).collectList(),
                exerciceRepository.findByOrganizationId(organizationId).collectList(),
                periodeRepository.findByOrganization_IdOrderByDate_debutDesc(organizationId).collectList(),
                operations,
                taxeRepository.findByOrganization_Id(organizationId).collectList(),
                entries)
                .map(t -> new Snapshot(year, t.getT1(), t.getT2(), t.getT3(),
                        findExercice(t.getT4(), year), t.getT4().isEmpty(), t.getT5(), t.getT6(), t.getT7(),
                        t.getT8()));
    }

    static AccountingPackStateDto toState(Snapshot s) {
        long standardAccounts = s.accounts().stream().filter(s.standard()::contains).count();
        List<Element> elements = List.of(
                element("planComptable", "Comptes du plan OHADA", s.standard().size(), standardAccounts, true),
                element("journaux", "Journaux", AccountingSetupService.STANDARD_JOURNALS.size(),
                        AccountingSetupService.STANDARD_JOURNALS.size() - missingJournals(s.journaux()).size(), true),
                element("exercice", "Exercice " + s.year(), 1, s.exercice() != null ? 1 : 0, true),
                element("periodes", "Périodes mensuelles", expectedMonths(s).size(),
                        expectedMonths(s).size() - missingMonths(s).size(), true),
                element("operations", "Opérations types (vente, achat, paiement)", STANDARD_OPERATIONS.size(),
                        s.operations(), true),
                element("taxes", "Taxes", 0, s.taxes().size(), false));

        Situation situation = situation(s, elements);
        return AccountingPackStateDto.builder()
                .code(OHADA)
                .year(s.year())
                .situation(situation)
                .entriesCount(s.entries())
                .customAccountsCount(s.accounts().size() - standardAccounts)
                .elements(elements)
                .actions(List.of(completeAction(s, situation), resetAction(s, situation)))
                .build();
    }

    private static Situation situation(Snapshot s, List<Element> elements) {
        boolean untouched = s.accounts().isEmpty() && s.journaux().isEmpty() && s.noExercice()
                && s.operations() == 0 && s.entries() == 0;
        if (untouched) {
            return Situation.NOT_INITIALIZED;
        }
        boolean complete = elements.stream()
                .filter(Element::isRequired)
                .allMatch(e -> e.getExpected() > 0 && e.getPresent() >= e.getExpected());
        return complete ? Situation.COMPLETE : Situation.PARTIAL;
    }

    private static Action completeAction(Snapshot s, Situation situation) {
        if (s.standard().isEmpty()) {
            return new Action(Mode.COMPLETE, false,
                    "Le modèle du plan comptable n'est pas encore chargé sur le serveur.");
        }
        return new Action(Mode.COMPLETE, true, situation == Situation.COMPLETE
                ? "Rien à ajouter pour cet exercice, sauf éventuellement la TVA." : null);
    }

    private static Action resetAction(Snapshot s, Situation situation) {
        if (situation == Situation.NOT_INITIALIZED) {
            return new Action(Mode.RESET, false, "La comptabilité n'est pas encore installée.");
        }
        if (s.entries() > 0) {
            return new Action(Mode.RESET, false, s.entries()
                    + " écriture(s) ou brouillard(s) utilisent déjà le plan actuel : il ne peut plus être remplacé.");
        }
        return new Action(Mode.RESET, true, null);
    }

    // ---------------------------------------------------------------------------------------------
    // Installation
    // ---------------------------------------------------------------------------------------------

    @Transactional
    public Mono<AccountingPackStateDto> apply(UUID organizationId, String code, AccountingPackRequest request) {
        return Mono.defer(() -> {
            requireAvailable(code);
            StandardVat vat = resolveVat(request.getTvaPays());
            int year = resolveYear(request.getYear());
            return Mono.zip(
                    snapshot(organizationId, year),
                    ReactiveOrganizationContext.getCurrentUser().defaultIfEmpty("system"))
                    .flatMap(t -> {
                        Snapshot before = t.getT1();
                        String user = t.getT2();
                        requireAllowed(toState(before), request.getMode());
                        log.info("Pack {} ({}) pour l'organisation {}, exercice {}", code, request.getMode(),
                                organizationId, year);
                        return installPlan(organizationId, request.getMode())
                                .then(installJournaux(organizationId, before, user))
                                .then(installExercice(organizationId, before, user))
                                .flatMap(exercice -> installPeriodes(organizationId, exercice, before, user))
                                .then(operationProvisioning.provisionForOrganization(organizationId))
                                .then(installVat(organizationId, vat, before))
                                .then(evictCaches(organizationId))
                                .then(snapshot(organizationId, year))
                                .map(AccountingPackService::toState);
                    });
        });
    }

    private Mono<Long> installPlan(UUID organizationId, Mode mode) {
        if (mode == Mode.COMPLETE) {
            return planComptable.completePlanFromTemplate(organizationId);
        }
        return compteRepository.findAllByOrganization_Id(organizationId)
                .map(Compte::getNo_compte)
                .collect(Collectors.toSet())
                .flatMap(used -> planComptable.resetPlanToTemplate(organizationId, used));
    }

    private Mono<Void> installJournaux(UUID organizationId, Snapshot before, String user) {
        return Flux.fromIterable(missingJournals(before.journaux()))
                .concatMap(j -> journalRepository.save(
                        AccountingSetupService.buildJournal(organizationId, j[0], j[1], j[2], user)))
                .then();
    }

    private Mono<ExerciceComptable> installExercice(UUID organizationId, Snapshot before, String user) {
        return before.exercice() != null
                ? Mono.just(before.exercice())
                : exerciceRepository.save(AccountingSetupService.buildExercice(organizationId, before.year(), user));
    }

    /** Crée les mois absents. Une période déjà ouverte le reste : il ne doit y en avoir qu'une. */
    private Mono<Void> installPeriodes(UUID organizationId, ExerciceComptable exercice, Snapshot before, String user) {
        boolean mustStayClosed = Boolean.TRUE.equals(exercice.getCloture())
                || before.periodes().stream().anyMatch(p -> !Boolean.TRUE.equals(p.getCloturee()));
        return Flux.fromIterable(missingMonths(before))
                .concatMap(month -> {
                    PeriodeComptable periode = AccountingSetupService.buildPeriode(organizationId, exercice.getId(),
                            month.getYear(), month.getMonthValue(), user, LocalDate.now());
                    if (mustStayClosed) {
                        periode.setCloturee(true);
                    }
                    return periodeRepository.save(periode);
                })
                .then();
    }

    private Mono<Void> installVat(UUID organizationId, StandardVat vat, Snapshot before) {
        if (vat == null || before.taxes().stream().anyMatch(vat::matches)) {
            return Mono.empty();
        }
        return taxeRepository.save(Taxe.builder()
                .id(UUID.randomUUID())
                .organizationId(organizationId)
                .code(vat.code())
                .libelle(vat.libelle())
                .taux(vat.taux())
                .type_taxe("TVA")
                .compte_collecte("445710")
                .compte_deductible("445660")
                .actif(true)
                .created_at(LocalDateTime.now())
                .updated_at(LocalDateTime.now())
                .build()).then();
    }

    private Mono<Void> evictCaches(UUID organizationId) {
        return Flux.just("journal:all:", "journal:active:", "periodes:all:", "periodes:active:",
                        "taxe:all:", "taxe:active:")
                .concatMap(prefix -> redis.delete(prefix + organizationId))
                .then();
    }

    // ---------------------------------------------------------------------------------------------
    // Règles
    // ---------------------------------------------------------------------------------------------

    private static void requireAvailable(String code) {
        AccountingPackDto pack = CATALOGUE.stream()
                .filter(p -> p.getCode().equalsIgnoreCase(code))
                .findFirst()
                .orElseThrow(() -> new ResourceNotFoundException("Pack comptable", code));
        if (!pack.isAvailable()) {
            throw new BusinessException("Le pack « " + pack.getName() + " » n'est pas encore disponible.");
        }
    }

    private static void requireAllowed(AccountingPackStateDto state, Mode mode) {
        state.getActions().stream()
                .filter(a -> a.getMode() == mode && !a.isAllowed())
                .findFirst()
                .ifPresent(a -> {
                    throw new BusinessException(a.getReason());
                });
    }

    private static int resolveYear(Integer requested) {
        int current = LocalDate.now().getYear();
        if (requested == null) {
            return current;
        }
        if (requested < current - 10 || requested > current + 1) {
            throw new BusinessException("Exercice " + requested + " hors limites.");
        }
        return requested;
    }

    private static StandardVat resolveVat(String pays) {
        if (pays == null || pays.isBlank()) {
            return null;
        }
        StandardVat vat = STANDARD_VAT.get(pays.toUpperCase());
        if (vat == null) {
            throw new BusinessException("Aucune TVA standard pour le pays " + pays
                    + " : créez-la dans l'écran des taxes.");
        }
        return vat;
    }

    /** Un journal du même code ou du même type fait l'affaire : on n'en crée pas un second. */
    private static List<String[]> missingJournals(List<JournalComptable> existing) {
        return AccountingSetupService.STANDARD_JOURNALS.stream()
                .filter(j -> existing.stream().noneMatch(e -> j[0].equalsIgnoreCase(e.getCode_journal())
                        || j[2].equalsIgnoreCase(e.getType_journal())))
                .toList();
    }

    /** L'exercice qui recouvre l'année, quel que soit son code (l'exercice peut être décalé). */
    private static ExerciceComptable findExercice(List<ExerciceComptable> exercices, int year) {
        LocalDate today = LocalDate.now();
        LocalDate reference = today.getYear() == year ? today : LocalDate.of(year, 12, 31);
        return Stream.<java.util.function.Predicate<ExerciceComptable>>of(
                        e -> covers(e.getDate_debut(), e.getDate_fin(), reference),
                        e -> String.valueOf(year).equals(e.getCode()))
                .flatMap(rule -> exercices.stream().filter(rule))
                .findFirst()
                .orElse(null);
    }

    private static List<YearMonth> expectedMonths(Snapshot s) {
        YearMonth first = YearMonth.of(s.year(), 1);
        YearMonth last = YearMonth.of(s.year(), 12);
        if (s.exercice() != null && s.exercice().getDate_debut() != null && s.exercice().getDate_fin() != null) {
            first = YearMonth.from(s.exercice().getDate_debut());
            last = YearMonth.from(s.exercice().getDate_fin());
        }
        YearMonth end = last;
        return Stream.iterate(first, m -> !m.isAfter(end), m -> m.plusMonths(1)).toList();
    }

    private static List<YearMonth> missingMonths(Snapshot s) {
        return expectedMonths(s).stream()
                .filter(month -> s.periodes().stream().noneMatch(p -> month.toString().equals(p.getCode())
                        || covers(p.getDate_debut(), p.getDate_fin(), month.atDay(15))))
                .toList();
    }

    private static boolean covers(LocalDate start, LocalDate end, LocalDate date) {
        return start != null && end != null && !date.isBefore(start) && !date.isAfter(end);
    }

    private static Element element(String key, String label, long expected, long present, boolean required) {
        return Element.builder().key(key).label(label).expected(expected).present(present).required(required).build();
    }

    record Snapshot(int year, Set<String> standard, Set<String> accounts, List<JournalComptable> journaux,
            ExerciceComptable exercice, boolean noExercice, List<PeriodeComptable> periodes, long operations,
            List<Taxe> taxes, long entries) {
    }

    private record StandardVat(String code, String libelle, BigDecimal taux) {
        boolean matches(Taxe taxe) {
            return Objects.equals(code, taxe.getCode())
                    || (taxe.getTaux() != null && taux.compareTo(taxe.getTaux()) == 0);
        }
    }
}
