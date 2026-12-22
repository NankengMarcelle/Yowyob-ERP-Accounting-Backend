package com.yowyob.erp.accounting.application.service;

import java.time.LocalDate;
import java.time.LocalDateTime;
import java.util.UUID;

import org.springframework.data.r2dbc.core.R2dbcEntityTemplate;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import com.yowyob.erp.accounting.domain.model.DeclarationFiscale;
import com.yowyob.erp.accounting.domain.port.in.DeclarationFiscaleUseCase;
import com.yowyob.erp.accounting.infrastructure.persistence.repository.DeclarationFiscaleRepository;
import com.yowyob.erp.accounting.infrastructure.web.dto.DeclarationFiscaleDto;
import com.yowyob.erp.accounting.infrastructure.web.dto.JournalAuditDto;
import com.yowyob.erp.config.kafka.KafkaMessageService;
import com.yowyob.erp.config.organization.ReactiveOrganizationContext;
import com.yowyob.erp.shared.domain.exception.BusinessException;
import com.yowyob.erp.shared.domain.exception.ResourceNotFoundException;

import lombok.RequiredArgsConstructor;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

/**
 * Déclarations fiscales : la TVA est calculée depuis les écritures, les autres sont saisies.
 * Une déclaration déposée ne change plus : seuls son statut, son numéro et ses notes évoluent.
 */
@Service
@RequiredArgsConstructor
public class DeclarationFiscaleService implements DeclarationFiscaleUseCase {

    static final String BROUILLON = "BROUILLON";
    private static final String DEPOSEE = "DEPOSEE";
    private static final String PAYEE = "PAYEE";

    private final DeclarationFiscaleRepository declarations;
    private final R2dbcEntityTemplate base;
    private final KafkaMessageService kafka;
    private final DeclarationGeneratorService calcul;

    private record Contexte(UUID org, String user) {
    }

    private static Mono<Contexte> contexte() {
        return ReactiveOrganizationContext.getOrganizationId()
            .zipWith(ReactiveOrganizationContext.getCurrentUser().defaultIfEmpty("system"), Contexte::new);
    }

    @Override
    @Transactional
    public Mono<DeclarationFiscaleDto> saveDeclaration(DeclarationFiscaleDto dto) {
        return contexte().flatMap(c -> Mono.fromRunnable(() -> verifier(dto))
            .then(dto.getId() == null ? creer(c, dto) : modifier(c, dto)));
    }

    private Mono<DeclarationFiscaleDto> creer(Contexte c, DeclarationFiscaleDto dto) {
        DeclarationFiscale d = new DeclarationFiscale();
        d.setId(UUID.randomUUID());
        d.setOrganizationId(c.org());
        d.setCreated_by(c.user());
        d.setCreated_at(LocalDateTime.now());
        remplir(d, dto, c.user());
        return base.insert(d).flatMap(e -> tracer(c, e, "TAX_DECLARATION_CREATED"));
    }

    private Mono<DeclarationFiscaleDto> modifier(Contexte c, DeclarationFiscaleDto dto) {
        return trouver(c.org(), dto.getId()).flatMap(d -> {
            boolean memesChiffres = d.getType_declaration().equals(dto.getType_declaration())
                && d.getPeriode_debut().equals(dto.getPeriode_debut()) && d.getPeriode_fin().equals(dto.getPeriode_fin())
                && Double.compare(d.getMontant_total(), dto.getMontant_total()) == 0;
            if (!BROUILLON.equals(d.getStatut()) && !memesChiffres) {
                return Mono.error(new BusinessException(
                    "Cette déclaration est déjà déposée : sa période et son montant ne peuvent plus changer."));
            }
            remplir(d, dto, c.user());
            return declarations.save(d).flatMap(e -> tracer(c, e, "TAX_DECLARATION_UPDATED"));
        });
    }

    /** Recalcule le brouillon de la même période s'il existe, au lieu d'en créer un second. */
    @Override
    @Transactional
    public Mono<DeclarationFiscaleDto> generateDeclaration(String type, LocalDate debut, LocalDate fin) {
        if (!"TVA".equalsIgnoreCase(type)) {
            return Mono.error(new BusinessException(
                "Seule la TVA est calculée automatiquement. Saisissez les autres déclarations à la main."));
        }
        if (debut.isAfter(fin)) {
            return Mono.error(new BusinessException("La date de début doit être avant la date de fin."));
        }
        return contexte().flatMap(c -> declarations.findByOrganizationIdAndTypeDeclaration(c.org(), "TVA")
            .filter(d -> !d.getPeriode_debut().isAfter(fin) && !d.getPeriode_fin().isBefore(debut))
            .collectList()
            .flatMap(existantes -> {
                DeclarationFiscale autre = existantes.stream().filter(d -> !BROUILLON.equals(d.getStatut())
                    || !d.getPeriode_debut().equals(debut) || !d.getPeriode_fin().equals(fin)).findFirst().orElse(null);
                if (autre != null) {
                    return Mono.error(new BusinessException("Une déclaration de TVA existe déjà du "
                        + autre.getPeriode_debut() + " au " + autre.getPeriode_fin() + "."));
                }
                return calcul.tva(c.org(), debut, fin).flatMap(dto -> {
                    if (existantes.isEmpty()) {
                        return creer(c, dto);
                    }
                    dto.setId(existantes.get(0).getId());
                    dto.setNotes(existantes.get(0).getNotes());
                    return modifier(c, dto);
                });
            }));
    }

    @Override
    public Mono<DeclarationFiscaleDto> getById(UUID id) {
        return contexte().flatMap(c -> declarations.findByOrganizationIdAndId(c.org(), id)).map(this::toDto);
    }

    @Override
    public Flux<DeclarationFiscaleDto> getAll() {
        return contexte().flatMapMany(c -> declarations.findByOrganizationIdOrderByDateGenerationDesc(c.org()))
            .map(this::toDto);
    }

    @Override
    public Flux<DeclarationFiscaleDto> getByType(String type) {
        return contexte().flatMapMany(c -> declarations.findByOrganizationIdAndTypeDeclaration(c.org(), type))
            .map(this::toDto);
    }

    @Override
    public Flux<DeclarationFiscaleDto> getByPeriodRange(LocalDate debut, LocalDate fin) {
        return contexte().flatMapMany(c -> declarations.findByOrganizationIdAndPeriodRange(c.org(), debut, fin))
            .map(this::toDto);
    }

    @Override
    @Transactional
    public Mono<Void> delete(UUID id) {
        return contexte().flatMap(c -> trouver(c.org(), id).flatMap(d -> BROUILLON.equals(d.getStatut())
            ? declarations.delete(d).then(tracer(c, d, "TAX_DECLARATION_DELETED")).then()
            : Mono.error(new BusinessException("Une déclaration déposée ne peut pas être supprimée."))));
    }

    private Mono<DeclarationFiscale> trouver(UUID org, UUID id) {
        return declarations.findByOrganizationIdAndId(org, id)
            .switchIfEmpty(Mono.error(new ResourceNotFoundException("Déclaration", id.toString())));
    }

    private static void verifier(DeclarationFiscaleDto dto) {
        if (dto.getPeriode_debut().isAfter(dto.getPeriode_fin())) {
            throw new BusinessException("La date de début doit être avant la date de fin.");
        }
        if (!java.util.Set.of(BROUILLON, DEPOSEE, PAYEE).contains(dto.getStatut())) {
            throw new BusinessException("Statut inconnu : " + dto.getStatut() + ".");
        }
    }

    private static void remplir(DeclarationFiscale d, DeclarationFiscaleDto dto, String user) {
        d.setType_declaration(dto.getType_declaration());
        d.setPeriode_debut(dto.getPeriode_debut());
        d.setPeriode_fin(dto.getPeriode_fin());
        d.setMontant_total(dto.getMontant_total());
        d.setDate_generation(dto.getDate_generation());
        d.setStatut(dto.getStatut());
        d.setNumero_declaration(dto.getNumero_declaration());
        d.setDonnees_declaration(dto.getDonnees_declaration());
        d.setNotes(dto.getNotes());
        d.setUpdated_by(user);
        d.setUpdated_at(LocalDateTime.now());
    }

    private Mono<DeclarationFiscaleDto> tracer(Contexte c, DeclarationFiscale d, String action) {
        return kafka.sendAuditLog(JournalAuditDto.builder().action(action).utilisateur(c.user())
                .details(d.getType_declaration() + " du " + d.getPeriode_debut() + " au " + d.getPeriode_fin())
                .date_action(LocalDateTime.now()).build(), c.org(), action)
            .thenReturn(toDto(d));
    }

    private DeclarationFiscaleDto toDto(DeclarationFiscale d) {
        return DeclarationFiscaleDto.builder().id(d.getId()).type_declaration(d.getType_declaration())
            .periode_debut(d.getPeriode_debut()).periode_fin(d.getPeriode_fin()).montant_total(d.getMontant_total())
            .date_generation(d.getDate_generation()).statut(d.getStatut())
            .numero_declaration(d.getNumero_declaration()).donnees_declaration(d.getDonnees_declaration())
            .notes(d.getNotes()).build();
    }
}
