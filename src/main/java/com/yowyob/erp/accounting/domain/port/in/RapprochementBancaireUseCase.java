package com.yowyob.erp.accounting.domain.port.in;

import java.time.LocalDate;
import java.util.List;
import java.util.UUID;

import com.yowyob.erp.accounting.infrastructure.web.dto.EtatRapprochementDto;
import com.yowyob.erp.accounting.infrastructure.web.dto.ImportReleveDto;
import com.yowyob.erp.accounting.infrastructure.web.dto.LigneTiersDto;
import com.yowyob.erp.accounting.infrastructure.web.dto.ReleveBancaireDto;

import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

/** Rapprochement bancaire : comparer le relevé de la banque et le compte de banque tenu en comptabilité. */
public interface RapprochementBancaireUseCase {
    Mono<ImportReleveDto> importerFichier(UUID compteId, byte[] contenu);
    Mono<ImportReleveDto> importerReleve(List<ReleveBancaireDto> lignes);
    /** {@code rapproche} nul : toutes les lignes. */
    Flux<ReleveBancaireDto> lignesReleve(UUID compteId, Boolean rapproche);
    /** Lignes comptables validées du compte, pas encore rapprochées. */
    Flux<LigneTiersDto> lignesComptablesEnAttente(UUID compteId);
    Flux<LigneTiersDto> proposerRapprochement(UUID releveId);
    Mono<Void> validerRapprochement(UUID releveId, UUID detailId);
    Mono<Void> annulerRapprochement(UUID releveId);
    /** Rapproche les lignes qui n'ont qu'une seule correspondance possible ; retourne leur nombre. */
    Mono<Integer> rapprocherAutomatiquement(UUID compteId);
    Mono<Void> supprimerLigne(UUID releveId);
    Mono<EtatRapprochementDto> etat(UUID compteId, LocalDate date);
}
