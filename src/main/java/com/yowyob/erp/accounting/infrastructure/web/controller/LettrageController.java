package com.yowyob.erp.accounting.infrastructure.web.controller;

import java.util.List;
import java.util.UUID;

import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.DeleteMapping;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

import com.yowyob.erp.accounting.application.service.LettrageService;
import com.yowyob.erp.accounting.infrastructure.web.dto.CompteALettrerDto;
import com.yowyob.erp.accounting.infrastructure.web.dto.LigneTiersDto;
import com.yowyob.erp.shared.infrastructure.dto.ApiResponseWrapper;

import io.swagger.v3.oas.annotations.Operation;
import io.swagger.v3.oas.annotations.security.SecurityRequirement;
import io.swagger.v3.oas.annotations.tags.Tag;
import lombok.RequiredArgsConstructor;
import reactor.core.publisher.Mono;

/** Lettrage des comptes de tiers, automatique ou ligne par ligne. */
@RestController
@RequestMapping("/api/comptable/lettrage")
@RequiredArgsConstructor
@Tag(name = "Lettrage", description = "Associer factures et règlements sur les comptes de tiers")
@SecurityRequirement(name = "Bearer Authentication")
public class LettrageController {

    private final LettrageService lettrage;

    @GetMapping("/comptes")
    @Operation(summary = "Comptes de tiers et ce qu'il y reste à lettrer")
    public Mono<ResponseEntity<ApiResponseWrapper<List<CompteALettrerDto>>>> comptes() {
        return lettrage.comptes().collectList()
            .map(l -> ResponseEntity.ok(ApiResponseWrapper.success(l, l.size() + " compte(s)")));
    }

    @GetMapping("/lignes")
    @Operation(summary = "Lignes validées d'un compte, lettrées ou non")
    public Mono<ResponseEntity<ApiResponseWrapper<List<LigneTiersDto>>>> lignes(@RequestParam UUID compteId,
            @RequestParam(defaultValue = "false") boolean lettrees) {
        return lettrage.lignes(compteId, lettrees).collectList()
            .map(l -> ResponseEntity.ok(ApiResponseWrapper.success(l, l.size() + " ligne(s)")));
    }

    @PostMapping("/auto")
    @Operation(summary = "Lettrer automatiquement", description = "Associe chaque débit au crédit de même montant le plus proche, sur le même compte")
    public Mono<ResponseEntity<ApiResponseWrapper<Integer>>> automatique() {
        return lettrage.lettrerAutomatiquement()
            .map(n -> ResponseEntity.ok(ApiResponseWrapper.success(n, n + " paire(s) lettrée(s)")));
    }

    @PostMapping("/manuel")
    @Operation(summary = "Lettrer les lignes choisies", description = "Même compte, débit égal au crédit")
    public Mono<ResponseEntity<ApiResponseWrapper<String>>> manuel(@RequestBody List<UUID> ligneIds) {
        return lettrage.lettrer(ligneIds)
            .map(code -> ResponseEntity.ok(ApiResponseWrapper.success(code, "Lignes lettrées sous le code " + code)));
    }

    @DeleteMapping("/{compteId}/{code}")
    @Operation(summary = "Retirer un lettrage")
    public Mono<ResponseEntity<ApiResponseWrapper<Long>>> retirer(@PathVariable UUID compteId,
            @PathVariable String code) {
        return lettrage.delettrer(compteId, code)
            .map(n -> ResponseEntity.ok(ApiResponseWrapper.success(n, "Lettrage " + code + " retiré")));
    }
}
