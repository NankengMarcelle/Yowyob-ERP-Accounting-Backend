package com.yowyob.erp.accounting.infrastructure.web.controller;

import java.time.LocalDate;
import java.util.List;
import java.util.UUID;

import org.springframework.core.io.buffer.DataBufferUtils;
import org.springframework.format.annotation.DateTimeFormat;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.http.codec.multipart.FilePart;
import org.springframework.web.bind.annotation.DeleteMapping;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RequestPart;
import org.springframework.web.bind.annotation.RestController;

import com.yowyob.erp.accounting.domain.port.in.RapprochementBancaireUseCase;
import com.yowyob.erp.accounting.infrastructure.web.dto.EtatRapprochementDto;
import com.yowyob.erp.accounting.infrastructure.web.dto.ImportReleveDto;
import com.yowyob.erp.accounting.infrastructure.web.dto.LigneTiersDto;
import com.yowyob.erp.accounting.infrastructure.web.dto.ReleveBancaireDto;
import com.yowyob.erp.shared.infrastructure.dto.ApiResponseWrapper;

import io.swagger.v3.oas.annotations.Operation;
import io.swagger.v3.oas.annotations.tags.Tag;
import lombok.RequiredArgsConstructor;
import reactor.core.publisher.Mono;

/** Rapprochement bancaire : import du relevé, correspondances et état de rapprochement. */
@RestController
@RequestMapping("/api/accounting/bank-statements")
@RequiredArgsConstructor
@Tag(name = "Bank Reconciliation", description = "Import des relevés et rapprochement avec le compte de banque")
public class RapprochementBancaireController {

    private static final int TAILLE_MAX = 5 * 1024 * 1024;

    private final RapprochementBancaireUseCase rapprochement;

    @GetMapping
    @Operation(summary = "Lignes de relevé d'un compte de banque")
    public Mono<ResponseEntity<ApiResponseWrapper<List<ReleveBancaireDto>>>> lignes(@RequestParam UUID compteId,
            @RequestParam(required = false) Boolean rapproche) {
        return rapprochement.lignesReleve(compteId, rapproche).collectList()
            .map(l -> ResponseEntity.ok(ApiResponseWrapper.success(l, l.size() + " ligne(s) de relevé")));
    }

    @PostMapping(value = "/upload", consumes = MediaType.MULTIPART_FORM_DATA_VALUE)
    @Operation(summary = "Importer un relevé CSV", description = "Colonnes reconnues par leur titre : Date, Libellé, Débit et Crédit (ou Montant)")
    public Mono<ResponseEntity<ApiResponseWrapper<ImportReleveDto>>> importerFichier(@RequestParam UUID compteId,
            @RequestPart("file") FilePart file) {
        return DataBufferUtils.join(file.content(), TAILLE_MAX)
            .map(tampon -> {
                byte[] octets = new byte[tampon.readableByteCount()];
                tampon.read(octets);
                DataBufferUtils.release(tampon);
                return octets;
            })
            .flatMap(octets -> rapprochement.importerFichier(compteId, octets))
            .map(RapprochementBancaireController::reponseImport);
    }

    @PostMapping("/import")
    @Operation(summary = "Importer des lignes de relevé déjà lues")
    public Mono<ResponseEntity<ApiResponseWrapper<ImportReleveDto>>> importReleve(
            @RequestBody List<ReleveBancaireDto> lignes) {
        return rapprochement.importerReleve(lignes).map(RapprochementBancaireController::reponseImport);
    }

    private static ResponseEntity<ApiResponseWrapper<ImportReleveDto>> reponseImport(ImportReleveDto r) {
        return ResponseEntity.ok(ApiResponseWrapper.success(r, r.importees() + " ligne(s) importée(s)"));
    }

    @GetMapping("/ledger-lines")
    @Operation(summary = "Lignes comptables du compte pas encore rapprochées")
    public Mono<ResponseEntity<ApiResponseWrapper<List<LigneTiersDto>>>> lignesComptables(@RequestParam UUID compteId) {
        return rapprochement.lignesComptablesEnAttente(compteId).collectList()
            .map(l -> ResponseEntity.ok(ApiResponseWrapper.success(l, l.size() + " ligne(s) en attente")));
    }

    @GetMapping("/summary")
    @Operation(summary = "État de rapprochement à une date")
    public Mono<ResponseEntity<ApiResponseWrapper<EtatRapprochementDto>>> etat(@RequestParam UUID compteId,
            @RequestParam(required = false) @DateTimeFormat(iso = DateTimeFormat.ISO.DATE) LocalDate date) {
        return rapprochement.etat(compteId, date)
            .map(e -> ResponseEntity.ok(ApiResponseWrapper.success(e, "État de rapprochement")));
    }

    @PostMapping("/auto")
    @Operation(summary = "Rapprocher automatiquement", description = "Seulement les lignes qui n'ont qu'une correspondance possible")
    public Mono<ResponseEntity<ApiResponseWrapper<Integer>>> automatique(@RequestParam UUID compteId) {
        return rapprochement.rapprocherAutomatiquement(compteId)
            .map(n -> ResponseEntity.ok(ApiResponseWrapper.success(n, n + " ligne(s) rapprochée(s)")));
    }

    @GetMapping("/{id}/candidates")
    @Operation(summary = "Lignes comptables qui peuvent correspondre à une ligne de relevé")
    public Mono<ResponseEntity<ApiResponseWrapper<List<LigneTiersDto>>>> getCandidates(@PathVariable UUID id) {
        return rapprochement.proposerRapprochement(id).collectList()
            .map(l -> ResponseEntity.ok(ApiResponseWrapper.success(l, l.size() + " correspondance(s)")));
    }

    @PostMapping("/{releveId}/reconcile/{detailId}")
    @Operation(summary = "Rapprocher une ligne de relevé et une ligne comptable")
    public Mono<ResponseEntity<ApiResponseWrapper<Void>>> reconcile(@PathVariable UUID releveId,
            @PathVariable UUID detailId) {
        return rapprochement.validerRapprochement(releveId, detailId)
            .then(Mono.just(ResponseEntity.ok(ApiResponseWrapper.<Void>success(null, "Rapprochement effectué"))));
    }

    @PostMapping("/{releveId}/unreconcile")
    @Operation(summary = "Annuler un rapprochement")
    public Mono<ResponseEntity<ApiResponseWrapper<Void>>> unreconcile(@PathVariable UUID releveId) {
        return rapprochement.annulerRapprochement(releveId)
            .then(Mono.just(ResponseEntity.ok(ApiResponseWrapper.<Void>success(null, "Rapprochement annulé"))));
    }

    @DeleteMapping("/{releveId}")
    @Operation(summary = "Supprimer une ligne de relevé importée par erreur")
    public Mono<ResponseEntity<ApiResponseWrapper<Void>>> supprimer(@PathVariable UUID releveId) {
        return rapprochement.supprimerLigne(releveId)
            .then(Mono.just(ResponseEntity.ok(ApiResponseWrapper.<Void>success(null, "Ligne supprimée"))));
    }
}
