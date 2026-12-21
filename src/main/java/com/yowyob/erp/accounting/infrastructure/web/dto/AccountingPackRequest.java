package com.yowyob.erp.accounting.infrastructure.web.dto;

import jakarta.validation.constraints.NotNull;
import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
public class AccountingPackRequest {

    @NotNull(message = "Le mode d'installation est obligatoire")
    private AccountingPackStateDto.Mode mode;

    /** Exercice à préparer ; l'année en cours par défaut. */
    private Integer year;

    /** Pays (code ISO) dont la TVA standard doit être créée ; aucune taxe si absent. */
    private String tvaPays;
}
