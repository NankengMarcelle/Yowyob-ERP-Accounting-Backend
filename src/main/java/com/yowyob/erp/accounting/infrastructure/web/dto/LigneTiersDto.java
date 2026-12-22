package com.yowyob.erp.accounting.infrastructure.web.dto;

import java.math.BigDecimal;
import java.time.LocalDate;
import java.util.UUID;

/** Ligne d'un compte, telle qu'on la voit pour lettrer ou rapprocher. */
public record LigneTiersDto(UUID id, UUID ecritureId, String numeroEcriture, LocalDate date, String libelle,
        String reference, BigDecimal debit, BigDecimal credit, String codeLettrage, LocalDate dateLettrage,
        boolean pointee) {
}
