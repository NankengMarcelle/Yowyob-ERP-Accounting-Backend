package com.yowyob.erp.accounting.infrastructure.web.dto;

import java.math.BigDecimal;
import java.util.UUID;

/** Compte de tiers et ce qu'il y reste à lettrer. */
public record CompteALettrerDto(UUID compteId, String noCompte, String libelle, long lignesOuvertes,
        long lignesLettrees, BigDecimal debitOuvert, BigDecimal creditOuvert) {
}
