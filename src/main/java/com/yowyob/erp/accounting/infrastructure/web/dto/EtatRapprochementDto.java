package com.yowyob.erp.accounting.infrastructure.web.dto;

import java.math.BigDecimal;

/**
 * État de rapprochement d'un compte de banque. {@code soldeBancaireAttendu} est le solde que le
 * relevé de la banque doit afficher si rien ne manque.
 */
public record EtatRapprochementDto(BigDecimal soldeComptable, long lignesComptablesEnAttente,
        BigDecimal encaissementsEnAttente, BigDecimal decaissementsEnAttente, long lignesReleveEnAttente,
        BigDecimal creditsReleveEnAttente, BigDecimal debitsReleveEnAttente, BigDecimal soldeBancaireAttendu) {
}
