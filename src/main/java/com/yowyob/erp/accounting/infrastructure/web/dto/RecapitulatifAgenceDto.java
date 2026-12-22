package com.yowyob.erp.accounting.infrastructure.web.dto;

import java.math.BigDecimal;
import java.util.UUID;

/**
 * Chiffres d'une agence dans le récapitulatif de l'organisation.
 *
 * @param agenceId     agence du Kernel ; vide pour les pièces saisies au niveau de l'organisation
 *                     (dont toutes celles antérieures à la comptabilité par agence)
 * @param pieces       nombre de pièces
 * @param piecesValidees nombre de pièces validées
 * @param produits     total des produits des pièces validées
 * @param charges      total des charges des pièces validées
 * @param resultat     produits moins charges
 */
public record RecapitulatifAgenceDto(UUID agenceId, long pieces, long piecesValidees,
        BigDecimal produits, BigDecimal charges, BigDecimal resultat) {
}
