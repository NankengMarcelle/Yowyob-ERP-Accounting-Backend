package com.yowyob.erp.accounting.application.service;

import java.math.BigDecimal;
import java.math.RoundingMode;
import java.time.LocalDate;
import java.util.ArrayList;
import java.util.List;

import com.yowyob.erp.shared.domain.exception.BusinessException;

/**
 * Calcul des tableaux d'amortissement, sans accès à la base.
 *
 * <p>Une annuité par année civile, datée du 31 décembre. La première et la dernière sont calculées au
 * prorata du temps, sur la base de l'année comptable de 360 jours (12 mois de 30 jours).</p>
 */
final class PlanAmortissement {

    private static final BigDecimal CENT = BigDecimal.valueOf(100);
    private static final BigDecimal ANNEE = BigDecimal.valueOf(360);

    private PlanAmortissement() {
    }

    record Annuite(LocalDate dateEcheance, BigDecimal base, BigDecimal taux, BigDecimal montant,
            BigDecimal cumul, BigDecimal valeurNette) {
    }

    /** Jours comptables (mois de 30 jours) entre deux dates d'une même année, bornes comprises. */
    static int jours360(LocalDate debut, LocalDate fin) {
        int jourDebut = Math.min(debut.getDayOfMonth(), 30);
        int jourFin = fin.getDayOfMonth() == fin.lengthOfMonth() ? 30 : Math.min(fin.getDayOfMonth(), 30);
        return Math.max(0, (fin.getMonthValue() - debut.getMonthValue()) * 30 + jourFin - jourDebut + 1);
    }

    /** Part de l'annuité acquise à {@code sortie}, pour un bien utilisé depuis {@code acquisition}. */
    static BigDecimal partAcquise(LocalDate acquisition, LocalDate sortie) {
        LocalDate debutAnnee = LocalDate.of(sortie.getYear(), 1, 1);
        LocalDate debut = acquisition.isAfter(debutAnnee) ? acquisition : debutAnnee;
        int annee = jours360(debut, LocalDate.of(sortie.getYear(), 12, 31));
        return BigDecimal.valueOf(jours360(debut, sortie)).divide(BigDecimal.valueOf(annee), 10, RoundingMode.HALF_UP);
    }

    static List<Annuite> lineaire(BigDecimal valeur, BigDecimal residuelle, int duree, LocalDate acquisition) {
        BigDecimal base = valeur.subtract(residuelle);
        BigDecimal annuitePleine = base.divide(BigDecimal.valueOf(duree), 10, RoundingMode.HALF_UP);
        BigDecimal taux = CENT.divide(BigDecimal.valueOf(duree), 4, RoundingMode.HALF_UP);
        Tableau t = new Tableau(valeur, base, acquisition);
        for (int annee = 0; annee <= duree; annee++) {
            BigDecimal montant = annee == 0 ? annuitePleine.multiply(prorata(acquisition)) : annuitePleine;
            t.ajouter(annee, taux, annee == duree ? t.reste() : montant);
        }
        return t.annuites;
    }

    /** Dégressif, avec passage au linéaire sur la durée restante dès qu'il devient plus élevé. */
    static List<Annuite> degressif(BigDecimal valeur, BigDecimal residuelle, int duree, LocalDate acquisition,
            BigDecimal coefficient) {
        if (coefficient == null || coefficient.signum() <= 0) {
            throw new BusinessException("Indiquez le coefficient dégressif (par exemple 1,5 ou 2).");
        }
        BigDecimal base = valeur.subtract(residuelle);
        BigDecimal tauxDegressif = coefficient.divide(BigDecimal.valueOf(duree), 10, RoundingMode.HALF_UP)
            .min(BigDecimal.ONE);
        Tableau t = new Tableau(valeur, base, acquisition);
        for (int annee = 0; annee < duree; annee++) {
            BigDecimal tauxLineaire = BigDecimal.ONE.divide(BigDecimal.valueOf(duree - annee), 10, RoundingMode.HALF_UP);
            BigDecimal taux = tauxDegressif.max(tauxLineaire);
            BigDecimal montant = t.reste().multiply(taux);
            if (annee == 0) {
                montant = montant.multiply(prorata(acquisition));
            }
            boolean derniere = annee == duree - 1 && annee > 0;
            t.ajouter(annee, taux.multiply(CENT), derniere ? t.reste() : montant);
        }
        // Bien amorti sur une seule année mais acheté en cours d'année : le solde passe l'année suivante.
        if (t.reste().signum() > 0) {
            t.ajouter(duree, tauxDegressif.multiply(CENT), t.reste());
        }
        return t.annuites;
    }

    static List<Annuite> unitesProduction(BigDecimal valeur, BigDecimal residuelle, LocalDate acquisition,
            BigDecimal capacite, List<BigDecimal> unitesParAnnee) {
        if (capacite == null || capacite.signum() <= 0) {
            throw new BusinessException("Indiquez la production totale prévue du bien.");
        }
        BigDecimal base = valeur.subtract(residuelle);
        Tableau t = new Tableau(valeur, base, acquisition);
        for (int annee = 0; annee < unitesParAnnee.size(); annee++) {
            BigDecimal unites = unitesParAnnee.get(annee);
            if (unites == null || unites.signum() < 0) {
                throw new BusinessException("Le nombre d'unités produites ne peut pas être négatif.");
            }
            BigDecimal part = unites.divide(capacite, 10, RoundingMode.HALF_UP);
            t.ajouter(annee, part.multiply(CENT), base.multiply(part));
        }
        return t.annuites;
    }

    private static BigDecimal prorata(LocalDate acquisition) {
        return BigDecimal.valueOf(jours360(acquisition, LocalDate.of(acquisition.getYear(), 12, 31)))
            .divide(ANNEE, 10, RoundingMode.HALF_UP);
    }

    /** Accumule les annuités sans jamais dépasser la base amortissable. */
    private static final class Tableau {
        private final List<Annuite> annuites = new ArrayList<>();
        private final BigDecimal valeur;
        private final BigDecimal base;
        private final int premiereAnnee;
        private BigDecimal cumul = BigDecimal.ZERO;

        private Tableau(BigDecimal valeur, BigDecimal base, LocalDate acquisition) {
            this.valeur = valeur;
            this.base = base;
            this.premiereAnnee = acquisition.getYear();
        }

        private BigDecimal reste() {
            return base.subtract(cumul);
        }

        private void ajouter(int annee, BigDecimal taux, BigDecimal montant) {
            BigDecimal annuite = montant.setScale(2, RoundingMode.HALF_UP).min(reste());
            if (annuite.signum() <= 0) {
                return;
            }
            cumul = cumul.add(annuite);
            annuites.add(new Annuite(LocalDate.of(premiereAnnee + annee, 12, 31), base,
                taux.setScale(4, RoundingMode.HALF_UP), annuite, cumul, valeur.subtract(cumul)));
        }
    }
}
