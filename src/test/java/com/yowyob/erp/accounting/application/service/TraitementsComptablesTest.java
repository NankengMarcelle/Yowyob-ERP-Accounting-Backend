package com.yowyob.erp.accounting.application.service;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.math.BigDecimal;
import java.nio.charset.Charset;
import java.nio.charset.StandardCharsets;
import java.time.LocalDate;
import java.util.List;
import java.util.UUID;

import org.junit.jupiter.api.Test;

import com.yowyob.erp.accounting.application.service.EcritureSystemeService.Ligne;
import com.yowyob.erp.accounting.application.service.LettrageService.Candidate;
import com.yowyob.erp.accounting.infrastructure.web.dto.LignePaieDto;
import com.yowyob.erp.shared.domain.exception.BusinessException;

/** Règles de calcul des traitements comptables, sans base de données. */
class TraitementsComptablesTest {

    private static BigDecimal n(String v) {
        return new BigDecimal(v);
    }

    private static void montant(String attendu, BigDecimal vu) {
        assertEquals(0, n(attendu).compareTo(vu), "attendu " + attendu + ", obtenu " + vu);
    }

    // ── Amortissements ──

    @Test
    void lineaireAcheteLePremierJanvier() {
        var plan = PlanAmortissement.lineaire(n("1000000"), n("0"), 5, LocalDate.of(2026, 1, 1));
        assertEquals(5, plan.size());
        plan.forEach(a -> montant("200000", a.montant()));
        montant("0", plan.get(4).valeurNette());
    }

    @Test
    void lineaireAcheteEnCoursDAnnee() {
        // 1er juillet : 6 mois la première année, 6 mois la dernière.
        var plan = PlanAmortissement.lineaire(n("1200000"), n("200000"), 5, LocalDate.of(2026, 7, 1));
        assertEquals(6, plan.size());
        montant("100000", plan.get(0).montant());
        montant("200000", plan.get(1).montant());
        montant("100000", plan.get(5).montant());
        montant("200000", plan.get(5).valeurNette());
        assertEquals(LocalDate.of(2031, 12, 31), plan.get(5).dateEcheance());
    }

    @Test
    void lineaireSommeExacteMalgreLesArrondis() {
        var plan = PlanAmortissement.lineaire(n("1000000"), n("0"), 3, LocalDate.of(2026, 3, 17));
        montant("1000000", plan.stream().map(PlanAmortissement.Annuite::montant).reduce(BigDecimal.ZERO, BigDecimal::add));
    }

    @Test
    void degressifAmortitToutLeBien() {
        var plan = PlanAmortissement.degressif(n("1000000"), n("0"), 5, LocalDate.of(2026, 1, 1), n("2"));
        montant("400000", plan.get(0).montant());
        montant("240000", plan.get(1).montant());
        assertEquals(5, plan.size());
        montant("0", plan.get(4).valeurNette());
        assertThrows(BusinessException.class,
            () -> PlanAmortissement.degressif(n("1000"), n("0"), 5, LocalDate.of(2026, 1, 1), null));
    }

    @Test
    void degressifGardeLaValeurResiduelle() {
        var plan = PlanAmortissement.degressif(n("1000000"), n("300000"), 4, LocalDate.of(2026, 10, 1), n("1.5"));
        montant("300000", plan.get(plan.size() - 1).valeurNette());
    }

    @Test
    void unitesDeProductionPlafonneesALaBase() {
        var plan = PlanAmortissement.unitesProduction(n("500000"), n("0"), LocalDate.of(2026, 5, 2), n("1000"),
            List.of(n("400"), n("0"), n("900")));
        assertEquals(2, plan.size());
        montant("200000", plan.get(0).montant());
        montant("300000", plan.get(1).montant());
        assertEquals(LocalDate.of(2028, 12, 31), plan.get(1).dateEcheance());
    }

    @Test
    void partDeLAnneeAvantLaSortie() {
        montant("0.5", PlanAmortissement.partAcquise(LocalDate.of(2024, 3, 1), LocalDate.of(2026, 6, 30)));
        montant("1", PlanAmortissement.partAcquise(LocalDate.of(2026, 4, 1), LocalDate.of(2026, 12, 31)));
        assertEquals(360, PlanAmortissement.jours360(LocalDate.of(2026, 1, 1), LocalDate.of(2026, 12, 31)));
    }

    @Test
    void comptesDeCessionSelonLaNatureDuBien() {
        assertEquals("1", ImmobilisationService.famille("213000"));
        assertEquals("2", ImmobilisationService.famille("245000"));
        assertEquals("6", ImmobilisationService.famille("261000"));
    }

    // ── Écritures ──

    @Test
    void uneEcritureDoitEtreEquilibree() {
        UUID a = UUID.randomUUID(), b = UUID.randomUUID();
        assertEquals(2, EcritureSystemeService.verifier(List.of(Ligne.debit(a, n("10"), "x"),
            Ligne.credit(b, n("10"), "x"), Ligne.credit(b, n("0"), "vide"))).size());
        assertThrows(BusinessException.class, () -> EcritureSystemeService.verifier(
            List.of(Ligne.debit(a, n("10"), "x"), Ligne.credit(b, n("9.99"), "x"))));
        assertThrows(BusinessException.class, () -> EcritureSystemeService.verifier(List.of()));
    }

    @Test
    void netAPayerToujoursCalcule() {
        LignePaieDto dto = LignePaieDto.builder().salaireBrutTotal(n("1000000")).retenueCnpsSalarie(n("42000"))
            .retenueIrpp(n("80000")).autresRetenues(n("20000")).salaireNetTotal(n("999999")).build();
        montant("858000", PaieService.net(dto));
        dto.setRetenueIrpp(n("2000000"));
        assertThrows(BusinessException.class, () -> PaieService.net(dto));
    }

    // ── Lettrage ──

    private static Candidate ligne(UUID compte, String jour, String debit, String credit, String reference) {
        return new Candidate(UUID.randomUUID(), compte, UUID.randomUUID(), null, LocalDate.parse(jour), reference,
            n(debit), n(credit));
    }

    @Test
    void chaqueReglementNeSertQuUneFois() {
        UUID client = UUID.randomUUID();
        Candidate f1 = ligne(client, "2026-01-05", "50000", "0", null);
        Candidate f2 = ligne(client, "2026-02-05", "50000", "0", null);
        Candidate r = ligne(client, "2026-02-10", "0", "50000", null);
        assertEquals(1, LettrageService.apparier(List.of(f1, f2, r)).size());
    }

    @Test
    void laReferencePasseAvantLaDate() {
        UUID client = UUID.randomUUID();
        Candidate f1 = ligne(client, "2026-01-05", "50000", "0", "FAC-1");
        Candidate f2 = ligne(client, "2026-02-05", "50000", "0", "FAC-2");
        Candidate r = ligne(client, "2026-02-04", "0", "50000", "fac-1");
        var paires = LettrageService.apparier(List.of(f1, f2, r));
        assertEquals(f1.id(), paires.get(0).debitId());
    }

    @Test
    void jamaisEntreDeuxComptesNiTropLoin() {
        Candidate f = ligne(UUID.randomUUID(), "2026-01-05", "50000", "0", null);
        Candidate autreCompte = ligne(UUID.randomUUID(), "2026-01-06", "0", "50000", null);
        Candidate tropLoin = ligne(f.compteId(), "2026-09-01", "0", "50000", null);
        assertTrue(LettrageService.apparier(List.of(f, autreCompte, tropLoin)).isEmpty());
    }

    @Test
    void codesEnLettres() {
        assertEquals("A", LettrageService.code(1));
        assertEquals("Z", LettrageService.code(26));
        assertEquals("AA", LettrageService.code(27));
        assertEquals("AZ", LettrageService.code(52));
    }

    // ── Relevé de banque ──

    private final CsvReleveBancaireService lecteur = new CsvReleveBancaireService();

    @Test
    void releveAvecDebitEtCredit() {
        String csv = "Banque Exemple;;;;;\nDate;Date valeur;Libellé;Référence;Débit;Crédit\n"
            + "05/01/2026;06/01/2026;VIR CLIENT ALPHA;V123;;1 250 000,50\n"
            + "07/01/2026;07/01/2026;Frais de tenue de compte;;5 000;\n;;Solde final;;;1 245 000,50\n";
        var releve = lecteur.lire(csv.getBytes(StandardCharsets.UTF_8));
        assertEquals(2, releve.operations().size());
        assertEquals(1, releve.rejets().size());
        var virement = releve.operations().get(0);
        assertTrue(virement.credit());
        montant("1250000.50", virement.montant());
        assertEquals("V123", virement.reference());
        assertEquals(LocalDate.of(2026, 1, 6), virement.dateValeur());
        assertFalse(releve.operations().get(1).credit());
        assertEquals("FRAIS BANCAIRES", releve.operations().get(1).categorie());
    }

    @Test
    void releveAvecMontantSigneEtAccentsWindows() {
        String csv = "date,libellé,montant\n2026-01-05,\"Achat, bureau\",\"-1,500.00\"\n2026-01-06,Remise chèque,2000\n";
        var releve = lecteur.lire(csv.getBytes(Charset.forName("windows-1252")));
        assertEquals("Achat, bureau", releve.operations().get(0).libelle());
        assertFalse(releve.operations().get(0).credit());
        montant("1500", releve.operations().get(0).montant());
        assertEquals("CHEQUE", releve.operations().get(1).categorie());
    }

    @Test
    void releveSansTitresRefuse() {
        assertThrows(BusinessException.class, () -> lecteur.lire("05/01/2026;x;10".getBytes(StandardCharsets.UTF_8)));
    }

    @Test
    void ecrituresDeNombres() {
        montant("1234567.89", CsvReleveBancaireService.nombre("1.234.567,89"));
        montant("1234567.89", CsvReleveBancaireService.nombre("1,234,567.89"));
        montant("150000", CsvReleveBancaireService.nombre("150.000"));
        montant("-12.5", CsvReleveBancaireService.nombre("(12,50)"));
        assertNull(CsvReleveBancaireService.nombre("abc"));
    }
}
