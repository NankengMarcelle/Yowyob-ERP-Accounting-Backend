package com.yowyob.erp.accounting.application.service;

import java.math.BigDecimal;
import java.math.RoundingMode;
import java.nio.ByteBuffer;
import java.nio.charset.CharacterCodingException;
import java.nio.charset.Charset;
import java.nio.charset.StandardCharsets;
import java.text.Normalizer;
import java.time.LocalDate;
import java.time.format.DateTimeFormatter;
import java.time.format.DateTimeFormatterBuilder;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;

import org.springframework.stereotype.Service;

import com.yowyob.erp.shared.domain.exception.BusinessException;

/**
 * Lecture d'un relevé de banque au format CSV.
 *
 * <p>Les colonnes sont reconnues par leur titre (date, libellé, débit et crédit, ou un seul montant
 * signé) : chaque banque a sa propre présentation. Une ligne illisible est signalée, jamais devinée.</p>
 */
@Service
public class CsvReleveBancaireService {

    private static final List<DateTimeFormatter> DATES = List.of(format("d/M/uuuu"), format("d-M-uuuu"),
        format("d.M.uuuu"), format("uuuu-M-d"), format("d/M/uu"), format("d MMM uuuu"), format("d MMMM uuuu"));

    /** Opération lue ; {@code credit} : l'argent entre sur le compte. */
    public record Operation(LocalDate date, LocalDate dateValeur, String libelle, String reference, BigDecimal montant,
            boolean credit, String categorie) {
    }

    public record Releve(List<Operation> operations, List<String> rejets) {
    }

    private record Colonnes(int date, int dateValeur, int libelle, int reference, int montant, int debit, int credit) {
    }

    public Releve lire(byte[] contenu) {
        List<String> lignes = decoder(contenu).lines().filter(l -> !l.isBlank()).toList();
        for (int i = 0; i < Math.min(lignes.size(), 30); i++) {
            char separateur = separateur(lignes.get(i));
            Colonnes colonnes = colonnes(decouper(lignes.get(i), separateur));
            if (colonnes != null) {
                return operations(lignes.subList(i + 1, lignes.size()), separateur, colonnes, i + 2);
            }
        }
        throw new BusinessException("Colonnes non reconnues. Le fichier CSV doit avoir une ligne de titres avec : "
            + "Date, Libellé, puis Débit et Crédit (ou Montant).");
    }

    private Releve operations(List<String> lignes, char separateur, Colonnes c, int premiereLigne) {
        List<Operation> operations = new ArrayList<>();
        List<String> rejets = new ArrayList<>();
        for (int i = 0; i < lignes.size(); i++) {
            List<String> cellules = decouper(lignes.get(i), separateur);
            LocalDate date = date(cellule(cellules, c.date()));
            BigDecimal montant = c.montant() >= 0 ? nombre(cellule(cellules, c.montant()))
                : soustraire(nombre(cellule(cellules, c.credit())), nombre(cellule(cellules, c.debit())));
            String libelle = cellule(cellules, c.libelle()).replaceAll("\\s+", " ").trim();
            if (date == null || montant == null || montant.signum() == 0 || libelle.isEmpty()) {
                // Les lignes de solde ou de total n'ont pas de date : on les signale sans bloquer l'import.
                rejets.add("Ligne " + (premiereLigne + i) + " : " + (date == null ? "date illisible"
                    : libelle.isEmpty() ? "libellé absent" : "montant illisible"));
                continue;
            }
            operations.add(new Operation(date, date(cellule(cellules, c.dateValeur())), court(libelle),
                court(cellule(cellules, c.reference())), montant.abs(), montant.signum() > 0, categorie(libelle)));
        }
        return new Releve(operations, rejets);
    }

    private static Colonnes colonnes(List<String> titres) {
        int date = -1, valeur = -1, libelle = -1, reference = -1, montant = -1, debit = -1, credit = -1;
        for (int i = 0; i < titres.size(); i++) {
            String t = sansAccent(titres.get(i));
            if (t.contains("date") && t.contains("valeur") || t.equals("valeur")) {
                valeur = valeur < 0 ? i : valeur;
            } else if (t.contains("date")) {
                date = date < 0 ? i : date;
            } else if (t.contains("debit") || t.contains("retrait")) {
                debit = debit < 0 ? i : debit;
            } else if (t.contains("credit") || t.contains("versement")) {
                credit = credit < 0 ? i : credit;
            } else if (t.contains("montant") || t.contains("amount")) {
                montant = montant < 0 ? i : montant;
            } else if (t.contains("libell") || t.contains("description") || t.contains("motif")
                || t.contains("intitul") || t.equals("operation")) {
                libelle = libelle < 0 ? i : libelle;
            } else if (t.contains("ref") || t.contains("piece") || t.contains("cheque")) {
                reference = reference < 0 ? i : reference;
            }
        }
        boolean montants = montant >= 0 || debit >= 0 && credit >= 0;
        return date >= 0 && libelle >= 0 && montants
            ? new Colonnes(date, valeur, libelle, reference, debit >= 0 && credit >= 0 ? -1 : montant, debit, credit)
            : null;
    }

    private static char separateur(String ligne) {
        char choisi = ';';
        long max = 0;
        for (char s : new char[] { ';', '\t', '|', ',' }) {
            long n = ligne.chars().filter(c -> c == s).count();
            if (n > max) {
                max = n;
                choisi = s;
            }
        }
        return choisi;
    }

    /** Découpe une ligne en tenant compte des guillemets : {@code "1,500.00"} reste un seul montant. */
    private static List<String> decouper(String ligne, char separateur) {
        List<String> cellules = new ArrayList<>();
        StringBuilder cellule = new StringBuilder();
        boolean guillemets = false;
        for (int i = 0; i < ligne.length(); i++) {
            char c = ligne.charAt(i);
            if (c == '"') {
                if (guillemets && i + 1 < ligne.length() && ligne.charAt(i + 1) == '"') {
                    cellule.append('"');
                    i++;
                } else {
                    guillemets = !guillemets;
                }
            } else if (c == separateur && !guillemets) {
                cellules.add(cellule.toString().trim());
                cellule.setLength(0);
            } else {
                cellule.append(c);
            }
        }
        cellules.add(cellule.toString().trim());
        return cellules;
    }

    private static String cellule(List<String> cellules, int i) {
        return i >= 0 && i < cellules.size() ? cellules.get(i) : "";
    }

    private static LocalDate date(String texte) {
        String propre = texte.trim().toLowerCase(Locale.FRENCH);
        for (DateTimeFormatter f : DATES) {
            try {
                return LocalDate.parse(propre, f);
            } catch (java.time.format.DateTimeParseException e) {
                // format suivant
            }
        }
        return null;
    }

    /**
     * {@code 1 234 567,89}, {@code 1.234.567,89} et {@code 1,234,567.89} donnent le même nombre.
     * Un seul séparateur suivi de trois chiffres est un séparateur de milliers (« 150.000 » FCFA).
     */
    static BigDecimal nombre(String texte) {
        String t = texte.replaceAll("[^0-9,.()+-]", "");
        boolean negatif = t.contains("-") || t.startsWith("(");
        t = t.replaceAll("[()+-]", "");
        if (t.isEmpty()) {
            return null;
        }
        int dernier = Math.max(t.lastIndexOf(','), t.lastIndexOf('.'));
        if (dernier >= 0) {
            char s = t.charAt(dernier);
            boolean unique = t.indexOf(s) == dernier;
            boolean deuxSortes = t.indexOf(',') >= 0 && t.indexOf('.') >= 0;
            boolean decimal = unique && (deuxSortes || t.length() - dernier - 1 != 3);
            String entier = t.substring(0, dernier).replaceAll("[,.]", "");
            t = decimal ? entier + "." + t.substring(dernier + 1) : entier + t.substring(dernier + 1);
        }
        try {
            BigDecimal n = new BigDecimal(t).setScale(2, RoundingMode.HALF_UP);
            return negatif ? n.negate() : n;
        } catch (NumberFormatException e) {
            return null;
        }
    }

    /** Colonnes séparées : un débit peut être écrit avec ou sans signe moins. */
    private static BigDecimal soustraire(BigDecimal credit, BigDecimal debit) {
        if (credit == null && debit == null) {
            return null;
        }
        return (credit == null ? BigDecimal.ZERO : credit.abs()).subtract(debit == null ? BigDecimal.ZERO : debit.abs());
    }

    private static String categorie(String libelle) {
        String l = sansAccent(libelle);
        if (l.contains("frais") || l.contains("commission") || l.contains("agios")) {
            return "FRAIS BANCAIRES";
        }
        if (l.contains("chq") || l.contains("cheque")) {
            return "CHEQUE";
        }
        if (l.contains("retrait") || l.contains("gab")) {
            return "RETRAIT";
        }
        if (l.matches("(^|.*\\W)vir(\\W.*|$)") || l.contains("virement")) {
            return "VIREMENT";
        }
        return l.contains("carte") || l.matches("(^|.*\\W)cb(\\W.*|$)") ? "CARTE" : "AUTRE";
    }

    /** UTF-8, sinon l'encodage d'Excel sous Windows. */
    private static String decoder(byte[] contenu) {
        String texte;
        try {
            texte = StandardCharsets.UTF_8.newDecoder().decode(ByteBuffer.wrap(contenu)).toString();
        } catch (CharacterCodingException e) {
            texte = new String(contenu, Charset.forName("windows-1252"));
        }
        return texte.startsWith("\uFEFF") ? texte.substring(1) : texte;
    }

    private static String sansAccent(String s) {
        return Normalizer.normalize(s, Normalizer.Form.NFD).replaceAll("\\p{M}", "").toLowerCase(Locale.ROOT).trim();
    }

    private static String court(String s) {
        return s.length() <= 255 ? s : s.substring(0, 255);
    }

    private static DateTimeFormatter format(String motif) {
        return new DateTimeFormatterBuilder().parseCaseInsensitive().appendPattern(motif).toFormatter(Locale.FRENCH);
    }
}
