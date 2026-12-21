package com.yowyob.erp.accounting.infrastructure.web.dto;

import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

import java.util.List;

/** Ce que l'organisation possède déjà d'un pack, et ce qu'il lui est permis de faire. */
@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
public class AccountingPackStateDto {

    private String code;
    private int year;
    private Situation situation;
    /** Écritures et brouillards déjà saisis : dès qu'il y en a, le plan ne peut plus être remplacé. */
    private long entriesCount;
    /** Comptes propres à l'organisation, absents du standard. */
    private long customAccountsCount;
    private List<Element> elements;
    private List<Action> actions;

    public enum Situation { NOT_INITIALIZED, PARTIAL, COMPLETE }

    public enum Mode {
        /** Première installation, ou ajout de ce qui manque sans toucher à l'existant. */
        COMPLETE,
        /** Retour du plan comptable au standard, possible seulement sans écriture. */
        RESET
    }

    @Data
    @Builder
    @NoArgsConstructor
    @AllArgsConstructor
    public static class Element {
        private String key;
        private String label;
        private long expected;
        private long present;
        /** {@code false} : élément proposé en option, il ne compte pas dans la situation. */
        private boolean required;
    }

    @Data
    @Builder
    @NoArgsConstructor
    @AllArgsConstructor
    public static class Action {
        private Mode mode;
        private boolean allowed;
        /** Explication affichée quand l'action est refusée. */
        private String reason;
    }
}
