package com.yowyob.erp.accounting.infrastructure.web.dto;

import java.util.List;

/** Résultat de l'import d'un relevé : lignes ajoutées, déjà connues, et lignes illisibles avec la raison. */
public record ImportReleveDto(int importees, int dejaPresentes, List<String> rejets) {
}
