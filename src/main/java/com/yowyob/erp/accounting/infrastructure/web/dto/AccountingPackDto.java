package com.yowyob.erp.accounting.infrastructure.web.dto;

import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

/** Un référentiel comptable installable d'un seul coup (OHADA, plan français…). */
@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
public class AccountingPackDto {
    private String code;
    private String name;
    private String zone;
    private String description;
    /** {@code false} : le référentiel est annoncé, mais son contenu n'est pas encore livré. */
    private boolean available;
}
