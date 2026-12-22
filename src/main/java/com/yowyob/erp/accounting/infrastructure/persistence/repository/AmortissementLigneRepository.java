package com.yowyob.erp.accounting.infrastructure.persistence.repository;
import com.yowyob.erp.accounting.domain.port.out.AmortissementLigneRepositoryPort;

import com.yowyob.erp.accounting.domain.model.AmortissementLigne;
import org.springframework.data.r2dbc.repository.Query;
import org.springframework.data.r2dbc.repository.R2dbcRepository;
import org.springframework.data.repository.query.Param;
import org.springframework.stereotype.Repository;
import reactor.core.publisher.Flux;
import java.time.LocalDate;
import java.util.UUID;

@Repository
public interface AmortissementLigneRepository extends R2dbcRepository<AmortissementLigne, UUID>, AmortissementLigneRepositoryPort {
    Flux<AmortissementLigne> findByImmoId(UUID immoId);

    Flux<AmortissementLigne> findByExerciceId(UUID exerciceId);

    Flux<AmortissementLigne> findByExerciceIdAndComptabiliseeFalse(UUID exerciceId);

    /** Annuités pas encore comptabilisées des biens actifs, échues dans l'exercice. */
    @Query("SELECT l.* FROM amortissements_lignes l JOIN immobilisations i ON i.id = l.immo_id "
        + "WHERE i.organization_id = :org AND i.statut = 'ACTIF' AND l.comptabilisee = false "
        + "AND l.date_echeance BETWEEN :debut AND :fin ORDER BY i.code")
    Flux<AmortissementLigne> findAComptabiliser(@Param("org") UUID org, @Param("debut") LocalDate debut,
        @Param("fin") LocalDate fin);
}
