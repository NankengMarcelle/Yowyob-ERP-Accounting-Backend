package com.yowyob.erp.accounting.infrastructure.persistence.repository;

import com.yowyob.erp.accounting.domain.model.PeriodeAnalytique;
import org.springframework.data.r2dbc.repository.Modifying;
import org.springframework.data.r2dbc.repository.Query;
import org.springframework.data.r2dbc.repository.R2dbcRepository;
import org.springframework.stereotype.Repository;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import java.util.UUID;

@Repository
public interface PeriodeAnalytiqueRepository extends R2dbcRepository<PeriodeAnalytique, UUID> {
    Flux<PeriodeAnalytique> findByOrganizationId(UUID organizationId);
    Flux<PeriodeAnalytique> findByOrganizationIdAndStatut(UUID organizationId, String statut);
    Flux<PeriodeAnalytique> findByOrganizationIdAndExerciceId(UUID organizationId, UUID exerciceId);

    /**
     * Crée la période analytique de chaque période comptable qui n'en a pas encore, avec le même
     * identifiant : charges, coûts, concordance et écritures désignent ainsi la même période.
     */
    @Modifying
    @Query("""
        INSERT INTO periodes_analytiques
            (id, organization_id, exercice_id, code, libelle, date_debut, date_fin, statut, created_by)
        SELECT pc.id, pc.organization_id, pc.exercice_id, LEFT(pc.code, 20), LEFT(pc.code, 100),
               pc.date_debut, pc.date_fin,
               CASE WHEN pc.cloturee THEN 'CLOTUREE' ELSE 'OUVERTE' END, 'system'
        FROM periodes_comptables pc
        WHERE pc.organization_id = :organizationId
        ON CONFLICT (id) DO NOTHING
        """)
    Mono<Integer> alignerSurPeriodesComptables(UUID organizationId);
}
