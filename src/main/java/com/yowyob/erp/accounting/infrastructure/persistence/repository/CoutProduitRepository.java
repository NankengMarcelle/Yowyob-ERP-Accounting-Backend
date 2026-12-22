package com.yowyob.erp.accounting.infrastructure.persistence.repository;

import com.yowyob.erp.accounting.domain.model.CoutProduit;
import org.springframework.data.r2dbc.repository.Query;
import org.springframework.data.r2dbc.repository.R2dbcRepository;
import org.springframework.stereotype.Repository;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

import java.util.UUID;

@Repository
public interface CoutProduitRepository extends R2dbcRepository<CoutProduit, UUID> {
    Flux<CoutProduit> findByOrganizationId(UUID organizationId);

    Flux<CoutProduit> findByOrganizationIdAndPeriodeId(UUID organizationId, UUID periodeId);

    /** Fiche de l'espace ouvert : celle de l'agence, ou celle saisie au niveau de l'organisation. */
    @Query("""
            SELECT * FROM couts_produits
            WHERE organization_id = :organizationId AND UPPER(produit_code) = UPPER(:produitCode)
              AND periode_id = :periodeId AND agence_id IS NOT DISTINCT FROM agence_courante()
            """)
    Mono<CoutProduit> findByOrganizationIdAndProduitCodeIgnoreCaseAndPeriodeId(
        UUID organizationId, String produitCode, UUID periodeId);
}
