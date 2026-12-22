package com.yowyob.erp.config.organization;

import java.util.UUID;

import io.r2dbc.spi.Connection;
import io.r2dbc.spi.ConnectionFactory;
import io.r2dbc.spi.ConnectionFactoryMetadata;
import io.r2dbc.spi.Wrapped;
import org.reactivestreams.Publisher;
import reactor.core.publisher.Mono;

/**
 * Indique à PostgreSQL l'agence de la requête en cours, sur chaque connexion prise dans la réserve.
 *
 * <p>La base fait ensuite le tri elle-même (migration 042) : les lignes créées reçoivent l'agence, et
 * seules celles de l'agence sont visibles. Sans agence, tout est visible : c'est le récapitulatif de
 * l'organisation. Aucune requête SQL, présente ou future, n'a donc à filtrer sur l'agence.</p>
 *
 * <p>Le réglage est posé à CHAQUE prise de connexion, y compris pour l'effacer : une connexion rendue
 * par une agence ne garde rien pour la requête suivante.</p>
 */
public class AgenceConnectionFactory implements ConnectionFactory, Wrapped<ConnectionFactory> {

    /**
     * Le rôle restreint n'est pris que dans l'espace d'une agence : PostgreSQL n'applique les règles de
     * lignes ni au super-utilisateur, ni au propriétaire des tables.
     */
    private static final String SQL_AGENCE = """
            SELECT set_config('app.agence_id', $1, false),
                   set_config('role', COALESCE((SELECT rolname::text FROM pg_roles
                       WHERE rolname = 'compta_agence' AND pg_has_role(session_user, oid, 'MEMBER')), 'none'), false)
            """;
    private static final String SQL_ORGANISATION =
            "SELECT set_config('role', 'none', false), set_config('app.agence_id', '', false)";
    private static final String SQL_CONTROLE = "SELECT row_security_active('ecritures_comptables')";

    private final ConnectionFactory origine;

    public AgenceConnectionFactory(ConnectionFactory origine) {
        this.origine = origine;
    }

    @Override
    public Publisher<? extends Connection> create() {
        return Mono.deferContextual(ctx -> {
            UUID agence = ctx.getOrDefault(ReactiveOrganizationContext.AGENCY_ID_KEY, null);
            return Mono.<Connection>from(origine.create())
                    .flatMap(connexion -> preparer(connexion, agence)
                            .thenReturn(connexion)
                            // Une connexion dont l'agence n'est pas sûre n'est jamais remise à l'appelant.
                            .onErrorResume(erreur -> Mono.from(connexion.close())
                                    .onErrorResume(ignoree -> Mono.empty())
                                    .then(Mono.error(erreur))));
        });
    }

    private static Mono<Void> preparer(Connection connexion, UUID agence) {
        if (agence == null) {
            return executer(connexion.createStatement(SQL_ORGANISATION).execute()).then();
        }
        return executer(connexion.createStatement(SQL_AGENCE).bind("$1", agence.toString()).execute())
                .then(Mono.defer(() -> executer(connexion.createStatement(SQL_CONTROLE).execute())))
                .filter(Boolean.TRUE::equals)
                .switchIfEmpty(Mono.error(() -> new IllegalStateException(
                        "La séparation des agences n'est pas active dans la base : accès refusé.")))
                .then();
    }

    private static Mono<Object> executer(Publisher<? extends io.r2dbc.spi.Result> resultats) {
        return reactor.core.publisher.Flux.from(resultats)
                .concatMap(resultat -> resultat.map((ligne, meta) -> ligne.get(0)))
                .collectList()
                .flatMap(valeurs -> valeurs.isEmpty() ? Mono.empty() : Mono.just(valeurs.get(0)));
    }

    @Override
    public ConnectionFactoryMetadata getMetadata() {
        return origine.getMetadata();
    }

    @Override
    public ConnectionFactory unwrap() {
        return origine;
    }
}
