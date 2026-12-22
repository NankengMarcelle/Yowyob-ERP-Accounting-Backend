package com.yowyob.erp.config.auth;

import java.time.Duration;
import java.time.Instant;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;

import com.fasterxml.jackson.databind.JsonNode;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;
import org.springframework.web.reactive.function.client.WebClient;
import reactor.core.publisher.Mono;

/**
 * Vérifie auprès du Kernel qu'une agence appartient bien à l'organisation demandée.
 *
 * <p>Le jeton dit dans quelles agences la personne a un rôle, mais pas de quelle organisation dépend
 * chaque agence. Sans ce contrôle, on pourrait écrire dans une organisation au titre d'une agence
 * d'une autre. En cas de doute (Kernel injoignable), l'accès est refusé.</p>
 */
@Component
@Slf4j
public class AgenceDirectory {

    private static final Duration VALIDITE = Duration.ofHours(1);

    private final WebClient webClient;
    private final Map<String, Instant> confirmees = new ConcurrentHashMap<>();

    @Value("${auth.api.url}")
    private String authApiUrl;

    @Value("${auth.api.timeout:5000}")
    private int timeout;

    @Value("${kernel.client.id:}")
    private String clientId;

    @Value("${kernel.client.secret:}")
    private String clientSecret;

    public AgenceDirectory(WebClient webClient) {
        this.webClient = webClient;
    }

    /** {@code true} si l'agence appartient à l'organisation ; erreur si le Kernel ne répond pas. */
    public Mono<Boolean> appartient(UUID agence, UUID organisation, String jeton) {
        String cle = organisation + ":" + agence;
        Instant limite = confirmees.get(cle);
        if (limite != null && limite.isAfter(Instant.now())) {
            return Mono.just(true);
        }
        return webClient.get()
                .uri(authApiUrl + "/api/auth/me/contexts")
                .headers(h -> {
                    h.setBearerAuth(jeton);
                    if (!clientId.isBlank()) {
                        h.set("X-Client-Id", clientId.trim());
                    }
                    if (!clientSecret.isBlank()) {
                        h.set("X-Api-Key", clientSecret.trim());
                    }
                })
                .retrieve()
                .bodyToMono(JsonNode.class)
                .timeout(Duration.ofMillis(timeout))
                .map(reponse -> contient(reponse, agence, organisation))
                .doOnNext(oui -> {
                    if (oui) {
                        confirmees.put(cle, Instant.now().plus(VALIDITE));
                    }
                })
                .doOnError(e -> log.warn("[AGENCE] Vérification impossible auprès du Kernel : {}", e.getMessage()));
    }

    static boolean contient(JsonNode reponse, UUID agence, UUID organisation) {
        JsonNode donnees = reponse.has("data") ? reponse.get("data") : reponse;
        for (JsonNode contexte : donnees.path("contexts")) {
            if (!organisation.toString().equalsIgnoreCase(contexte.path("organizationId").asText())) {
                continue;
            }
            for (JsonNode option : contexte.path("agencies")) {
                if (agence.toString().equalsIgnoreCase(option.path("agencyId").asText())) {
                    return true;
                }
            }
        }
        return false;
    }
}
