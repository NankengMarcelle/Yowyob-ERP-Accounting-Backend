package com.yowyob.erp.config.auth;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.http.HttpHeaders;
import org.springframework.http.MediaType;
import org.springframework.stereotype.Service;
import org.springframework.util.LinkedMultiValueMap;
import org.springframework.util.MultiValueMap;
import org.springframework.web.reactive.function.BodyInserters;
import org.springframework.web.reactive.function.client.WebClient;
import org.springframework.web.reactive.function.client.WebClientResponseException;
import reactor.core.publisher.Mono;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.Base64;

/**
 * Connexion par le portail YowAuth : code d'autorisation OAuth 2 avec PKCE (RFC 6749 §4.1, RFC 7636).
 *
 * <ol>
 *   <li>Le front envoie l'utilisateur sur la page d'autorisation du portail avec notre
 *       {@code client_id}, son adresse de retour et un défi PKCE.</li>
 *   <li>Le portail authentifie (ou inscrit) l'utilisateur, puis le renvoie avec un code à usage
 *       unique (60 s).</li>
 *   <li>Ce service échange le code auprès du Kernel ({@code POST /oauth2/token},
 *       {@code grant_type=authorization_code}) avec le secret de notre application cliente. Le
 *       secret ne quitte jamais le serveur : c'est la raison d'être de cet échange côté backend.</li>
 * </ol>
 *
 * <p>Le Kernel vérifie lui-même que le code a été émis pour notre client, vers la même adresse de
 * retour (enregistrée à l'avance), avec le vérificateur PKCE que seul le navigateur connaît.</p>
 */
@Service
@Slf4j
public class SsoService {

    static final String AUTHORIZATION_CODE_GRANT = "authorization_code";
    private static final ObjectMapper JSON = new ObjectMapper();

    private final WebClient webClient;
    private final String kernelBaseUrl;
    private final String clientId;
    private final String clientSecret;
    private final String authorizationEndpoint;
    private final Duration timeout;

    /** Durée pendant laquelle l'adresse lue dans le document de découverte du Kernel est réutilisée. */
    static final Duration DISCOVERY_TTL = Duration.ofHours(1);
    private volatile String discoveredEndpoint;
    private volatile Instant discoveredAt = Instant.EPOCH;

    public SsoService(
            @Qualifier("genericWebClient") WebClient webClient,
            @Value("${auth.api.url}") String kernelBaseUrl,
            @Value("${kernel.client.id:}") String clientId,
            @Value("${kernel.client.secret:}") String clientSecret,
            @Value("${auth.sso.authorization-endpoint:}") String authorizationEndpoint,
            @Value("${auth.api.timeout:5000}") int timeoutMs) {
        this.webClient = webClient;
        this.kernelBaseUrl = kernelBaseUrl.replaceAll("/+$", "");
        this.clientId = clientId == null ? "" : clientId.trim();
        this.clientSecret = clientSecret == null ? "" : clientSecret.trim();
        this.authorizationEndpoint = authorizationEndpoint == null ? "" : authorizationEndpoint.trim();
        this.timeout = Duration.ofMillis(timeoutMs);
    }

    /**
     * Ce dont le front a besoin pour construire la redirection vers le portail. Rien de secret.
     *
     * <p>L'adresse du portail n'est jamais écrite dans le code. Par ordre de priorité :</p>
     * <ol>
     *   <li>{@code AUTH_SSO_AUTHORIZATION_ENDPOINT}, si le serveur la fixe (forçage) ;</li>
     *   <li>sinon le document de découverte OpenID du Kernel auquel ce backend est branché
     *       ({@code GET /.well-known/openid-configuration}, champ {@code authorization_endpoint}).
     *       Le portail est ainsi toujours celui du même environnement que le Kernel :
     *       {@code auth-dev} pour le Kernel de dev, {@code auth} pour celui de production.</li>
     * </ol>
     *
     * @return une erreur {@code sso_not_configured} (503) si l'identifiant client manque ou si
     *         aucune adresse de portail n'a pu être obtenue
     */
    public Mono<SsoConfig> config() {
        if (clientId.isEmpty()) {
            return Mono.error(notConfigured());
        }
        return authorizationEndpoint()
                .map(endpoint -> new SsoConfig(endpoint, clientId, "ACCOUNTING"));
    }

    private Mono<String> authorizationEndpoint() {
        if (!authorizationEndpoint.isEmpty()) {
            return Mono.just(authorizationEndpoint);
        }
        String cached = discoveredEndpoint;
        if (cached != null && Instant.now().isBefore(discoveredAt.plus(DISCOVERY_TTL))) {
            return Mono.just(cached);
        }
        return webClient.get()
                .uri(kernelBaseUrl + "/.well-known/openid-configuration")
                .accept(MediaType.APPLICATION_JSON)
                .retrieve()
                .bodyToMono(JsonNode.class)
                .timeout(timeout)
                .map(SsoService::readAuthorizationEndpoint)
                .doOnNext(endpoint -> {
                    discoveredEndpoint = endpoint;
                    discoveredAt = Instant.now();
                })
                .onErrorMap(e -> !(e instanceof SsoException), e -> {
                    log.warn("[SSO] Document de découverte du Kernel illisible ({}) : {}",
                            kernelBaseUrl, e.toString());
                    return notConfigured();
                })
                // Kernel injoignable un instant : on garde la dernière adresse connue, s'il y en a une.
                .onErrorResume(SsoException.class, e -> discoveredEndpoint != null
                        ? Mono.just(discoveredEndpoint) : Mono.error(e));
    }

    /** Lit {@code authorization_endpoint} et refuse tout ce qui n'est pas une adresse https (ou localhost). */
    static String readAuthorizationEndpoint(JsonNode json) {
        String endpoint = text(json, "authorization_endpoint");
        if (endpoint == null
                || !(endpoint.startsWith("https://") || endpoint.startsWith("http://localhost"))) {
            log.warn("[SSO] Le Kernel ne publie pas d'adresse de portail utilisable : {}", endpoint);
            throw notConfigured();
        }
        return endpoint.trim();
    }

    private static SsoException notConfigured() {
        return new SsoException(503, "sso_not_configured",
                "La connexion Yowyob n'est pas configurée sur ce serveur. Contactez l'administrateur.");
    }

    /**
     * Échange le code reçu du portail contre les jetons de l'utilisateur.
     *
     * @throws SsoException {@code invalid_request} si un paramètre manque, sinon l'erreur du Kernel
     */
    public Mono<SsoTokens> exchange(String code, String redirectUri, String codeVerifier) {
        return Mono.defer(() -> {
            if (isBlank(code) || isBlank(redirectUri) || isBlank(codeVerifier)) {
                return Mono.error(new SsoException(400, "invalid_request",
                        "Paramètres de connexion incomplets (code, redirectUri, codeVerifier)."));
            }
            if (clientId.isEmpty() || clientSecret.isEmpty()) {
                return Mono.error(new SsoException(500, "sso_not_configured",
                        "Le client Kernel du backend (kernel.client.id / kernel.client.secret) n'est pas configuré."));
            }

            MultiValueMap<String, String> form = new LinkedMultiValueMap<>();
            form.add("grant_type", AUTHORIZATION_CODE_GRANT);
            form.add("code", code.trim());
            form.add("redirect_uri", redirectUri.trim());
            form.add("code_verifier", codeVerifier.trim());

            return webClient.post()
                    .uri(kernelBaseUrl + "/oauth2/token")
                    .header(HttpHeaders.AUTHORIZATION, basicAuthorization(clientId, clientSecret))
                    .contentType(MediaType.APPLICATION_FORM_URLENCODED)
                    .accept(MediaType.APPLICATION_JSON)
                    .body(BodyInserters.fromFormData(form))
                    .retrieve()
                    .bodyToMono(JsonNode.class)
                    .timeout(timeout)
                    .map(SsoService::parseTokens)
                    .onErrorMap(WebClientResponseException.class, SsoService::fromKernelError);
        });
    }

    /** Lit la réponse {@code authorization_code} du Kernel (noms snake_case, RFC 6749 §5.1). */
    static SsoTokens parseTokens(JsonNode json) {
        String accessToken = text(json, "access_token");
        if (accessToken == null) {
            throw new SsoException(502, "invalid_kernel_response", "Le Kernel n'a pas renvoyé de jeton d'accès.");
        }
        return new SsoTokens(
                accessToken,
                text(json, "refresh_token"),
                json.path("expires_in").asLong(0),
                json.hasNonNull("refresh_expires_in") ? json.get("refresh_expires_in").asLong() : null,
                text(json, "tenant_id"),
                text(json, "organization_id"),
                text(json, "user_id"));
    }

    /**
     * Traduit un refus du Kernel. Un code invalide, expiré, déjà utilisé ou une adresse de retour
     * non enregistrée ({@code invalid_grant}, {@code invalid_request}) est une erreur de l'utilisateur
     * qu'il corrige en recommençant (400) ; un client refusé ({@code invalid_client}) est une erreur
     * de configuration du serveur (502).
     */
    static SsoException fromKernelError(WebClientResponseException error) {
        String oauthError = null;
        String description = null;
        try {
            JsonNode body = JSON.readTree(error.getResponseBodyAsString());
            oauthError = text(body, "error");
            description = firstNonNull(text(body, "error_description"), text(body, "message"));
        } catch (Exception ignored) {
            // Corps illisible : on s'en tient au statut.
        }
        log.warn("[SSO] Échange du code refusé par le Kernel ({}) : {} {}",
                error.getStatusCode().value(), oauthError, description);
        if ("invalid_client".equals(oauthError) || error.getStatusCode().value() == 401) {
            return new SsoException(502, "invalid_client",
                    "Le Kernel refuse l'application cliente du backend : vérifier kernel.client.id / kernel.client.secret.");
        }
        if (error.getStatusCode().is4xxClientError()) {
            return new SsoException(400, oauthError == null ? "invalid_grant" : oauthError,
                    "Le code de connexion est invalide ou a expiré. Recommencez la connexion.");
        }
        return new SsoException(502, "kernel_unavailable",
                "Service d'authentification indisponible, réessayez plus tard.");
    }

    static String basicAuthorization(String id, String secret) {
        String raw = id + ":" + secret;
        return "Basic " + Base64.getEncoder().encodeToString(raw.getBytes(StandardCharsets.UTF_8));
    }

    private static String text(JsonNode node, String field) {
        if (node == null || !node.hasNonNull(field)) {
            return null;
        }
        String value = node.get(field).asText();
        return value.isBlank() ? null : value;
    }

    private static String firstNonNull(String a, String b) {
        return a != null ? a : b;
    }

    private static boolean isBlank(String value) {
        return value == null || value.isBlank();
    }

    /** Paramètres publics de la redirection vers le portail. */
    public record SsoConfig(String authorizationEndpoint, String clientId, String serviceCode) {
    }

    /** Jetons et contexte renvoyés au front (camelCase, comme le reste de l'API). */
    public record SsoTokens(
            String accessToken,
            String refreshToken,
            long expiresIn,
            Long refreshExpiresIn,
            String tenantId,
            String organizationId,
            String userId) {
    }

    /** Erreur lisible, avec le statut HTTP à renvoyer au front. */
    public static class SsoException extends RuntimeException {
        private final int status;
        private final String error;

        public SsoException(int status, String error, String message) {
            super(message);
            this.status = status;
            this.error = error;
        }

        public int status() {
            return status;
        }

        public String error() {
            return error;
        }
    }
}
