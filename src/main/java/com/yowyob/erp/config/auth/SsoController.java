package com.yowyob.erp.config.auth;

import lombok.Data;
import lombok.RequiredArgsConstructor;
import org.springframework.http.HttpHeaders;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;
import reactor.core.publisher.Mono;

import java.util.LinkedHashMap;
import java.util.Map;

/**
 * Connexion et inscription par le portail YowAuth (voir {@link SsoService}).
 *
 * <p>Ouvert sans jeton ({@code /api/auth/**} dans {@code SecurityConfig}) : c'est l'étape qui
 * produit le jeton. Le renouvellement, la déconnexion et la liste des organisations passent par le
 * relais {@code /api/kernel/**}, qui ajoute déjà les identifiants de notre application cliente.</p>
 */
@RestController
@RequestMapping("/api/auth/sso")
@RequiredArgsConstructor
public class SsoController {

    private final SsoService ssoService;

    @Data
    public static class TokenRequest {
        private String code;
        private String redirectUri;
        private String codeVerifier;
    }

    /** Adresse de la page d'autorisation du portail et identifiant client à lui présenter. */
    @GetMapping("/config")
    public Mono<ResponseEntity<Object>> config() {
        return ssoService.config()
                .map(config -> ResponseEntity.ok().body((Object) config))
                .onErrorResume(SsoService.SsoException.class,
                        e -> Mono.just(error(e.status(), e.error(), e.getMessage())));
    }

    /** Échange le code du portail contre les jetons de l'utilisateur. Jamais mis en cache. */
    @PostMapping("/token")
    public Mono<ResponseEntity<Object>> token(@RequestBody TokenRequest request) {
        TokenRequest body = request == null ? new TokenRequest() : request;
        return ssoService.exchange(body.getCode(), body.getRedirectUri(), body.getCodeVerifier())
                .map(tokens -> ResponseEntity.ok()
                        .header(HttpHeaders.CACHE_CONTROL, "no-store")
                        .header("Pragma", "no-cache")
                        .<Object>body(tokens))
                .onErrorResume(SsoService.SsoException.class, e -> Mono.just(error(e.status(), e.error(), e.getMessage())))
                .onErrorResume(e -> !(e instanceof SsoService.SsoException), e -> Mono.just(error(502,
                        "kernel_unavailable", "Service d'authentification indisponible, réessayez plus tard.")));
    }

    private static ResponseEntity<Object> error(int status, String error, String message) {
        Map<String, Object> body = new LinkedHashMap<>();
        body.put("error", error);
        body.put("message", message);
        return ResponseEntity.status(status).body(body);
    }
}
