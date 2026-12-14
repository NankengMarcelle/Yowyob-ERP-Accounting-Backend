package com.yowyob.erp.config.auth;

import lombok.RequiredArgsConstructor;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;
import reactor.core.publisher.Mono;

import java.util.Map;

/**
 * Contrôleur d'authentification exposé sur /api/auth/*.
 *
 * <p>La connexion et l'inscription ne passent plus par ce backend : elles se font sur le portail
 * YowAuth, puis le code reçu est échangé par {@link SsoController} ({@code /api/auth/sso/**}).
 * Les anciens relais (login, identify, discover-contexts, select-context) ont été retirés.</p>
 */
@RestController
@RequestMapping("/api/auth")
@RequiredArgsConstructor
public class AuthController {

    private final AuthService authService;

    /**
     * Indique si le service d'authentification externe (Kernel) est joignable.
     */
    @GetMapping("/health")
    public Mono<ResponseEntity<Map<String, Object>>> health() {
        return authService.isExternalServiceAvailable()
            .map(available -> ResponseEntity.ok(Map.of(
                "externalAuthAvailable", available,
                "mode", available ? "external" : "unavailable"
            )));
    }
}
