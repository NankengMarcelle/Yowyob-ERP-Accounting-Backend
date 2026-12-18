package com.yowyob.erp.config.auth;

import org.junit.jupiter.api.Test;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpMethod;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.http.codec.HttpMessageWriter;
import org.springframework.http.server.reactive.ServerHttpRequest;
import org.springframework.mock.http.client.reactive.MockClientHttpRequest;
import org.springframework.web.reactive.function.BodyInserter;
import org.springframework.web.reactive.function.client.ClientRequest;
import org.springframework.web.reactive.function.client.ClientResponse;
import org.springframework.web.reactive.function.client.ExchangeStrategies;
import org.springframework.web.reactive.function.client.WebClient;
import reactor.core.publisher.Mono;

import java.net.URLDecoder;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class SsoServiceTest {

    private static final String KERNEL = "http://kernel:8080/";

    /** Kernel simulé : mémorise la requête reçue et répond avec le statut et le corps donnés. */
    private static final class FakeKernel {
        final AtomicReference<ClientRequest> request = new AtomicReference<>();
        final AtomicReference<String> body = new AtomicReference<>();

        WebClient client(HttpStatus status, String json) {
            return WebClient.builder()
                    .exchangeFunction(req -> {
                        request.set(req);
                        body.set(readBody(req));
                        return Mono.just(ClientResponse.create(status)
                                .header(HttpHeaders.CONTENT_TYPE, MediaType.APPLICATION_JSON_VALUE)
                                .body(json)
                                .build());
                    })
                    .build();
        }
    }

    private static String readBody(ClientRequest request) {
        MockClientHttpRequest mock = new MockClientHttpRequest(request.method(), request.url());
        List<HttpMessageWriter<?>> writers = ExchangeStrategies.withDefaults().messageWriters();
        request.body().insert(mock, new BodyInserter.Context() {
            @Override
            public List<HttpMessageWriter<?>> messageWriters() {
                return writers;
            }

            @Override
            public Optional<ServerHttpRequest> serverRequest() {
                return Optional.empty();
            }

            @Override
            public Map<String, Object> hints() {
                return Map.of();
            }
        }).block();
        return URLDecoder.decode(mock.getBodyAsString().block(), StandardCharsets.UTF_8);
    }

    private static SsoService service(WebClient client, String clientId, String secret) {
        return new SsoService(client, KERNEL, clientId, secret, "https://auth.yowyob.com/authorize", 5000);
    }

    @Test
    void echangeLeCodeAupresDuKernelAvecLeSecretDuClient() {
        FakeKernel kernel = new FakeKernel();
        WebClient client = kernel.client(HttpStatus.OK, """
                {"access_token":"jwt-access","token_type":"Bearer","expires_in":900,
                 "refresh_token":"jwt-refresh","refresh_expires_in":2592000,"scope":null,
                 "tenant_id":"11111111-1111-1111-1111-111111111111",
                 "organization_id":"22222222-2222-2222-2222-222222222222",
                 "user_id":"33333333-3333-3333-3333-333333333333"}""");

        SsoService.SsoTokens tokens = service(client, "accounting-backend", "s3cret")
                .exchange("le-code", "https://accounting.yowyob.com/auth/callback", "v".repeat(43))
                .block();

        ClientRequest sent = kernel.request.get();
        assertEquals(HttpMethod.POST, sent.method());
        assertEquals("http://kernel:8080/oauth2/token", sent.url().toString());
        assertEquals(SsoService.basicAuthorization("accounting-backend", "s3cret"),
                sent.headers().getFirst(HttpHeaders.AUTHORIZATION));
        String form = kernel.body.get();
        assertTrue(form.contains("grant_type=authorization_code"), form);
        assertTrue(form.contains("code=le-code"), form);
        assertTrue(form.contains("redirect_uri=https://accounting.yowyob.com/auth/callback"), form);
        assertTrue(form.contains("code_verifier=" + "v".repeat(43)), form);
        assertTrue(!form.contains("s3cret"), "le secret ne doit pas voyager dans le corps");

        assertEquals("jwt-access", tokens.accessToken());
        assertEquals("jwt-refresh", tokens.refreshToken());
        assertEquals(900, tokens.expiresIn());
        assertEquals(2592000L, tokens.refreshExpiresIn());
        assertEquals("11111111-1111-1111-1111-111111111111", tokens.tenantId());
        assertEquals("22222222-2222-2222-2222-222222222222", tokens.organizationId());
        assertEquals("33333333-3333-3333-3333-333333333333", tokens.userId());
    }

    @Test
    void refuseUneDemandeIncompleteSansAppelerLeKernel() {
        FakeKernel kernel = new FakeKernel();
        SsoService sso = service(kernel.client(HttpStatus.OK, "{}"), "accounting-backend", "s3cret");

        SsoService.SsoException error = assertThrows(SsoService.SsoException.class,
                () -> sso.exchange("le-code", " ", "v".repeat(43)).block());

        assertEquals(400, error.status());
        assertEquals("invalid_request", error.error());
        assertNull(kernel.request.get());
    }

    @Test
    void unCodeExpireOuDejaUtiliseDonneUne400() {
        WebClient client = new FakeKernel().client(HttpStatus.BAD_REQUEST,
                "{\"error\":\"invalid_grant\",\"error_description\":\"Invalid, expired or already used authorization code.\"}");

        SsoService.SsoException error = assertThrows(SsoService.SsoException.class,
                () -> service(client, "accounting-backend", "s3cret")
                        .exchange("vieux-code", "https://accounting.yowyob.com/auth/callback", "v".repeat(43))
                        .block());

        assertEquals(400, error.status());
        assertEquals("invalid_grant", error.error());
    }

    @Test
    void unClientRefuseEstUneErreurDeConfigurationServeur() {
        WebClient client = new FakeKernel().client(HttpStatus.UNAUTHORIZED,
                "{\"error\":\"invalid_client\",\"error_description\":\"Invalid client application credentials.\"}");

        SsoService.SsoException error = assertThrows(SsoService.SsoException.class,
                () -> service(client, "accounting-backend", "mauvais")
                        .exchange("le-code", "https://accounting.yowyob.com/auth/callback", "v".repeat(43))
                        .block());

        assertEquals(502, error.status());
        assertEquals("invalid_client", error.error());
    }

    @Test
    void sansSecretConfigureLEchangeEstRefuse() {
        FakeKernel kernel = new FakeKernel();
        SsoService.SsoException error = assertThrows(SsoService.SsoException.class,
                () -> service(kernel.client(HttpStatus.OK, "{}"), "accounting-backend", "")
                        .exchange("le-code", "https://accounting.yowyob.com/auth/callback", "v".repeat(43))
                        .block());

        assertEquals("sso_not_configured", error.error());
        assertNull(kernel.request.get());
    }

    @Test
    void sansAdresseFixeeLePortailEstLuDansLaDecouverteDuKernel() {
        FakeKernel kernel = new FakeKernel();
        SsoService service = new SsoService(kernel.client(HttpStatus.OK, """
                {"issuer":"kernel-core","authorization_endpoint":"https://auth-dev.yowyob.com/authorize",
                 "token_endpoint":"https://kernel-core-dev.yowyob.com/oauth2/token"}"""),
                KERNEL, "accounting-backend-9b602123", "s3cret", "", 5000);

        SsoService.SsoConfig config = service.config().block();

        assertEquals("https://auth-dev.yowyob.com/authorize", config.authorizationEndpoint());
        assertEquals("accounting-backend-9b602123", config.clientId());
        assertEquals(HttpMethod.GET, kernel.request.get().method());
        assertEquals("http://kernel:8080/.well-known/openid-configuration", kernel.request.get().url().toString());
    }

    @Test
    void ladresseDecouverteEstMiseEnCache() {
        FakeKernel kernel = new FakeKernel();
        SsoService service = new SsoService(kernel.client(HttpStatus.OK,
                "{\"authorization_endpoint\":\"https://auth-dev.yowyob.com/authorize\"}"),
                KERNEL, "accounting-backend", "s3cret", "", 5000);

        service.config().block();
        kernel.request.set(null);
        service.config().block();

        assertNull(kernel.request.get(), "le Kernel ne doit pas être rappelé avant l'expiration du cache");
    }

    @Test
    void uneAdresseFixeeDansLaConfigurationPasseAvantLaDecouverte() {
        FakeKernel kernel = new FakeKernel();
        SsoService service = new SsoService(kernel.client(HttpStatus.OK, "{}"),
                KERNEL, "accounting-backend", "s3cret", "https://auth.yowyob.com/authorize", 5000);

        assertEquals("https://auth.yowyob.com/authorize", service.config().block().authorizationEndpoint());
        assertNull(kernel.request.get(), "aucune découverte quand l'adresse est fixée");
    }

    @Test
    void sansDecouverteUtilisableLaConfigurationEstRefusee() {
        for (String reponse : new String[]{"{}", "{\"authorization_endpoint\":\"javascript:alert(1)\"}"}) {
            SsoService service = new SsoService(new FakeKernel().client(HttpStatus.OK, reponse), KERNEL,
                    "accounting-backend", "s3cret", "", 5000);
            SsoService.SsoException error = assertThrows(SsoService.SsoException.class, () -> service.config().block());
            assertEquals("sso_not_configured", error.error());
            assertEquals(503, error.status());
        }
        SsoService injoignable = new SsoService(new FakeKernel().client(HttpStatus.BAD_GATEWAY, "{}"), KERNEL,
                "accounting-backend", "s3cret", "", 5000);
        assertEquals(503, assertThrows(SsoService.SsoException.class, () -> injoignable.config().block()).status());
    }

    @Test
    void sansIdentifiantClientLaConfigurationEstRefusee() {
        SsoService service = new SsoService(new FakeKernel().client(HttpStatus.OK, "{}"), KERNEL,
                "", "s3cret", "https://auth.yowyob.com/authorize", 5000);
        assertEquals("sso_not_configured",
                assertThrows(SsoService.SsoException.class, () -> service.config().block()).error());
    }

    @Test
    void laConfigurationPubliqueNeContientPasLeSecret() {
        SsoService.SsoConfig config = service(new FakeKernel().client(HttpStatus.OK, "{}"),
                "accounting-backend", "s3cret").config().block();

        assertEquals("https://auth.yowyob.com/authorize", config.authorizationEndpoint());
        assertEquals("accounting-backend", config.clientId());
        assertEquals("ACCOUNTING", config.serviceCode());
        assertTrue(!config.toString().contains("s3cret"));
    }
}
