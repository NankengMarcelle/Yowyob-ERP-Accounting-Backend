package com.yowyob.erp.accounting.infrastructure.notification;

import com.yowyob.erp.accounting.domain.model.Notification;
import lombok.extern.slf4j.Slf4j;
import org.springframework.http.codec.ServerSentEvent;
import org.springframework.stereotype.Service;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Sinks;

import java.util.Map;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Manages SSE streams per tenant organization.
 * When a new notification is created, it is pushed to all connected clients of that tenant.
 */
@Service
@Slf4j
public class SseNotificationBroker {

    /** Un espace ouvert : l'organisation entière ({@code agence} vide) ou l'une de ses agences. */
    private record Espace(UUID organisation, UUID agence) {
    }

    // One Sink per space. Multicast = multiple subscribers (multiple browser tabs)
    private final Map<Espace, Sinks.Many<ServerSentEvent<Notification>>> sinks = new ConcurrentHashMap<>();

    /** SSE stream of an organization ({@code agence} null: everything) or of one of its agencies. */
    public Flux<ServerSentEvent<Notification>> stream(UUID organisation, UUID agence) {
        Espace espace = new Espace(organisation, agence);
        return sinks.computeIfAbsent(espace, e -> Sinks.many().multicast().onBackpressureBuffer(64, false))
                .asFlux()
                .doOnCancel(() -> log.debug("SSE client disconnected for {}", espace))
                .doOnTerminate(() -> log.debug("SSE stream terminated for {}", espace));
    }

    /** Emits to the organization's recap, and to the agency concerned when there is one. */
    public void emit(UUID organisation, UUID agence, Notification notification) {
        emettre(new Espace(organisation, null), notification);
        if (agence != null) {
            emettre(new Espace(organisation, agence), notification);
        }
    }

    private void emettre(Espace espace, Notification notification) {
        Sinks.Many<ServerSentEvent<Notification>> sink = sinks.get(espace);
        if (sink == null) {
            return;
        }
        Sinks.EmitResult result = sink.tryEmitNext(ServerSentEvent.<Notification>builder()
                .id(notification.getId().toString())
                .event("notification")
                .data(notification)
                .build());
        if (result.isFailure()) {
            log.warn("Failed to emit SSE notification to {}: {}", espace, result);
        } else {
            log.debug("SSE notification emitted to {}: {}", espace, notification.getTitle());
        }
    }
}
