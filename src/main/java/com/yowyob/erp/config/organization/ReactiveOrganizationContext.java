package com.yowyob.erp.config.organization;

import com.yowyob.erp.accounting.domain.model.Organization;
import org.springframework.security.core.Authentication;
import org.springframework.security.core.context.ReactiveSecurityContextHolder;
import org.springframework.security.core.context.SecurityContext;
import reactor.core.publisher.Mono;
import reactor.util.context.Context;

import java.util.UUID;

/**
 * Reactive organization context to isolate data per organization in WebFlux.
 * Uses Reactor Context instead of ThreadLocal.
 */
public class ReactiveOrganizationContext {

    public static final String ORGANIZATION_ID_KEY = "organizationId";
    public static final String TENANT_ID_KEY = "tenantId";
    public static final String USER_ID_KEY = "userId";
    /** Agence de l'espace ouvert ; absente dans l'espace de l'organisation (récapitulatif). */
    public static final String AGENCY_ID_KEY = "agencyId";

    /** Agence de l'espace ouvert ; vide dans l'espace de l'organisation. */
    public static Mono<UUID> getAgencyId() {
        return Mono.deferContextual(ctx ->
                ctx.hasKey(AGENCY_ID_KEY) ? Mono.just(ctx.<UUID>get(AGENCY_ID_KEY)) : Mono.empty());
    }

    /** {@code true} si la requête se fait dans l'espace d'une agence. */
    public static Mono<Boolean> dansUneAgence() {
        return Mono.deferContextual(ctx -> Mono.just(ctx.hasKey(AGENCY_ID_KEY)));
    }

    /**
     * Gets the tenant ID from the Reactor Context.
     *
     * <p>Tenant and organization are distinct concepts (aligned with the kernel):
     * the tenant identifies the platform customer (JWT {@code tid} / {@code X-Tenant-Id}),
     * while the organization identifies the business unit within that tenant
     * ({@code X-Organization-Id}). Returns empty when no tenant is bound to the context.
     */
    public static Mono<UUID> getTenantId() {
        return Mono.deferContextual(ctx ->
                ctx.hasKey(TENANT_ID_KEY) ? Mono.just(ctx.get(TENANT_ID_KEY)) : Mono.empty());
    }

    /**
     * Gets the organization ID from the Reactor Context.
     */
    public static Mono<UUID> getOrganizationId() {
        return Mono.deferContextual(ctx -> {
            if (ctx.hasKey(ORGANIZATION_ID_KEY)) {
                return Mono.just(ctx.get(ORGANIZATION_ID_KEY));
            }
            // Fallback for hybrid Servlet/Reactive environments
            UUID threadLocalOrganizationId = OrganizationContext.getCurrentOrganization();
            if (threadLocalOrganizationId != null) {
                return Mono.just(threadLocalOrganizationId);
            }
            System.err.println("CRITICAL: Organization ID not found in Context or ThreadLocal!");
            return Mono.empty();
        });
    }

    /**
     * Gets the current organization as an Organization entity instance.
     */
    public static Mono<Organization> getCurrentOrganization() {
        return getOrganizationId().map(Organization::new);
    }

    public static Mono<Organization> getCurrentOrganizationAsOrganization() {
        return getCurrentOrganization();
    }

    /**
     * Gets the current user from the Reactor Context.
     */
    public static Mono<String> getCurrentUser() {
        return Mono.deferContextual(ctx -> {
            if (ctx.hasKey(USER_ID_KEY)) {
                return Mono.just(ctx.get(USER_ID_KEY));
            }
            return ReactiveSecurityContextHolder.getContext()
                    .map(SecurityContext::getAuthentication)
                    .filter(auth -> auth != null && auth.isAuthenticated())
                    .map(Authentication::getName)
                    .switchIfEmpty(Mono.just("system"));
        });
    }

    /**
     * Creates a Reactor Context with the given organization ID.
     */
    public static Context withOrganizationId(UUID organizationId) {
        return Context.of(ORGANIZATION_ID_KEY, organizationId);
    }

    /**
     * Creates a Reactor Context with the given organization ID and user.
     */
    public static Context withOrganizationAndUser(UUID organizationId, String user) {
        return Context.of(ORGANIZATION_ID_KEY, organizationId, USER_ID_KEY, user);
    }

    /**
     * Captures the current organization and user from the ThreadLocal context
     * (OrganizationContext)
     * and returns a Reactor Context.
     */
    public static Context captureFromThreadLocal() {
        UUID organizationId = OrganizationContext.getCurrentOrganization();
        String user = OrganizationContext.getCurrentUser();

        Context ctx = Context.empty();
        if (organizationId != null) {
            ctx = ctx.put(ORGANIZATION_ID_KEY, organizationId);
        }
        if (user != null) {
            ctx = ctx.put(USER_ID_KEY, user);
        }
        return ctx;
    }
}
