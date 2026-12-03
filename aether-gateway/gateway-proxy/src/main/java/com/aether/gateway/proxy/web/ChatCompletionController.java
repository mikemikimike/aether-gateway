package com.aether.gateway.proxy.web;

import com.aether.gateway.core.domain.ApiKeyContext;
import com.aether.gateway.core.domain.AttributedStream;
import com.aether.gateway.core.domain.CacheDecision;
import com.aether.gateway.core.domain.CacheMatching;
import com.aether.gateway.core.domain.CacheThresholdGate;
import com.aether.gateway.core.domain.ChatCompletionChoice;
import com.aether.gateway.core.domain.ChatCompletionRequest;
import com.aether.gateway.core.domain.ChatCompletionResponse;
import com.aether.gateway.core.domain.ChatMessage;
import com.aether.gateway.core.domain.CostCalculator;
import com.aether.gateway.core.domain.ModelPricing;
import com.aether.gateway.core.domain.PromptNotFoundException;
import com.aether.gateway.core.domain.PromptReference;
import com.aether.gateway.core.domain.PromptTemplateRenderer;
import com.aether.gateway.core.domain.PromptVariableValidationException;
import com.aether.gateway.core.domain.PromptVersion;
import com.aether.gateway.core.domain.ChainMember;
import com.aether.gateway.core.domain.ProviderResponse;
import com.aether.gateway.core.domain.ProviderStreamException;
import com.aether.gateway.core.domain.QuotaDecision;
import com.aether.gateway.core.domain.RequestLogEntry;
import com.aether.gateway.core.domain.RequestMetrics;
import com.aether.gateway.core.domain.RouteCacheConfig;
import com.aether.gateway.core.domain.RouteConfig;
import com.aether.gateway.core.domain.SessionId;
import com.aether.gateway.core.domain.SessionTotals;
import com.aether.gateway.core.domain.StreamAttribution;
import com.aether.gateway.core.domain.TokenEstimator;
import com.aether.gateway.core.domain.ToolsNotSupportedException;
import com.aether.gateway.core.domain.Usage;
import com.aether.gateway.core.domain.pii.PiiPolicy;
import com.aether.gateway.core.domain.pii.PiiScreening;
import com.aether.gateway.core.domain.pii.PiiShield;
import com.aether.gateway.core.domain.pii.PiiVault;
import com.aether.gateway.core.port.ApiKeyLookupPort;
import com.aether.gateway.core.port.CachePort;
import com.aether.gateway.core.port.ChatCompletionUseCase;
import com.aether.gateway.core.port.ChatStreamUseCase;
import com.aether.gateway.core.port.CostModelPort;
import com.aether.gateway.core.port.IpRateLimitPort;
import com.aether.gateway.core.port.MetricsPort;
import com.aether.gateway.core.port.GenAiTelemetryPort;
import com.aether.gateway.core.domain.GenAiOperation;
import com.aether.gateway.core.port.PiiPolicyLookupPort;
import com.aether.gateway.core.port.PromptRegistryPort;
import com.aether.gateway.core.port.QuotaPort;
import com.aether.gateway.core.port.RequestLogPort;
import com.aether.gateway.router.routing.RoutingSource;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.http.codec.ServerSentEvent;
import org.springframework.http.server.reactive.ServerHttpRequest;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestHeader;
import org.springframework.web.bind.annotation.RestController;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import reactor.adapter.JdkFlowAdapter;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import reactor.core.scheduler.Scheduler;

import java.math.BigDecimal;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.Flow;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;

/**
 * ADR-002 addendum: the non-streaming path is business-logic-simple
 * (blocking JDBC/HTTP/Redis calls under the hood, from Phase 05
 * onward), but still runs on the single WebFlux/Netty server. Blocking
 * use-case, quota, and cache calls are dispatched onto a virtual-thread
 * scheduler so they never block an event-loop thread. The streaming
 * path (Phase 04/M1) stays on native Flux end to end so client-disconnect
 * cancellation propagates all the way to the upstream provider call
 * automatically (F1.4).
 *
 * <p>Both branches return {@code Mono<ResponseEntity<Object>>}: for the
 * non-streaming branch the body is a plain DTO, for the streaming branch
 * the body is a {@code Flux<ServerSentEvent<String>>}, resolved by
 * Spring's {@code ResponseEntityResultHandler} at the actual runtime
 * type. (An earlier attempt using {@code Mono<ServerResponse>} on this
 * {@code @RestController} failed: WebFlux's default result-handler chain
 * does not register a handler for that combination without a
 * RouterFunction bean present, and falls through to view resolution,
 * throwing "Could not resolve view with name ...". ResponseEntity is the
 * well-supported path for annotated controllers.)
 */
@RestController
public class ChatCompletionController {

    private static final Logger log = LoggerFactory.getLogger(ChatCompletionController.class);
    private static final String QUOTA_REMAINING_HEADER = "X-Aether-Quota-Remaining";
    private static final String CACHE_HEADER = "X-Aether-Cache";
    private static final String SIMILARITY_HEADER = "X-Aether-Similarity";
    private static final String PROVIDER_HEADER = "X-Aether-Provider";
    private static final String ATTEMPTS_HEADER = "X-Aether-Attempts";
    private static final String FAILOVER_CHAIN_HEADER = "X-Aether-Failover-Chain";
    private static final String COST_HEADER = "X-Aether-Cost-USD";
    private static final String PROVIDER_CACHE_READ_HEADER = "X-Aether-Provider-Cache-Read-Tokens";
    private static final String PROVIDER_CACHE_WRITE_HEADER = "X-Aether-Provider-Cache-Write-Tokens";
    private static final String SESSION_COST_HEADER = "X-Aether-Session-Cost-USD";
    private static final StreamAttribution UNATTRIBUTED_STREAM = new StreamAttribution(null, 1, List.of());
    private static final String ANONYMOUS_NAMESPACE = "anonymous";
    // Phase 08 (M5): request_log.api_key_id is NOT NULL; this is the
    // well-known, disabled placeholder row seeded by
    // db/migrations/V5__anonymous_api_key.sql for exactly this purpose.
    private static final UUID ANONYMOUS_API_KEY_ID = UUID.fromString("00000000-0000-0000-0000-000000000000");
    private static final Duration STREAM_REPLAY_WORD_DELAY = Duration.ofMillis(25);

    private final ChatCompletionUseCase chatCompletionUseCase;
    private final ChatStreamUseCase chatStreamUseCase;
    private final ApiKeyLookupPort apiKeyLookupPort;
    private final QuotaPort quotaPort;
    private final IpRateLimitPort ipRateLimitPort;
    private final TokenEstimator tokenEstimator;
    private final CachePort cachePort;
    private final RoutingSource routingSource;
    private final MetricsPort metricsPort;
    private final RequestLogPort requestLogPort;
    private final CostModelPort costModelPort;
    private final PromptRegistryPort promptRegistryPort;
    private final PiiPolicyLookupPort piiPolicyLookupPort;
    private final ChatCompletionDtoMapper mapper;
    private final Scheduler virtualThreadScheduler;
    private final boolean allowAnonymous;
    private final double defaultCacheThreshold;
    private final SessionGate sessionGate;
    private final GenAiTelemetryPort genAiTelemetry;

    public ChatCompletionController(
            ChatCompletionUseCase chatCompletionUseCase,
            ChatStreamUseCase chatStreamUseCase,
            ApiKeyLookupPort apiKeyLookupPort,
            QuotaPort quotaPort,
            IpRateLimitPort ipRateLimitPort,
            TokenEstimator tokenEstimator,
            CachePort cachePort,
            RoutingSource routingSource,
            MetricsPort metricsPort,
            RequestLogPort requestLogPort,
            CostModelPort costModelPort,
            PromptRegistryPort promptRegistryPort,
            PiiPolicyLookupPort piiPolicyLookupPort,
            ChatCompletionDtoMapper mapper,
            Scheduler virtualThreadScheduler,
            boolean allowAnonymous,
            double defaultCacheThreshold,
            SessionGate sessionGate) {
        this(chatCompletionUseCase, chatStreamUseCase, apiKeyLookupPort, quotaPort, ipRateLimitPort, tokenEstimator,
                cachePort, routingSource, metricsPort, requestLogPort, costModelPort, promptRegistryPort, piiPolicyLookupPort, mapper,
                virtualThreadScheduler, allowAnonymous, defaultCacheThreshold, sessionGate, GenAiTelemetryPort.NOOP);
    }

    @org.springframework.beans.factory.annotation.Autowired
    public ChatCompletionController(
            ChatCompletionUseCase chatCompletionUseCase,
            ChatStreamUseCase chatStreamUseCase,
            ApiKeyLookupPort apiKeyLookupPort,
            QuotaPort quotaPort,
            IpRateLimitPort ipRateLimitPort,
            TokenEstimator tokenEstimator,
            CachePort cachePort,
            RoutingSource routingSource,
            MetricsPort metricsPort,
            RequestLogPort requestLogPort,
            CostModelPort costModelPort,
            PromptRegistryPort promptRegistryPort,
            PiiPolicyLookupPort piiPolicyLookupPort,
            ChatCompletionDtoMapper mapper,
            Scheduler virtualThreadScheduler,
            @Value("${aether.security.allow-anonymous:false}") boolean allowAnonymous,
            @Value("${aether.cache.default-threshold:0.94}") double defaultCacheThreshold,
            SessionGate sessionGate,
            GenAiTelemetryPort genAiTelemetry) {
        this.genAiTelemetry = genAiTelemetry;
        this.chatCompletionUseCase = chatCompletionUseCase;
        this.chatStreamUseCase = chatStreamUseCase;
        this.apiKeyLookupPort = apiKeyLookupPort;
        this.quotaPort = quotaPort;
        this.ipRateLimitPort = ipRateLimitPort;
        this.tokenEstimator = tokenEstimator;
        this.cachePort = cachePort;
        this.routingSource = routingSource;
        this.metricsPort = metricsPort;
        this.requestLogPort = requestLogPort;
        this.costModelPort = costModelPort;
        this.promptRegistryPort = promptRegistryPort;
        this.piiPolicyLookupPort = piiPolicyLookupPort;
        this.mapper = mapper;
        this.virtualThreadScheduler = virtualThreadScheduler;
        this.allowAnonymous = allowAnonymous;
        this.defaultCacheThreshold = defaultCacheThreshold;
        this.sessionGate = sessionGate;
    }

    /**
     * F5: quota enforcement only applies to requests that present a
     * recognized API key. Mandatory authentication on every request is
     * F9 (security hardening), not in this phase's scope; a request with
     * no {@code Authorization} header is treated as unmetered rather
     * than rejected, and cached under a shared "anonymous" namespace
     * (F4.4's isolation guarantee is about never crossing *distinct*
     * tenants, which an unauthenticated caller isn't one of).
     */
    @PostMapping(value = "/v1/chat/completions")
    public Mono<ResponseEntity<Object>> complete(
            @RequestHeader(value = "Authorization", required = false) String authorization,
            @RequestHeader(value = "X-Aether-No-Cache", required = false) String noCacheHeader,
            @RequestHeader(value = "X-Aether-Cache-Threshold", required = false) String thresholdHeader,
            @RequestHeader(value = "X-Aether-Prompt", required = false) String promptReferenceHeader,
            @RequestHeader(value = "X-Aether-Session-Id", required = false) String sessionIdHeader,
            @RequestBody ChatCompletionRequestDto requestDto,
            ServerHttpRequest httpRequest) {
        String clientIp = clientIp(httpRequest);
        boolean noCachePresent = noCacheHeader != null;
        long requestStartNanos = System.nanoTime();
        // F7.2/F7.4: captured here (not threaded through every downstream
        // method signature) and read once at the very end to attach
        // X-Aether-Prompt-Version - the header is the exit criterion's
        // observable proof that a rollback took effect on the very next
        // request, no gateway restart. A fresh AtomicReference per call,
        // so no cross-request state leaks between concurrent requests.
        java.util.concurrent.atomic.AtomicReference<PromptVersion> resolvedPromptVersion = new java.util.concurrent.atomic.AtomicReference<>();
        return Mono.fromCallable(() -> resolveMessages(promptReferenceHeader, requestDto, resolvedPromptVersion))
                .subscribeOn(virtualThreadScheduler)
                .flatMap(effectiveDto -> {
                    ChatCompletionRequest domainRequest = mapper.toDomain(effectiveDto);
                    Optional<SessionId> sessionId = parseSessionId(sessionIdHeader);
                    // Validated before any quota is reserved, so a rejected
                    // header never leaves a reservation behind.
                    RouteCacheConfig routeCache = routeCacheFor(domainRequest);
                    CacheMatching cacheMatching = CacheMatching.forRoute(
                            routeCache, CacheThresholdGate.effectiveThreshold(routeCache, defaultCacheThreshold, thresholdHeader));
                    return Mono.fromCallable(() -> checkQuota(authorization, clientIp, domainRequest, sessionId))
                            .subscribeOn(virtualThreadScheduler)
                            .flatMap(quotaOutcome -> Mono
                                    .fromCallable(() -> screenForPii(quotaOutcome, domainRequest))
                                    .subscribeOn(virtualThreadScheduler)
                                    .flatMap(screening -> switch (screening) {
                                        case PiiScreening.Blocked<ChatCompletionRequest> blocked ->
                                                Mono.just(piiBlockedResponse(quotaOutcome, blocked, domainRequest, requestStartNanos));
                                        case PiiScreening.Passed<ChatCompletionRequest> passed -> Mono
                                                .fromCallable(() -> checkCache(quotaOutcome, passed.request(), noCachePresent, routeCache, cacheMatching))
                                                .subscribeOn(virtualThreadScheduler)
                                                .flatMap(cacheLookup -> dispatch(quotaOutcome, passed.request(), cacheLookup, requestStartNanos, passed.vault()));
                                    }));
                })
                .map(response -> attachPromptVersionHeader(response, resolvedPromptVersion.get()))
                .onErrorResume(InvalidSessionIdException.class,
                        e -> Mono.just(promptErrorResponse(HttpStatus.BAD_REQUEST, "invalid_session_id", e.getMessage())))
                .onErrorResume(PromptNotFoundException.class,
                        e -> Mono.just(promptErrorResponse(HttpStatus.NOT_FOUND, "prompt_not_found", e.getMessage())))
                .onErrorResume(ToolsNotSupportedException.class,
                        e -> Mono.just(promptErrorResponse(HttpStatus.BAD_REQUEST, ToolsNotSupportedException.ERROR_CODE, e.getMessage())))
                .onErrorResume(PromptVariableValidationException.class,
                        e -> Mono.just(promptErrorResponse(HttpStatus.BAD_REQUEST, "prompt_variable_validation_failed", e.getMessage())))
                // F9.4 and pre-existing ChatCompletionRequest validation
                // (blank model, empty messages): previously fell through
                // unmapped to a generic 500 - this is where the domain's
                // IllegalArgumentException actually needed to surface as
                // a client error all along.
                .onErrorResume(IllegalArgumentException.class,
                        e -> Mono.just(promptErrorResponse(HttpStatus.BAD_REQUEST, "invalid_request", e.getMessage())));
    }

    private static final class InvalidSessionIdException extends RuntimeException {
        InvalidSessionIdException(String message) {
            super(message);
        }
    }

    private static Optional<SessionId> parseSessionId(String header) {
        try {
            return SessionId.fromHeader(header);
        } catch (IllegalArgumentException e) {
            throw new InvalidSessionIdException(e.getMessage());
        }
    }

    private ResponseEntity<Object> attachPromptVersionHeader(ResponseEntity<Object> response, PromptVersion version) {
        if (version == null) {
            return response;
        }
        return ResponseEntity.status(response.getStatusCode())
                .headers(response.getHeaders())
                .header("X-Aether-Prompt-Version", String.valueOf(version.version()))
                .body(response.getBody());
    }

    /**
     * F7.2: when {@code X-Aether-Prompt} is present, resolves and
     * renders the referenced prompt version (F7.6's strict variable
     * validation applies here) and returns a DTO with {@code messages}
     * replaced by the rendered result; the request's own {@code
     * messages} field, if any, is ignored in that case. Absent the
     * header, the DTO passes through unchanged - fully backward
     * compatible with raw-message requests.
     */
    private ChatCompletionRequestDto resolveMessages(
            String promptReferenceHeader, ChatCompletionRequestDto requestDto, java.util.concurrent.atomic.AtomicReference<PromptVersion> resolvedPromptVersion) {
        if (promptReferenceHeader == null) {
            return requestDto;
        }
        PromptReference reference = PromptReference.parse(promptReferenceHeader);
        PromptVersion version = reference.version()
                .map(v -> promptRegistryPort.findByNameAndVersion(reference.promptName(), v))
                .orElseGet(() -> promptRegistryPort.findByNameAndAlias(reference.promptName(), reference.alias().orElseThrow()))
                .orElseThrow(() -> new PromptNotFoundException(promptReferenceHeader));
        resolvedPromptVersion.set(version);

        Map<String, String> variables = requestDto.variables() != null ? requestDto.variables() : Map.of();
        List<ChatMessage> rendered = PromptTemplateRenderer.render(version.template(), version.variables(), variables);
        List<ChatMessageDto> renderedMessages = rendered.stream()
                .map(m -> new ChatMessageDto(m.role(), m.content()))
                .toList();
        return new ChatCompletionRequestDto(
                requestDto.model(), renderedMessages, requestDto.stream(), requestDto.temperature(), requestDto.tools(), requestDto.variables(),
                requestDto.toolChoice(), requestDto.thinking(), requestDto.reasoningEffort());
    }

    private ResponseEntity<Object> promptErrorResponse(HttpStatus status, String errorCode, String message) {
        var body = new ErrorEnvelopeDto(
                "https://aether.dev/problems/" + errorCode, errorCode, status.value(), message, "/v1/chat/completions");
        return ResponseEntity.status(status).body((Object) body);
    }

    private sealed interface QuotaOutcome {
        record Unmetered(SessionGate.Check session) implements QuotaOutcome {
        }

        record Proceed(ApiKeyContext key, QuotaDecision.Allowed allowed, long estimatedTokens, SessionGate.Check session) implements QuotaOutcome {
        }

        record Rejected(QuotaDecision.Rejected rejected, SessionGate.Check session) implements QuotaOutcome {
        }

        /** F9.5: the anonymous path only - a real API key is already covered by {@link Rejected}'s per-key quota. */
        record SessionRejected(ApiKeyContext key, SessionGate.Check.Rejected rejection) implements QuotaOutcome {
        }

        record IpRateLimited() implements QuotaOutcome {
        }

        /** No usable API key, and this deployment does not serve anonymous traffic. */
        record Unauthenticated() implements QuotaOutcome {
        }
    }

    private record CacheLookup(String namespace, CacheDecision decision, RouteCacheConfig routeCache, CacheMatching matching) {
    }

    /**
     * F9.5: extracted only from the connection's own remote address, not
     * an {@code X-Forwarded-For}-style header - this service has no
     * documented trusted-reverse-proxy configuration, and honouring a
     * client-controlled header here would make the limit trivially
     * bypassable by whoever it's meant to constrain.
     */
    private String clientIp(ServerHttpRequest request) {
        var remoteAddress = request.getRemoteAddress();
        return remoteAddress != null && remoteAddress.getAddress() != null
                ? remoteAddress.getAddress().getHostAddress() : "unknown";
    }

    private QuotaOutcome checkQuota(String authorization, String clientIp, ChatCompletionRequest domainRequest, Optional<SessionId> sessionId) {
        if (authorization == null || authorization.isBlank()) {
            return anonymousOutcome(clientIp, sessionId);
        }
        String rawKey = authorization.startsWith("Bearer ") ? authorization.substring(7) : authorization;
        ApiKeyContext key = apiKeyLookupPort.findByRawKey(rawKey).orElse(null);
        if (key == null) {
            return anonymousOutcome(clientIp, sessionId);
        }
        key.requireThinkingWithinCap(domainRequest.thinking());
        return checkQuotaForKey(key, domainRequest, sessionId);
    }

    /**
     * A request with no key, or one this gateway does not recognise, is
     * unmetered: no quota bounds it, no budget is charged, and its usage
     * is attributable to nobody. Serving it means proxying to whatever
     * real provider credentials the operator configured, so it is
     * refused unless the operator has explicitly opted in.
     *
     * <p>An unrecognised key is deliberately treated exactly like no key
     * at all: leaking "that key exists but is wrong" versus "that key
     * does not exist" would turn this endpoint into a key oracle.
     */
    private QuotaOutcome anonymousOutcome(String clientIp, Optional<SessionId> sessionId) {
        if (!allowAnonymous) {
            return new QuotaOutcome.Unauthenticated();
        }
        return ipRateLimitPort.tryConsume(clientIp) ? new QuotaOutcome.Unmetered(sessionGate.check(null, sessionId, List.of())) : new QuotaOutcome.IpRateLimited();
    }

    private QuotaOutcome checkQuotaForKey(ApiKeyContext key, ChatCompletionRequest domainRequest, Optional<SessionId> sessionId) {
        SessionGate.Check session = sessionGate.check(key.keyId(), sessionId, domainRequest.messages());
        if (session instanceof SessionGate.Check.Rejected rejection) {
            return new QuotaOutcome.SessionRejected(key, rejection);
        }
        long estimatedTokens = tokenEstimator.estimatePessimisticTotal(domainRequest);
        String requestId = UUID.randomUUID().toString();
        QuotaDecision decision = quotaPort.checkAndReserve(key, requestId, estimatedTokens);
        return switch (decision) {
            case QuotaDecision.Allowed allowed -> new QuotaOutcome.Proceed(key, allowed, estimatedTokens, session);
            case QuotaDecision.Rejected rejected -> new QuotaOutcome.Rejected(rejected, session);
        };
    }

    /** F4: skipped entirely (and the underlying quota reservation left untouched) when the quota check already rejected the request. */
    private CacheLookup checkCache(
            QuotaOutcome quotaOutcome, ChatCompletionRequest domainRequest, boolean noCachePresent,
            RouteCacheConfig routeCache, CacheMatching matching) {
        if (quotaOutcome instanceof QuotaOutcome.Rejected) {
            return new CacheLookup(ANONYMOUS_NAMESPACE, new CacheDecision.Bypass("quota_rejected"), RouteCacheConfig.DISABLED, matching);
        }
        if (quotaOutcome instanceof QuotaOutcome.SessionRejected) {
            return new CacheLookup(ANONYMOUS_NAMESPACE, new CacheDecision.Bypass("session_rejected"), RouteCacheConfig.DISABLED, matching);
        }
        if (quotaOutcome instanceof QuotaOutcome.IpRateLimited) {
            return new CacheLookup(ANONYMOUS_NAMESPACE, new CacheDecision.Bypass("ip_rate_limited"), RouteCacheConfig.DISABLED, matching);
        }
        if (quotaOutcome instanceof QuotaOutcome.Unauthenticated) {
            return new CacheLookup(ANONYMOUS_NAMESPACE, new CacheDecision.Bypass("unauthenticated"), RouteCacheConfig.DISABLED, matching);
        }
        String namespace = quotaOutcome instanceof QuotaOutcome.Proceed proceed ? proceed.key().keyId() : ANONYMOUS_NAMESPACE;
        if (!routeCache.enabled()) {
            return new CacheLookup(namespace, new CacheDecision.Bypass("route_cache_disabled"), routeCache, matching);
        }
        CacheDecision decision = cachePort.lookup(namespace, domainRequest, matching, noCachePresent);
        return new CacheLookup(namespace, decision, routeCache, matching);
    }

    private PiiScreening<ChatCompletionRequest> screenForPii(QuotaOutcome quotaOutcome, ChatCompletionRequest domainRequest) {
        if (!(quotaOutcome instanceof QuotaOutcome.Proceed proceed)) {
            return new PiiScreening.Passed<>(domainRequest, PiiVault.EMPTY, Map.of());
        }
        PiiPolicy policy = piiPolicyLookupPort.policyFor(proceed.key().keyId());
        PiiScreening<ChatCompletionRequest> screening = PiiShield.screen(domainRequest, policy);
        if (!screening.detections().isEmpty()) {
            metricsPort.recordPiiDetections(screening.detections(), policy.mode());
        }
        return screening;
    }

    private ResponseEntity<Object> piiBlockedResponse(
            QuotaOutcome quotaOutcome, PiiScreening.Blocked<ChatCompletionRequest> blocked, ChatCompletionRequest domainRequest, long requestStartNanos) {
        QuotaOutcome.Proceed proceed = (QuotaOutcome.Proceed) quotaOutcome;
        reconcileAndReleaseOnFailure(proceed.key(), proceed.allowed());
        long totalMs = elapsedMillis(requestStartNanos);
        recordObservability(proceed.session(), domainRequest, proceed.key(), null, "BYPASS", false, null,
                0, 0, totalMs, totalMs, 0, List.of(), "PII_BLOCKED", "pii_detected");
        var body = new ErrorEnvelopeDto(
                "https://aether.dev/problems/pii_detected", "pii_detected", HttpStatus.BAD_REQUEST.value(),
                PiiBlockMessage.of(blocked.detections()), "/v1/chat/completions");
        var builder = ResponseEntity.status(HttpStatus.BAD_REQUEST);
        quotaHeader(builder, proceed.allowed());
        return builder.body((Object) body);
    }

    private RouteCacheConfig routeCacheFor(ChatCompletionRequest domainRequest) {
        return routingSource.routeFor(domainRequest.model())
                .map(RouteConfig::cache)
                .orElse(RouteCacheConfig.DISABLED);
    }

    private Mono<ResponseEntity<Object>> dispatch(
            QuotaOutcome quotaOutcome, ChatCompletionRequest domainRequest, CacheLookup cacheLookup, long requestStartNanos, PiiVault vault) {
        if (quotaOutcome instanceof QuotaOutcome.Rejected rejected) {
            return Mono.just(quotaRejectedResponse(rejected.rejected(), rejected.session(), domainRequest, requestStartNanos));
        }
        if (quotaOutcome instanceof QuotaOutcome.SessionRejected rejected) {
            return Mono.just(sessionRejectedResponse(rejected, domainRequest, requestStartNanos));
        }
        if (quotaOutcome instanceof QuotaOutcome.IpRateLimited) {
            return Mono.just(ipRateLimitedResponse(domainRequest, requestStartNanos));
        }
        if (quotaOutcome instanceof QuotaOutcome.Unauthenticated) {
            return Mono.just(unauthenticatedResponse(domainRequest, requestStartNanos));
        }
        ApiKeyContext key = quotaOutcome instanceof QuotaOutcome.Proceed proceed ? proceed.key() : null;
        QuotaDecision.Allowed allowed = quotaOutcome instanceof QuotaOutcome.Proceed proceed ? proceed.allowed() : null;
        long estimatedTokens = quotaOutcome instanceof QuotaOutcome.Proceed proceed ? proceed.estimatedTokens() : 0;
        SessionGate.Check session = switch (quotaOutcome) {
            case QuotaOutcome.Proceed proceed -> proceed.session();
            case QuotaOutcome.Unmetered unmetered -> unmetered.session();
            default -> new SessionGate.Check.NoSession();
        };

        if (cacheLookup.decision() instanceof CacheDecision.ExactHit hit) {
            return cacheHitResponse(session, hit.responseBodyJson(), null, key, allowed, domainRequest, cacheLookup, requestStartNanos, vault);
        }
        if (cacheLookup.decision() instanceof CacheDecision.SemanticHit hit) {
            return cacheHitResponse(session, hit.responseBodyJson(), hit.similarity(), key, allowed, domainRequest, cacheLookup, requestStartNanos, vault);
        }
        // Miss or Bypass: no cached response available, dispatch to the provider normally.
        return domainRequest.stream()
                ? streamingResponse(session, domainRequest, key, allowed, estimatedTokens, cacheLookup, requestStartNanos, vault)
                : nonStreamingResponse(session, domainRequest, key, allowed, cacheLookup, requestStartNanos, vault);
    }

    private ResponseEntity<Object> sessionRejectedResponse(
            QuotaOutcome.SessionRejected rejected, ChatCompletionRequest domainRequest, long requestStartNanos) {
        String errorCode = rejected.rejection().reason().errorCode();
        var body = new ErrorEnvelopeDto(
                "https://aether.dev/problems/" + errorCode,
                errorCode,
                HttpStatus.TOO_MANY_REQUESTS.value(),
                "Session rejected: " + errorCode,
                "/v1/chat/completions");
        long totalMs = elapsedMillis(requestStartNanos);
        recordObservability(rejected.rejection(), domainRequest, rejected.key(), null, "BYPASS", false, null,
                0, 0, totalMs, totalMs, 0, List.of(), "SESSION_REJECTED", errorCode);
        return ResponseEntity.status(HttpStatus.TOO_MANY_REQUESTS).body((Object) body);
    }

    private ResponseEntity<Object> quotaRejectedResponse(
            QuotaDecision.Rejected rejected, SessionGate.Check session, ChatCompletionRequest domainRequest, long requestStartNanos) {
        var body = new ErrorEnvelopeDto(
                "https://aether.dev/problems/quota_exceeded",
                rejected.reason(),
                HttpStatus.TOO_MANY_REQUESTS.value(),
                "Quota exceeded: " + rejected.reason(),
                "/v1/chat/completions");
        long totalMs = elapsedMillis(requestStartNanos);
        recordObservability(session, domainRequest, null, null, "BYPASS", false, null,
                0, 0, totalMs, totalMs, 0, List.of(), "QUOTA_EXCEEDED", rejected.reason());
        return ResponseEntity.status(HttpStatus.TOO_MANY_REQUESTS)
                .header(QUOTA_REMAINING_HEADER, String.valueOf(rejected.remainingMonthlyTokens()))
                .body((Object) body);
    }

    /** F9.5: the anonymous per-IP limit was exceeded - no API key involved at all, so none of {@link #quotaRejectedResponse}'s per-key fields apply. */
    private ResponseEntity<Object> ipRateLimitedResponse(ChatCompletionRequest domainRequest, long requestStartNanos) {
        var body = new ErrorEnvelopeDto(
                "https://aether.dev/problems/ip_rate_limited",
                "ip_rate_limited",
                HttpStatus.TOO_MANY_REQUESTS.value(),
                "Too many unauthenticated requests from this address",
                "/v1/chat/completions");
        long totalMs = elapsedMillis(requestStartNanos);
        recordObservability(new SessionGate.Check.NoSession(), domainRequest, null, null, "BYPASS", false, null,
                0, 0, totalMs, totalMs, 0, List.of(), "IP_RATE_LIMITED", "ip_rate_limited");
        return ResponseEntity.status(HttpStatus.TOO_MANY_REQUESTS).body((Object) body);
    }

    /**
     * No usable API key on a gateway that does not serve anonymous
     * traffic. Logged like any other refusal so operators can see
     * unauthenticated attempts building up rather than having them
     * vanish before the request log.
     */
    private ResponseEntity<Object> unauthenticatedResponse(ChatCompletionRequest domainRequest, long requestStartNanos) {
        var body = new ErrorEnvelopeDto(
                "https://aether.dev/problems/unauthenticated",
                "unauthenticated",
                HttpStatus.UNAUTHORIZED.value(),
                "A valid API key is required. Send it as 'Authorization: Bearer <key>'.",
                "/v1/chat/completions");
        long totalMs = elapsedMillis(requestStartNanos);
        recordObservability(new SessionGate.Check.NoSession(), domainRequest, null, null, "BYPASS", false, null,
                0, 0, totalMs, totalMs, 0, List.of(), "UNAUTHENTICATED", "unauthenticated");
        return ResponseEntity.status(HttpStatus.UNAUTHORIZED)
                .header("WWW-Authenticate", "Bearer realm=\"aether-gateway\"")
                .body((Object) body);
    }

    // ---- Cache hits: F4.8 replay for streaming requests, direct body otherwise ----

    private Mono<ResponseEntity<Object>> cacheHitResponse(
            SessionGate.Check session, String responseBodyJson, Double similarity, ApiKeyContext key, QuotaDecision.Allowed allowed,
            ChatCompletionRequest domainRequest, CacheLookup cacheLookup, long requestStartNanos, PiiVault vault) {
        boolean streaming = domainRequest.stream();
        // F4: a cache hit consumed no real provider tokens; reconcile the
        // reservation down to 0 so the cost saving is real, not just
        // avoided latency.
        if (key != null && allowed != null) {
            quotaPort.reconcile(key.keyId(), allowed.requestId(), 0);
            quotaPort.releaseConcurrencySlot(key.keyId(), allowed.requestId());
        }
        ChatCompletionResponseDto dto = PiiResponseRestorer.restore(mapper.responseFromJson(responseBodyJson), vault);
        String cacheHeaderValue = similarity != null ? "SEMANTIC_HIT" : "EXACT_HIT";
        long inputTokens = dto.usage() != null ? dto.usage().promptTokens() : 0;
        long outputTokens = dto.usage() != null ? dto.usage().completionTokens() : 0;
        long totalMs = elapsedMillis(requestStartNanos);
        CostOutcome cost = recordObservability(
                session, domainRequest, key, null, cacheHeaderValue, true, similarity,
                inputTokens, outputTokens, totalMs, totalMs, 1, List.of(),
                "OK", null);

        if (!streaming) {
            ResponseEntity.BodyBuilder builder = ResponseEntity.ok()
                    .header(CACHE_HEADER, cacheHeaderValue)
                    .header(COST_HEADER, cost.costUsd().toPlainString());
            if (similarity != null) {
                builder.header(SIMILARITY_HEADER, String.valueOf(similarity));
            }
            quotaHeader(builder, allowed);
            sessionCostHeader(builder, cost);
            return Mono.just(builder.body((Object) dto));
        }

        String content = dto.choices().isEmpty() ? "" : dto.choices().get(0).message().content();
        String[] words = content.isEmpty() ? new String[0] : content.split("(?<=\\s)");
        String id = dto.id();

        Flux<ServerSentEvent<String>> body = Flux.fromArray(words)
                .delayElements(STREAM_REPLAY_WORD_DELAY)
                .map(word -> streamChunkEvent(id, dto.model(), word, false))
                .concatWith(Mono.just(streamChunkEvent(id, dto.model(), "", true)))
                .concatWith(Mono.just(ServerSentEvent.<String>builder("[DONE]").build()));

        ResponseEntity.BodyBuilder builder = ResponseEntity.ok()
                .header(CACHE_HEADER, cacheHeaderValue)
                .header(COST_HEADER, cost.costUsd().toPlainString())
                .contentType(MediaType.TEXT_EVENT_STREAM);
        if (similarity != null) {
            builder.header(SIMILARITY_HEADER, String.valueOf(similarity));
        }
        quotaHeader(builder, allowed);
        sessionCostHeader(builder, cost);
        return Mono.just(builder.body((Object) body));
    }

    private ServerSentEvent<String> streamChunkEvent(String id, String model, String deltaContent, boolean last) {
        var delta = new DeltaDto(deltaContent);
        var choice = new StreamChoiceDto(0, delta, last ? "stop" : null);
        var chunk = new StreamChunkResponseDto(id, "chat.completion.chunk", Instant.now().getEpochSecond(), model, List.of(choice), null);
        return ServerSentEvent.builder(mapper.toJson(chunk)).build();
    }

    // ---- Cache miss / bypass: normal dispatch to the provider, storing on a genuine Miss only ----

    private Mono<ResponseEntity<Object>> nonStreamingResponse(
            SessionGate.Check session, ChatCompletionRequest domainRequest, ApiKeyContext key, QuotaDecision.Allowed allowed, CacheLookup cacheLookup, long requestStartNanos, PiiVault vault) {
        return Mono.fromCallable(() -> chatCompletionUseCase.complete(domainRequest))
                .subscribeOn(virtualThreadScheduler)
                .doOnNext(response -> {
                    reconcileAndRelease(key, allowed, response);
                    maybeStore(cacheLookup, domainRequest, response);
                })
                .doOnError(error -> reconcileAndReleaseOnFailure(key, allowed))
                .map(response -> toResponseEntity(session, response, allowed, domainRequest, key, cacheLookup, requestStartNanos, vault));
    }

    /**
     * F4.5/F4.6: only ever stores on a genuine cache Miss (never Bypass) and only ever a successful, non-error completion.
     * A completion carrying tool calls is never stored either: it is a step in an agent loop whose next turn depends on
     * the client actually running the tool, so replaying it is never a safe substitute for asking the model again.
     */
    private void maybeStore(CacheLookup cacheLookup, ChatCompletionRequest domainRequest, ProviderResponse response) {
        if (!(cacheLookup.decision() instanceof CacheDecision.Miss)) {
            return;
        }
        if (response instanceof ProviderResponse.Completion completion && !containsToolCalls(completion.response())) {
            String responseJson = mapper.toJson(mapper.toDto(completion.response()));
            cachePort.store(cacheLookup.namespace(), domainRequest, responseJson, cacheLookup.routeCache().ttl(), cacheLookup.matching());
        }
    }

    private static boolean containsToolCalls(ChatCompletionResponse response) {
        return response.choices().stream().anyMatch(choice -> !choice.message().toolCalls().isEmpty());
    }

    private void reconcileAndRelease(ApiKeyContext key, QuotaDecision.Allowed allowed, ProviderResponse response) {
        if (key == null || allowed == null) {
            return;
        }
        long actualTokens = response instanceof ProviderResponse.Completion completion
                ? completion.response().usage().totalTokens()
                : 0;
        quotaPort.reconcile(key.keyId(), allowed.requestId(), actualTokens);
        quotaPort.releaseConcurrencySlot(key.keyId(), allowed.requestId());
    }

    private void reconcileAndReleaseOnFailure(ApiKeyContext key, QuotaDecision.Allowed allowed) {
        if (key == null || allowed == null) {
            return;
        }
        quotaPort.reconcile(key.keyId(), allowed.requestId(), 0);
        quotaPort.releaseConcurrencySlot(key.keyId(), allowed.requestId());
    }

    private void releaseStreamQuota(ApiKeyContext key, QuotaDecision.Allowed allowed, long estimatedTokens) {
        if (key == null || allowed == null) {
            return;
        }
        quotaPort.reconcile(key.keyId(), allowed.requestId(), estimatedTokens);
        quotaPort.releaseConcurrencySlot(key.keyId(), allowed.requestId());
    }

    private ResponseEntity<Object> toResponseEntity(
            SessionGate.Check session, ProviderResponse providerResponse, QuotaDecision.Allowed allowed, ChatCompletionRequest domainRequest,
            ApiKeyContext key, CacheLookup cacheLookup, long requestStartNanos, PiiVault vault) {
        String cacheHeaderValue = cacheLookup.decision().headerValue();
        long totalMs = elapsedMillis(requestStartNanos);
        return switch (providerResponse) {
            case ProviderResponse.Completion completion -> {
                Usage usage = completion.response().usage();
                CostOutcome cost = recordObservability(
                        session, domainRequest, key, completion.servedByProvider(), cacheHeaderValue, false, null,
                        usage, totalMs, totalMs, completion.attemptCount(), completion.failoverChain(), "OK", null, completion.response());
                var builder = ResponseEntity.ok()
                        .header(CACHE_HEADER, cacheHeaderValue)
                        .header(COST_HEADER, cost.costUsd().toPlainString())
                        .header(PROVIDER_CACHE_READ_HEADER, String.valueOf(usage.cacheReadTokens()))
                        .header(PROVIDER_CACHE_WRITE_HEADER, String.valueOf(usage.cacheWriteTokens()))
                        .header(ATTEMPTS_HEADER, String.valueOf(completion.attemptCount()))
                .header(FAILOVER_CHAIN_HEADER, failoverChainHeader(completion.failoverChain()));
                if (completion.servedByProvider() != null) {
                    builder.header(PROVIDER_HEADER, completion.servedByProvider());
                }
                quotaHeader(builder, allowed);
                sessionCostHeader(builder, cost);
                yield builder.body((Object) PiiResponseRestorer.restore(mapper.toDto(completion.response()), vault));
            }
            case ProviderResponse.ProviderError error -> {
                var status = HttpStatus.valueOf(error.httpStatus());
                var body = new ErrorEnvelopeDto(
                        "https://aether.dev/problems/" + error.errorCode(),
                        error.errorCode(),
                        error.httpStatus(),
                        error.message(),
                        "/v1/chat/completions");
                CostOutcome cost = recordObservability(session, domainRequest, key, null, cacheHeaderValue, false, null,
                        0, 0, totalMs, totalMs, error.attemptCount(), error.failoverChain(), "FAILED", error.errorCode());
                var builder = ResponseEntity.status(status)
                        .header(CACHE_HEADER, cacheHeaderValue)
                        .header(ATTEMPTS_HEADER, String.valueOf(error.attemptCount()))
                .header(FAILOVER_CHAIN_HEADER, failoverChainHeader(error.failoverChain()));
                quotaHeader(builder, allowed);
                sessionCostHeader(builder, cost);
                yield builder.body((Object) body);
            }
            case ProviderResponse.StreamChunk chunk ->
                    throw new IllegalStateException("Unexpected stream chunk on the non-streaming response path");
        };
    }

    /**
     * Every provider tried, in order - unlike X-Aether-Attempts, which
     * counts tries on the provider that finally answered. Spring drops a
     * header whose values array is empty, so no chain sends no header.
     */
    private static String[] failoverChainHeader(List<String> failoverChain) {
        return failoverChain.isEmpty() ? new String[0] : new String[] {String.join(",", failoverChain)};
    }

    private static void sessionCostHeader(ResponseEntity.BodyBuilder builder, CostOutcome cost) {
        cost.sessionTotals().ifPresent(totals -> builder.header(SESSION_COST_HEADER, totals.costUsd().toPlainString()));
    }

    private ResponseEntity.BodyBuilder quotaHeader(ResponseEntity.BodyBuilder builder, QuotaDecision.Allowed allowed) {
        if (allowed != null) {
            builder.header(QUOTA_REMAINING_HEADER, String.valueOf(allowed.remainingMonthlyTokens()));
        }
        return builder;
    }

    private Mono<ResponseEntity<Object>> streamingResponse(
            SessionGate.Check session, ChatCompletionRequest domainRequest, ApiKeyContext key, QuotaDecision.Allowed allowed, long estimatedTokens,
            CacheLookup cacheLookup, long requestStartNanos, PiiVault vault) {
        Flow.Publisher<ProviderResponse.StreamChunk> upstream;
        try {
            // Resolved before streamStarted() and before any response
            // headers exist, so a provider refusing the request (e.g.
            // ToolsNotSupportedException) still surfaces as a plain 4xx.
            upstream = chatStreamUseCase.stream(domainRequest);
        } catch (RuntimeException e) {
            reconcileAndReleaseOnFailure(key, allowed);
            throw e;
        }
        // The response is held until the provider's first signal: a
        // provider that rejects or fails the request before sending
        // anything is answered with its real status as a plain JSON
        // error (as a non-streaming request would be), not a 200 stream
        // or a generic 500. switchOnFirst must not cancel the source when
        // the response Mono completes - the body subscribes to it later.
        return JdkFlowAdapter.flowPublisherToFlux(upstream)
                .switchOnFirst((first, chunks) -> {
                    StreamAttribution attribution = attributionOf(upstream);
                    if (first.isOnError() && first.getThrowable() instanceof ProviderStreamException failure) {
                        return Mono.just(streamFailedBeforeFirstChunk(
                                session, failure, attribution, domainRequest, key, allowed, cacheLookup, requestStartNanos));
                    }
                    return Mono.just(streamingBody(
                            session, chunks, attribution, domainRequest, key, allowed, estimatedTokens, cacheLookup, requestStartNanos, vault));
                }, false)
                .single();
    }

    /**
     * Read once the stream's first signal has arrived, by which point a
     * routed stream has settled on its provider (see AttributedStream).
     */
    private static StreamAttribution attributionOf(Flow.Publisher<ProviderResponse.StreamChunk> upstream) {
        return upstream instanceof AttributedStream routed
                ? routed.attribution().orElse(UNATTRIBUTED_STREAM)
                : UNATTRIBUTED_STREAM;
    }

    private ResponseEntity<Object> streamFailedBeforeFirstChunk(
            SessionGate.Check session, ProviderStreamException failure, StreamAttribution attribution, ChatCompletionRequest domainRequest, ApiKeyContext key,
            QuotaDecision.Allowed allowed, CacheLookup cacheLookup, long requestStartNanos) {
        reconcileAndReleaseOnFailure(key, allowed);
        long totalMs = elapsedMillis(requestStartNanos);
        String cacheHeaderValue = cacheLookup.decision().headerValue();
        CostOutcome cost = recordObservability(session, domainRequest, key, null, cacheHeaderValue, false, null,
                0, 0, totalMs, totalMs, attribution.attemptCount(), attribution.failoverChain(), "FAILED", failure.errorCode());
        var body = new ErrorEnvelopeDto(
                "https://aether.dev/problems/" + failure.errorCode(),
                failure.errorCode(),
                failure.httpStatus(),
                failure.getMessage(),
                "/v1/chat/completions");
        var builder = ResponseEntity.status(failure.httpStatus())
                .header(CACHE_HEADER, cacheHeaderValue)
                .header(ATTEMPTS_HEADER, String.valueOf(attribution.attemptCount()))
                .header(FAILOVER_CHAIN_HEADER, failoverChainHeader(attribution.failoverChain()))
                .contentType(MediaType.APPLICATION_JSON);
        quotaHeader(builder, allowed);
        sessionCostHeader(builder, cost);
        return builder.body((Object) body);
    }

    private ResponseEntity<Object> streamingBody(
            SessionGate.Check session, Flux<ProviderResponse.StreamChunk> chunks, StreamAttribution attribution, ChatCompletionRequest domainRequest, ApiKeyContext key,
            QuotaDecision.Allowed allowed, long estimatedTokens, CacheLookup cacheLookup, long requestStartNanos, PiiVault vault) {
        AtomicInteger chunksSent = new AtomicInteger(0);
        StringBuilder accumulated = new StringBuilder();
        AtomicBoolean cancelled = new AtomicBoolean(false);
        AtomicBoolean sawError = new AtomicBoolean(false);
        AtomicLong ttfbNanos = new AtomicLong(-1);
        AtomicBoolean sawToolCall = new AtomicBoolean(false);
        AtomicReference<Usage> reportedUsage = new AtomicReference<>();
        String streamId = "aether-" + UUID.randomUUID();
        metricsPort.streamStarted();
        String chunkModel = pricedChainMember(attribution.servedByProvider(), domainRequest.model())
                .map(ChainMember::model)
                .orElse(domainRequest.model());

        Flux<ServerSentEvent<String>> body = chunks
                .doOnNext(chunk -> {
                    chunksSent.incrementAndGet();
                    if (!chunk.toolCallDeltas().isEmpty()) {
                        sawToolCall.set(true);
                    }
                    if (chunk.usage() != null) {
                        reportedUsage.set(chunk.usage());
                    }
                    accumulated.append(chunk.deltaContent());
                    ttfbNanos.compareAndSet(-1, System.nanoTime());
                })
                .doOnError(e -> sawError.set(true))
                .transform(upstreamChunks -> PiiResponseRestorer.restore(upstreamChunks, vault))
                .map(chunk -> toSseEvent(chunk, chunkModel))
                .concatWith(Mono.just(ServerSentEvent.<String>builder("[DONE]").build()))
                // Headers are already sent mid-stream, so the failure is
                // reported the way OpenAI's SDKs expect: a final data
                // event carrying an "error" object, and no [DONE].
                .onErrorResume(ProviderStreamException.class, failure -> Mono.just(ServerSentEvent.builder(mapper.toJson(
                        new StreamErrorEventDto(new StreamErrorEventDto.Error(failure.getMessage(), failure.errorCode(), failure.httpStatus()))))
                        .build()))
                .doOnCancel(() -> {
                    cancelled.set(true);
                    log.info("Stream for model {} cancelled by client after {} chunks", domainRequest.model(), chunksSent.get());
                })
                // Cost, the request log, metrics and the quota
                // reconciliation all use the usage the provider reported
                // on its last chunk. A stream that never got that far
                // (cancelled by the client, F1.5, or failed mid-way), or
                // whose provider reports no usage, falls back to the
                // pre-request estimate. Either way the reservation is
                // settled now rather than left to its 5-minute TTL, and
                // the concurrency slot is always freed.
                .doFinally(signal -> {
                    metricsPort.streamEnded();
                    StreamTokens tokens = StreamTokens.of(reportedUsage.get(), estimatedTokens);
                    releaseStreamQuota(key, allowed, tokens.total());
                    // F4.6: never cache a cancelled stream or one that errored.
                    if (cacheLookup.decision() instanceof CacheDecision.Miss && !cancelled.get() && !sawError.get() && !sawToolCall.get() && chunksSent.get() > 0) {
                        storeStreamedResponse(cacheLookup, domainRequest, streamId, accumulated.toString(), reportedUsage.get());
                    }
                    String status = cancelled.get() ? "CANCELLED" : sawError.get() ? "FAILED" : "OK";
                    long totalMs = elapsedMillis(requestStartNanos);
                    long ttfbMs = ttfbNanos.get() < 0 ? totalMs : (ttfbNanos.get() - requestStartNanos) / 1_000_000;
                    recordObservability(session, domainRequest, key, attribution.servedByProvider(), cacheLookup.decision().headerValue(), false, null,
                            tokens.usage(), ttfbMs, totalMs, attribution.attemptCount(), attribution.failoverChain(), status, null, null);
                });

        ResponseEntity.BodyBuilder builder = ResponseEntity.ok()
                .header(CACHE_HEADER, cacheLookup.decision().headerValue())
                .header(ATTEMPTS_HEADER, String.valueOf(attribution.attemptCount()))
                .header(FAILOVER_CHAIN_HEADER, failoverChainHeader(attribution.failoverChain()))
                .contentType(MediaType.TEXT_EVENT_STREAM);
        if (attribution.servedByProvider() != null) {
            builder.header(PROVIDER_HEADER, attribution.servedByProvider());
        }
        quotaHeader(builder, allowed);
        return builder.body((Object) body);
    }

    /**
     * A stream's token counts: the provider's own when it reported them,
     * otherwise the pre-request estimate, all of it counted as output as
     * it always has been (the estimate is not split by direction).
     */
    private record StreamTokens(Usage usage) {
        static StreamTokens of(Usage reported, long estimatedTokens) {
            return new StreamTokens(reported != null ? reported : Usage.of(0, (int) estimatedTokens));
        }

        long total() {
            return usage.totalTokens();
        }
    }

    private void storeStreamedResponse(
            CacheLookup cacheLookup, ChatCompletionRequest domainRequest, String streamId, String fullContent, Usage reportedUsage) {
        var message = new ChatMessageDto("assistant", fullContent);
        var choice = new ChoiceDto(0, message, "stop");
        // A later hit's savings are valued at this usage, so a provider
        // that reported none is stored as zero rather than an estimate.
        var usage = reportedUsage != null
                ? new UsageDto(reportedUsage.promptTokens(), reportedUsage.completionTokens(), reportedUsage.totalTokens())
                : new UsageDto(0, 0, 0);
        var dto = new ChatCompletionResponseDto(
                streamId, "chat.completion", Instant.now().getEpochSecond(), domainRequest.model(), List.of(choice), usage);
        cachePort.store(cacheLookup.namespace(), domainRequest, mapper.toJson(dto), cacheLookup.routeCache().ttl(), cacheLookup.matching());
    }

    private ServerSentEvent<String> toSseEvent(ProviderResponse.StreamChunk chunk, String model) {
        return ServerSentEvent.builder(mapper.toJson(mapper.toDto(chunk, model))).build();
    }

    // ---- F6.1/F6.2/F6.3/F6.4: metrics + async request log, shared by every terminal outcome above ----

    private record CostOutcome(BigDecimal costUsd, BigDecimal savedUsd, Optional<SessionTotals> sessionTotals) {
    }

    /**
     * The single place every request outcome (quota-rejected, cache hit,
     * provider success, provider failure, streamed OK/CANCELLED/FAILED)
     * funnels through to emit both the Micrometer metrics (F6.1) and the
     * async request log entry (F6.2). Returns the computed cost/savings
     * split so callers can also surface {@code X-Aether-Cost-USD}
     * without recomputing it.
     */
    private CostOutcome recordObservability(
            SessionGate.Check session, ChatCompletionRequest domainRequest, ApiKeyContext key, String servedByProvider,
            String cacheOutcomeLabel, boolean isCacheHit, Double similarity,
            long inputTokens, long outputTokens, long ttfbMs, long totalMs,
            int attemptCount, List<String> failoverChain, String status, String errorCode) {
        return recordObservability(session, domainRequest, key, servedByProvider, cacheOutcomeLabel, isCacheHit, similarity,
                Usage.of((int) inputTokens, (int) outputTokens), ttfbMs, totalMs, attemptCount, failoverChain, status, errorCode, null);
    }

    private CostOutcome recordObservability(
            SessionGate.Check session, ChatCompletionRequest domainRequest, ApiKeyContext key, String servedByProvider,
            String cacheOutcomeLabel, boolean isCacheHit, Double similarity,
            Usage usage, long ttfbMs, long totalMs,
            int attemptCount, List<String> failoverChain, String status, String errorCode,
            ChatCompletionResponse response) {
        long inputTokens = usage.promptTokens();
        long outputTokens = usage.completionTokens();

        Optional<ChainMember> pricedMember = pricedChainMember(servedByProvider, domainRequest.model());
        String upstreamModel = pricedMember.map(ChainMember::model).orElse(domainRequest.model());
        ModelPricing pricing = resolvePricing(servedByProvider, pricedMember, domainRequest.model());
        BigDecimal amount = pricing != null ? CostCalculator.costUsd(pricing, usage) : BigDecimal.ZERO;
        BigDecimal providerCacheSavedUsd = pricing != null ? CostCalculator.providerCacheSavingsUsd(pricing, usage) : BigDecimal.ZERO;
        BigDecimal costUsd = isCacheHit ? BigDecimal.ZERO : amount;
        BigDecimal savedUsd = isCacheHit ? amount : BigDecimal.ZERO;
        // For a cache hit, servedByProvider is null (no provider call
        // happened); tag the log/metric with whichever provider's price
        // was actually used to compute the savings estimate, so "top
        // keys by cost" / spend-avoided panels attribute correctly
        // instead of grouping every cache hit under "unknown".
        String attributedProvider = servedByProvider != null ? servedByProvider : (pricing != null ? pricing.provider() : null);

        UUID apiKeyId = key != null ? UUID.fromString(key.keyId()) : ANONYMOUS_API_KEY_ID;
        String apiKeyTag = key != null ? key.keyId() : ANONYMOUS_NAMESPACE;

        requestLogPort.log(new RequestLogEntry(
                UUID.randomUUID(), apiKeyId, null, domainRequest.model(), attributedProvider, upstreamModel,
                null, null, domainRequest.stream(), cacheOutcomeLabel, similarity,
                (int) inputTokens, (int) outputTokens, costUsd, savedUsd,
                (int) ttfbMs, (int) totalMs, attemptCount, failoverChain,
                status, errorCode, Instant.now(),
                session.sessionIdIfAny().map(SessionId::value).orElse(null),
                SessionGate.toolCallNames(domainRequest.messages())));

        metricsPort.recordRequest(new RequestMetrics(
                attributedProvider, upstreamModel, domainRequest.model(), apiKeyTag,
                cacheOutcomeLabel, status, totalMs, inputTokens, outputTokens, costUsd.doubleValue(), savedUsd.doubleValue(),
                usage.cacheWriteTokens(), usage.cacheReadTokens(), providerCacheSavedUsd.doubleValue()));

        genAiTelemetry.record(new GenAiOperation(
                "chat", attributedProvider, domainRequest.model(), response != null ? response.model() : null,
                inputTokens, outputTokens, finishReasons(response), domainRequest.temperature(), null,
                costUsd, cacheOutcomeLabel, attemptCount, failoverChain, status, totalMs,
                inputContent(domainRequest), outputContent(response)));

        return new CostOutcome(costUsd, savedUsd, sessionGate.record(session, inputTokens + outputTokens, costUsd));
    }

    /**
     * The route chain member whose price applies: the one that served
     * the request, or - for a cache hit, where no provider call happened
     * and the stored response carries no attribution - the route's
     * primary (first) member, as a defensible stand-in for "what this
     * would have cost had it gone to the provider" (F4.9/F6.4).
     */
    private Optional<ChainMember> pricedChainMember(String servedByProvider, String routeAlias) {
        return routingSource.routeFor(routeAlias)
                .flatMap(route -> route.chain().stream()
                        .filter(member -> servedByProvider == null || member.provider().equals(servedByProvider))
                        .findFirst());
    }

    /**
     * Prices are configured per (provider, upstream model), and a route
     * alias need not be a model name ("claude" -> claude-haiku-5-5), so
     * the upstream model is tried first and the alias only as a fallback.
     */
    private ModelPricing resolvePricing(String servedByProvider, Optional<ChainMember> pricedMember, String routeAlias) {
        String provider = servedByProvider != null ? servedByProvider : pricedMember.map(ChainMember::provider).orElse(null);
        if (provider == null) {
            return null;
        }
        return pricedMember.flatMap(member -> costModelPort.pricingFor(provider, member.model()))
                .or(() -> costModelPort.pricingFor(provider, routeAlias))
                .orElse(null);
    }

    private static List<String> finishReasons(ChatCompletionResponse response) {
        if (response == null) {
            return List.of();
        }
        return response.choices().stream().map(ChatCompletionChoice::finishReason).filter(java.util.Objects::nonNull).toList();
    }

    private static String inputContent(ChatCompletionRequest request) {
        return request.messages().stream().map(m -> m.role() + ": " + m.content()).collect(java.util.stream.Collectors.joining("\n"));
    }

    private static String outputContent(ChatCompletionResponse response) {
        if (response == null) {
            return null;
        }
        return response.choices().stream().map(c -> c.message() == null ? "" : String.valueOf(c.message().content()))
                .collect(java.util.stream.Collectors.joining("\n"));
    }

    private long elapsedMillis(long startNanos) {
        return (System.nanoTime() - startNanos) / 1_000_000;
    }
}
