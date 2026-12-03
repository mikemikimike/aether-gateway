package com.aether.gateway.proxy.web.anthropic;

import com.aether.gateway.core.domain.ApiKeyContext;
import com.aether.gateway.core.domain.CacheDecision;
import com.aether.gateway.core.domain.ChainMember;
import com.aether.gateway.core.domain.ChatCompletionChoice;
import com.aether.gateway.core.domain.ChatCompletionRequest;
import com.aether.gateway.core.domain.ChatCompletionResponse;
import com.aether.gateway.core.domain.ChatMessage;
import com.aether.gateway.core.domain.ProviderResponse;
import com.aether.gateway.core.domain.ProviderStreamException;
import com.aether.gateway.core.domain.QuotaDecision;
import com.aether.gateway.core.domain.RouteCacheConfig;
import com.aether.gateway.core.domain.RouteConfig;
import com.aether.gateway.core.domain.TokenEstimator;
import com.aether.gateway.core.domain.ToolCall;
import com.aether.gateway.core.domain.ToolCallDelta;
import com.aether.gateway.core.domain.Usage;
import com.aether.gateway.core.port.ApiKeyLookupPort;
import com.aether.gateway.core.port.CachePort;
import com.aether.gateway.core.port.ChatCompletionUseCase;
import com.aether.gateway.core.port.ChatStreamUseCase;
import com.aether.gateway.core.port.CostModelPort;
import com.aether.gateway.core.port.IpRateLimitPort;
import com.aether.gateway.core.port.MetricsPort;
import com.aether.gateway.core.port.PromptRegistryPort;
import com.aether.gateway.core.port.QuotaPort;
import com.aether.gateway.core.port.RequestLogPort;
import com.aether.gateway.proxy.web.ChatCompletionController;
import com.aether.gateway.proxy.web.ChatCompletionDtoMapper;
import com.aether.gateway.proxy.web.TestSessionGates;
import com.aether.gateway.router.routing.RoutingSource;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.springframework.http.MediaType;
import org.springframework.test.web.reactive.server.WebTestClient;
import reactor.adapter.JdkFlowAdapter;
import reactor.core.publisher.Flux;
import reactor.core.scheduler.Schedulers;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ObjectMapper;

import java.time.Duration;
import java.util.Arrays;
import java.util.List;
import java.util.Optional;
import java.util.OptionalDouble;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class AnthropicMessagesControllerTest {

    private static final ObjectMapper JSON = new ObjectMapper();
    private static final String KNOWN_KEY = "aether-known";
    private static final ApiKeyContext KEY = new ApiKeyContext("00000000-0000-0000-0000-0000000000a1", 10, 5, 1_000_000L);

    private final ChatCompletionUseCase chatCompletionUseCase = mock(ChatCompletionUseCase.class);
    private final ChatStreamUseCase chatStreamUseCase = mock(ChatStreamUseCase.class);
    private final ApiKeyLookupPort apiKeyLookupPort = mock(ApiKeyLookupPort.class);
    private final QuotaPort quotaPort = mock(QuotaPort.class);
    private final CachePort cachePort = mock(CachePort.class);
    private final RoutingSource routingSource = mock(RoutingSource.class);

    private WebTestClient client() {
        return client(false);
    }

    private WebTestClient client(boolean allowAnonymous) {
        when(apiKeyLookupPort.findByRawKey(anyString())).thenReturn(Optional.empty());
        when(apiKeyLookupPort.findByRawKey(KNOWN_KEY)).thenReturn(Optional.of(KEY));
        when(quotaPort.checkAndReserve(eq(KEY), anyString(), anyLong())).thenReturn(new QuotaDecision.Allowed("req-1", 999, false));
        when(routingSource.routeFor(anyString())).thenReturn(Optional.of(new RouteConfig(
                "claude-x", List.of(new ChainMember("anthropic-main", "claude-x", 100)),
                new RouteCacheConfig(true, OptionalDouble.of(0.95), Duration.ofMinutes(5), true))));
        when(cachePort.lookup(anyString(), any(), any(), anyBoolean())).thenReturn(new CacheDecision.Miss());
        var mapper = new ChatCompletionDtoMapper();
        var chat = new ChatCompletionController(
                chatCompletionUseCase, chatStreamUseCase, apiKeyLookupPort, quotaPort, mock(IpRateLimitPort.class),
                new TokenEstimator(100), cachePort, routingSource, mock(MetricsPort.class), mock(RequestLogPort.class),
                mock(CostModelPort.class), mock(PromptRegistryPort.class), keyId -> com.aether.gateway.core.domain.pii.PiiPolicy.OFF,  mapper, Schedulers.immediate(), allowAnonymous, 0.94, TestSessionGates.unguarded());
        return WebTestClient.bindToController(new AnthropicMessagesController(chat, apiKeyLookupPort, allowAnonymous)).build();
    }

    private static String request(boolean stream) {
        return """
                {"model":"claude-x","max_tokens":100,"stream":%s,"system":"be terse",
                 "messages":[{"role":"user","content":"hello"}],
                 "tools":[{"name":"get_weather","input_schema":{"type":"object"}}]}
                """.formatted(stream);
    }

    private static ProviderResponse.Completion completion(ChatMessage message, String finishReason) {
        return new ProviderResponse.Completion(new ChatCompletionResponse("c1", "chat.completion", 1L, "claude-x",
                List.of(new ChatCompletionChoice(0, message, finishReason)), Usage.of(12, 4)));
    }

    @Test
    void answersANonStreamingMessageInAnthropicShapeWithGatewayHeaders() {
        when(chatCompletionUseCase.complete(any())).thenReturn(completion(new ChatMessage("assistant", "hi"), "stop"));

        var result = client().post().uri("/v1/messages")
                .header("x-api-key", KNOWN_KEY)
                .contentType(MediaType.APPLICATION_JSON)
                .bodyValue(request(false))
                .exchange()
                .expectStatus().isOk()
                .expectHeader().valueEquals("X-Aether-Cache", "MISS")
                .expectHeader().valueEquals("X-Aether-Quota-Remaining", "999")
                .expectBody(String.class).returnResult().getResponseBody();

        JsonNode body = JSON.readTree(result);
        assertThat(body.get("type").asString()).isEqualTo("message");
        assertThat(body.get("content")).isEqualTo(JSON.readTree("[{\"type\":\"text\",\"text\":\"hi\"}]"));
        assertThat(body.get("stop_reason").asString()).isEqualTo("end_turn");
        assertThat(body.get("usage")).isEqualTo(JSON.readTree("{\"input_tokens\":12,\"output_tokens\":4}"));
        ArgumentCaptor<ChatCompletionRequest> captor = ArgumentCaptor.forClass(ChatCompletionRequest.class);
        verify(chatCompletionUseCase).complete(captor.capture());
        assertThat(captor.getValue().messages().getFirst()).isEqualTo(new ChatMessage("system", "be terse"));
        assertThat(captor.getValue().tools()).hasSize(1);
    }

    @Test
    void acceptsTheKeyAsABearerTokenToo() {
        when(chatCompletionUseCase.complete(any())).thenReturn(completion(new ChatMessage("assistant", "hi"), "stop"));

        client().post().uri("/v1/messages")
                .header("Authorization", "Bearer " + KNOWN_KEY)
                .contentType(MediaType.APPLICATION_JSON)
                .bodyValue(request(false))
                .exchange()
                .expectStatus().isOk()
                .expectHeader().valueEquals("X-Aether-Quota-Remaining", "999");
    }

    @Test
    void returnsToolUseBlocks() {
        var call = new ToolCall("call_1", "function", "get_weather", "{\"city\":\"Paris\"}");
        when(chatCompletionUseCase.complete(any())).thenReturn(completion(new ChatMessage("assistant", "", List.of(call), null), "tool_calls"));

        client().post().uri("/v1/messages")
                .header("x-api-key", KNOWN_KEY)
                .contentType(MediaType.APPLICATION_JSON)
                .bodyValue(request(false))
                .exchange()
                .expectStatus().isOk()
                .expectBody()
                .jsonPath("$.stop_reason").isEqualTo("tool_use")
                .jsonPath("$.content[0].type").isEqualTo("tool_use")
                .jsonPath("$.content[0].input.city").isEqualTo("Paris");
    }

    @Test
    void rejectsAnUnknownKeyWithAnAnthropicAuthenticationError() {
        client().post().uri("/v1/messages")
                .header("x-api-key", "nope")
                .contentType(MediaType.APPLICATION_JSON)
                .bodyValue(request(false))
                .exchange()
                .expectStatus().isUnauthorized()
                .expectBody()
                .jsonPath("$.type").isEqualTo("error")
                .jsonPath("$.error.type").isEqualTo("authentication_error");
    }

    @Test
    void reportsProviderErrorsInAnthropicShape() {
        when(chatCompletionUseCase.complete(any())).thenReturn(
                new ProviderResponse.ProviderError("rate_limited", "slow down", 429, false, 1, List.of("anthropic-main")));

        client().post().uri("/v1/messages")
                .header("x-api-key", KNOWN_KEY)
                .contentType(MediaType.APPLICATION_JSON)
                .bodyValue(request(false))
                .exchange()
                .expectStatus().isEqualTo(429)
                .expectBody()
                .jsonPath("$.error.type").isEqualTo("rate_limit_error")
                .jsonPath("$.error.message").isEqualTo("slow down");
    }

    @Test
    void reportsAnInvalidRequestInAnthropicShape() {
        client().post().uri("/v1/messages")
                .header("x-api-key", KNOWN_KEY)
                .contentType(MediaType.APPLICATION_JSON)
                .bodyValue("{\"model\":\"claude-x\",\"messages\":[]}")
                .exchange()
                .expectStatus().isBadRequest()
                .expectBody()
                .jsonPath("$.error.type").isEqualTo("invalid_request_error");
    }

    @Test
    void answersABodyThatIsNotJsonWithAnAnthropicInvalidRequestError() {
        client().post().uri("/v1/messages")
                .header("x-api-key", KNOWN_KEY)
                .contentType(MediaType.APPLICATION_JSON)
                .bodyValue("{not json")
                .exchange()
                .expectStatus().isBadRequest()
                .expectBody()
                .jsonPath("$.type").isEqualTo("error")
                .jsonPath("$.error.type").isEqualTo("invalid_request_error")
                .jsonPath("$.error.message").isNotEmpty();
    }

    @Test
    void answersCountTokensWithABodyThatIsNotJsonWithAnAnthropicInvalidRequestError() {
        client().post().uri("/v1/messages/count_tokens")
                .header("x-api-key", KNOWN_KEY)
                .contentType(MediaType.APPLICATION_JSON)
                .bodyValue("{not json")
                .exchange()
                .expectStatus().isBadRequest()
                .expectBody()
                .jsonPath("$.type").isEqualTo("error")
                .jsonPath("$.error.type").isEqualTo("invalid_request_error");
    }

    @Test
    void streamsAnthropicServerSentEvents() {
        var chunks = Flux.just(
                new ProviderResponse.StreamChunk("s", 0, "Hel", false),
                new ProviderResponse.StreamChunk("s", 0, "", false,
                        List.of(new ToolCallDelta(0, "call_1", "get_weather", "{}")), null),
                new ProviderResponse.StreamChunk("s", 0, "", true, List.of(), "tool_calls"));
        when(chatStreamUseCase.stream(any())).thenReturn(JdkFlowAdapter.publisherToFlowPublisher(chunks));

        String body = client().post().uri("/v1/messages")
                .header("x-api-key", KNOWN_KEY)
                .contentType(MediaType.APPLICATION_JSON)
                .bodyValue(request(true))
                .exchange()
                .expectStatus().isOk()
                .expectHeader().contentTypeCompatibleWith(MediaType.TEXT_EVENT_STREAM)
                .expectHeader().valueEquals("X-Aether-Cache", "MISS")
                .expectBody(String.class).returnResult().getResponseBody();

        List<String> eventNames = Arrays.stream(body.split("\n"))
                .filter(line -> line.startsWith("event:"))
                .map(line -> line.substring("event:".length()).strip())
                .toList();
        assertThat(eventNames).containsExactly(
                "message_start", "ping",
                "content_block_start", "content_block_delta", "content_block_stop",
                "content_block_start", "content_block_delta", "content_block_stop",
                "message_delta", "message_stop");
        assertThat(body).contains("\"stop_reason\":\"tool_use\"").doesNotContain("[DONE]");
    }

    @Test
    void streamsTheProvidersInputAndOutputTokenCounts() {
        var chunks = Flux.just(
                new ProviderResponse.StreamChunk("s", 0, "", false, List.of(), null, Usage.of(12, 0)),
                new ProviderResponse.StreamChunk("s", 1, "Hello", false),
                new ProviderResponse.StreamChunk("s", 2, "", true, List.of(), "stop", Usage.of(12, 4)));
        when(chatStreamUseCase.stream(any())).thenReturn(JdkFlowAdapter.publisherToFlowPublisher(chunks));

        String body = client().post().uri("/v1/messages")
                .header("x-api-key", KNOWN_KEY)
                .contentType(MediaType.APPLICATION_JSON)
                .bodyValue(request(true))
                .exchange()
                .expectStatus().isOk()
                .expectBody(String.class).returnResult().getResponseBody();

        List<JsonNode> events = Arrays.stream(body.split("\n"))
                .filter(line -> line.startsWith("data:"))
                .map(line -> JSON.readTree(line.substring("data:".length()).strip()))
                .toList();
        assertThat(events.getFirst().get("type").asString()).isEqualTo("message_start");
        assertThat(events.getFirst().get("message").get("usage").get("input_tokens").asInt()).isEqualTo(12);
        assertThat(events.stream().filter(event -> "message_delta".equals(event.get("type").asString())).findFirst())
                .get().extracting(event -> event.get("usage").get("output_tokens").asInt()).isEqualTo(4);
    }

    @Test
    void aStreamThatFailsBeforeItsFirstChunkIsAnAnthropicError() {
        when(chatStreamUseCase.stream(any())).thenReturn(JdkFlowAdapter.publisherToFlowPublisher(
                Flux.<ProviderResponse.StreamChunk>error(new ProviderStreamException(503, "provider_unavailable", "down", true))));

        client().post().uri("/v1/messages")
                .header("x-api-key", KNOWN_KEY)
                .contentType(MediaType.APPLICATION_JSON)
                .bodyValue(request(true))
                .exchange()
                .expectStatus().isEqualTo(503)
                .expectBody()
                .jsonPath("$.error.type").isEqualTo("overloaded_error");
    }

    @Test
    void countsInputTokensWithoutCallingAProvider() {
        client().post().uri("/v1/messages/count_tokens")
                .header("x-api-key", KNOWN_KEY)
                .contentType(MediaType.APPLICATION_JSON)
                .bodyValue("{\"model\":\"claude-x\",\"messages\":[{\"role\":\"user\",\"content\":\"twelve chars\"}]}")
                .exchange()
                .expectStatus().isOk()
                .expectBody()
                .json("{\"input_tokens\":3}");
    }

    @Test
    void countingTokensNeedsAKnownKey() {
        client().post().uri("/v1/messages/count_tokens")
                .header("x-api-key", "nope")
                .contentType(MediaType.APPLICATION_JSON)
                .bodyValue("{\"model\":\"claude-x\",\"messages\":[{\"role\":\"user\",\"content\":\"hi\"}]}")
                .exchange()
                .expectStatus().isUnauthorized()
                .expectBody()
                .jsonPath("$.error.type").isEqualTo("authentication_error");
    }

    @Test
    void aBlankApiKeyHeaderFallsBackToTheBearerToken() {
        when(chatCompletionUseCase.complete(any())).thenReturn(completion(new ChatMessage("assistant", "hi"), "stop"));

        client().post().uri("/v1/messages")
                .header("x-api-key", " ")
                .header("Authorization", "Bearer " + KNOWN_KEY)
                .contentType(MediaType.APPLICATION_JSON)
                .bodyValue(request(false))
                .exchange()
                .expectStatus().isOk();
    }

    @Test
    void everyMessageCountsForAtLeastOneToken() {
        client().post().uri("/v1/messages/count_tokens")
                .header("x-api-key", KNOWN_KEY)
                .contentType(MediaType.APPLICATION_JSON)
                .bodyValue("{\"model\":\"claude-x\",\"system\":\"sixteen chars ok\",\"messages\":[{\"role\":\"user\",\"content\":\"hi\"}]}")
                .exchange()
                .expectStatus().isOk()
                .expectBody()
                .json("{\"input_tokens\":5}");
    }

    @Test
    void anAnonymousGatewayCountsTokensWithoutAKey() {
        client(true).post().uri("/v1/messages/count_tokens")
                .contentType(MediaType.APPLICATION_JSON)
                .bodyValue("{\"model\":\"claude-x\",\"messages\":[{\"role\":\"user\",\"content\":\"hi\"}]}")
                .exchange()
                .expectStatus().isOk();
    }
}
