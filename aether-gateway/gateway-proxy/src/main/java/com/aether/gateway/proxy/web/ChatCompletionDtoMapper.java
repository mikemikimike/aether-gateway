package com.aether.gateway.proxy.web;

import com.aether.gateway.core.domain.CacheControl;
import com.aether.gateway.core.domain.ChatCompletionChoice;
import com.aether.gateway.core.domain.ChatCompletionRequest;
import com.aether.gateway.core.domain.ChatCompletionResponse;
import com.aether.gateway.core.domain.ChatMessage;
import com.aether.gateway.core.domain.ProviderResponse;
import com.aether.gateway.core.domain.ThinkingBlock;
import com.aether.gateway.core.domain.ThinkingConfig;
import com.aether.gateway.core.domain.ToolCall;
import com.aether.gateway.core.domain.ToolCallDelta;
import com.aether.gateway.core.domain.Usage;
import org.springframework.stereotype.Component;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ObjectMapper;
import tools.jackson.databind.PropertyNamingStrategies;
import tools.jackson.databind.json.JsonMapper;

import java.time.Instant;
import java.util.List;

/**
 * The only place HTTP-facing DTOs and gateway-core domain types cross,
 * keeping the controller thin per the hexagonal boundary check
 * (see docs/design/module-boundaries.md).
 */
@Component
public class ChatCompletionDtoMapper {

    // Only needed for SSE data payloads, which the controller must hand
    // Spring a pre-serialised String for; every other response uses
    // Spring's own globally snake_case-configured ObjectMapper directly.
    private final ObjectMapper sseJsonMapper = JsonMapper.builder()
            .propertyNamingStrategy(PropertyNamingStrategies.SNAKE_CASE)
            .build();

    public ChatCompletionRequest toDomain(ChatCompletionRequestDto dto) {
        List<ChatMessage> messages = dto.messages().stream()
                .map(this::toDomainMessage)
                .toList();
        boolean stream = dto.stream() != null && dto.stream();
        List<String> tools = dto.tools() == null ? List.of() : dto.tools().stream()
                .map(JsonNode::toString)
                .toList();
        String toolChoice = dto.toolChoice() == null || dto.toolChoice().isNull() ? null : dto.toolChoice().toString();
        return new ChatCompletionRequest(dto.model(), messages, stream, dto.temperature(), tools, toolChoice, thinking(dto));
    }

    private static ThinkingConfig thinking(ChatCompletionRequestDto dto) {
        if (dto.thinking() != null && "enabled".equals(dto.thinking().path("type").asString(null))) {
            return new ThinkingConfig(dto.thinking().path("budget_tokens").asInt(0));
        }
        return ThinkingConfig.fromReasoningEffort(dto.reasoningEffort()).orElse(null);
    }

    private static CacheControl toDomain(CacheControlDto dto) {
        return dto == null ? null : new CacheControl(dto.type(), dto.ttl());
    }

    private static ThinkingBlock toDomain(ThinkingBlockDto dto) {
        return new ThinkingBlock(dto.type(), dto.thinking(), dto.signature(), dto.data());
    }

    private static ThinkingBlockDto toDto(ThinkingBlock block) {
        return new ThinkingBlockDto(block.type(), block.thinking(), block.signature(), block.data());
    }

    private ChatMessage toDomainMessage(ChatMessageDto dto) {
        List<ToolCall> toolCalls = dto.toolCalls() == null ? List.of() : dto.toolCalls().stream()
                .map(call -> new ToolCall(
                        call.id(),
                        call.type(),
                        call.function() == null ? null : call.function().name(),
                        call.function() == null ? null : call.function().arguments()))
                .toList();
        // OpenAI sends "content": null on an assistant turn that only calls tools.
        String content = dto.content() == null && !toolCalls.isEmpty() ? "" : dto.content();
        List<ThinkingBlock> thinkingBlocks = dto.thinkingBlocks() == null ? List.of() : dto.thinkingBlocks().stream()
                .map(ChatCompletionDtoMapper::toDomain)
                .toList();
        return new ChatMessage(dto.role(), content, toolCalls, dto.toolCallId(), toDomain(dto.cacheControl()), thinkingBlocks);
    }

    public ChatCompletionResponseDto toDto(ChatCompletionResponse response) {
        List<ChoiceDto> choices = response.choices().stream()
                .map(this::toChoiceDto)
                .toList();
        var usage = toDto(response.usage());
        return new ChatCompletionResponseDto(
                response.id(), response.object(), response.created(), response.model(), choices, usage);
    }

    static UsageDto toDto(Usage usage) {
        if (usage.cacheWriteTokens() == 0 && usage.cacheReadTokens() == 0) {
            return new UsageDto(usage.promptTokens(), usage.completionTokens(), usage.totalTokens());
        }
        return new UsageDto(
                usage.promptTokens(), usage.completionTokens(), usage.totalTokens(),
                new UsageDto.PromptTokensDetailsDto(usage.cacheReadTokens()), usage.cacheWriteTokens(), usage.cacheReadTokens());
    }

    private ChoiceDto toChoiceDto(ChatCompletionChoice choice) {
        ChatMessage message = choice.message();
        List<ToolCallDto> toolCalls = message.toolCalls().stream()
                .map(call -> new ToolCallDto(null, call.id(), call.type(), new FunctionCallDto(call.functionName(), call.argumentsJson())))
                .toList();
        String content = message.content().isEmpty() && !toolCalls.isEmpty() ? null : message.content();
        var messageDto = new ChatMessageDto(
                message.role(), content, toolCalls, message.toolCallId(), null,
                message.thinkingBlocks().isEmpty() ? null : message.reasoningContent(),
                message.thinkingBlocks().isEmpty() ? null : message.thinkingBlocks().stream().map(ChatCompletionDtoMapper::toDto).toList());
        return new ChoiceDto(choice.index(), messageDto, choice.finishReason());
    }

    public StreamChunkResponseDto toDto(ProviderResponse.StreamChunk chunk, String model) {
        List<ToolCallDto> toolCalls = chunk.toolCallDeltas().stream()
                .map(this::toToolCallFragment)
                .toList();
        String content = chunk.deltaContent().isEmpty() && (!toolCalls.isEmpty() || chunk.thinkingDelta() != null) ? null : chunk.deltaContent();
        var delta = new DeltaDto(content, toolCalls, reasoningDelta(chunk.thinkingDelta()), thinkingBlockDelta(chunk.thinkingDelta()));
        String finishReason = chunk.last() ? (chunk.finishReason() != null ? chunk.finishReason() : "stop") : null;
        var choice = new StreamChoiceDto(0, delta, finishReason);
        return new StreamChunkResponseDto(
                chunk.id(), "chat.completion.chunk", Instant.now().getEpochSecond(), model, List.of(choice),
                chunk.initialUsage() != null ? toDto(chunk.initialUsage()) : chunk.usage() == null ? null : toDto(chunk.usage()));
    }

    private static String reasoningDelta(ThinkingBlock delta) {
        return delta == null || delta.isRedacted() ? null : delta.thinking();
    }

    private static List<ThinkingBlockDto> thinkingBlockDelta(ThinkingBlock delta) {
        if (delta == null || (!delta.isRedacted() && delta.signature() == null)) {
            return null;
        }
        return List.of(toDto(new ThinkingBlock(delta.type(), null, delta.signature(), delta.data())));
    }

    private ToolCallDto toToolCallFragment(ToolCallDelta delta) {
        boolean introducesTheCall = delta.id() != null || delta.functionName() != null;
        return new ToolCallDto(
                delta.index(),
                delta.id(),
                introducesTheCall ? "function" : null,
                new FunctionCallDto(delta.functionName(), delta.argumentsFragment()));
    }

    public String toJson(Object value) {
        return sseJsonMapper.writeValueAsString(value);
    }

    /** F4.1/F4.2: reconstructs a stored cache hit's body back into the response DTO, for a hit to look identical to a fresh response. */
    public ChatCompletionResponseDto responseFromJson(String json) {
        return sseJsonMapper.readValue(json, ChatCompletionResponseDto.class);
    }
}
