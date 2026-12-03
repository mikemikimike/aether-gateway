package com.aether.gateway.proxy.web;

import com.aether.gateway.core.domain.ProviderResponse.StreamChunk;
import com.aether.gateway.core.domain.pii.PiiVault;
import com.aether.gateway.core.domain.pii.StreamingRestorer;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

import java.util.List;
import java.util.concurrent.atomic.AtomicReference;

final class PiiResponseRestorer {

    private PiiResponseRestorer() {
    }

    static ChatCompletionResponseDto restore(ChatCompletionResponseDto dto, PiiVault vault) {
        if (vault.isEmpty()) {
            return dto;
        }
        List<ChoiceDto> choices = dto.choices().stream()
                .map(choice -> new ChoiceDto(choice.index(), restore(choice.message(), vault), choice.finishReason()))
                .toList();
        return new ChatCompletionResponseDto(dto.id(), dto.object(), dto.created(), dto.model(), choices, dto.usage());
    }

    private static ChatMessageDto restore(ChatMessageDto message, PiiVault vault) {
        List<ToolCallDto> toolCalls = message.toolCalls() == null ? null : message.toolCalls().stream()
                .map(call -> new ToolCallDto(call.index(), call.id(), call.type(), restore(call.function(), vault)))
                .toList();
        return new ChatMessageDto(message.role(), vault.restore(message.content()), toolCalls, message.toolCallId());
    }

    private static FunctionCallDto restore(FunctionCallDto function, PiiVault vault) {
        return function == null ? null : new FunctionCallDto(function.name(), vault.restoreJson(function.arguments()));
    }

    static Flux<StreamChunk> restore(Flux<StreamChunk> chunks, PiiVault vault) {
        if (vault.isEmpty()) {
            return chunks;
        }
        return Flux.defer(() -> {
            AtomicReference<StreamingRestorer> state = new AtomicReference<>(StreamingRestorer.of(vault));
            AtomicReference<StreamChunk> lastSeen = new AtomicReference<>();
            return chunks
                    .map(chunk -> {
                        lastSeen.set(chunk);
                        StreamingRestorer.Step step = state.get().accept(chunk.deltaContent());
                        String text = chunk.last() ? step.emitted() + step.next().flush() : step.emitted();
                        state.set(chunk.last() ? StreamingRestorer.of(vault) : step.next());
                        return withContent(chunk, text);
                    })
                    .concatWith(Mono.fromSupplier(() -> state.get().flush())
                            .filter(rest -> !rest.isEmpty() && lastSeen.get() != null)
                            .map(rest -> new StreamChunk(lastSeen.get().id(), lastSeen.get().index() + 1, rest, false)));
        });
    }

    private static StreamChunk withContent(StreamChunk chunk, String content) {
        return new StreamChunk(chunk.id(), chunk.index(), content, chunk.last(), chunk.toolCallDeltas(), chunk.finishReason(), chunk.usage(), chunk.initialUsage());
    }
}
