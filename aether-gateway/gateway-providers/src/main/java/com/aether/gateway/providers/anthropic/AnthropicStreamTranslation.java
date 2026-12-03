package com.aether.gateway.providers.anthropic;

import com.aether.gateway.core.domain.ProviderResponse.StreamChunk;
import com.aether.gateway.core.domain.ThinkingBlock;
import com.aether.gateway.core.domain.ToolCallDelta;
import com.aether.gateway.core.domain.Usage;
import com.aether.gateway.providers.anthropic.wire.WireAnthropicStreamEvent;
import com.aether.gateway.providers.anthropic.wire.WireAnthropicUsage;
import reactor.core.publisher.Flux;

import java.util.HashMap;
import java.util.List;
import java.util.Map;

public final class AnthropicStreamTranslation {

    private AnthropicStreamTranslation() {
    }

    public static Flux<StreamChunk> chunks(Flux<WireAnthropicStreamEvent> events, String responseId) {
        return events
                .scan(State.initial(responseId), State::next)
                .mapNotNull(State::emitted);
    }

    private record State(
            String responseId,
            int nextIndex,
            Map<Integer, Integer> toolOrdinals,
            String stopReason,
            WireAnthropicUsage usage,
            StreamChunk emitted) {

        static State initial(String responseId) {
            return new State(responseId, 0, Map.of(), null, WireAnthropicUsage.NONE, null);
        }

        State next(WireAnthropicStreamEvent event) {
            return switch (event.type()) {
                case "message_start" -> event.message() != null && event.message().usage() != null
                        ? withUsage(event.message().usage()).silent()
                        : silent();
                case "content_block_start" -> contentBlockStart(event);
                case "content_block_delta" -> emit(contentDelta(event));
                case "message_delta" -> messageDelta(event);
                case "message_stop" -> emit(new StreamChunk(
                        responseId, nextIndex, "", true, List.of(),
                        AnthropicMessages.mapStopReason(stopReason), streamedUsage()));
                default -> silent();
            };
        }

        private State silent() {
            return new State(responseId, nextIndex, toolOrdinals, stopReason, usage, null);
        }

        private State emit(StreamChunk chunk) {
            StreamChunk withInitialUsage = nextIndex == 0 && !usage.isEmpty()
                    ? new StreamChunk(chunk.id(), chunk.index(), chunk.deltaContent(), chunk.last(), chunk.toolCallDeltas(),
                    chunk.finishReason(), chunk.usage(), usage.toUsage(), chunk.thinkingDelta())
                    : chunk;
            return new State(responseId, nextIndex + 1, toolOrdinals, stopReason, usage, withInitialUsage);
        }

        private State withUsage(WireAnthropicUsage latest) {
            return new State(responseId, nextIndex, toolOrdinals, stopReason, this.usage.overlaidWith(latest), emitted);
        }

        private State messageDelta(WireAnthropicStreamEvent event) {
            String reason = event.delta() != null && event.delta().stopReason() != null ? event.delta().stopReason() : stopReason;
            State withReason = new State(responseId, nextIndex, toolOrdinals, reason, usage, null);
            return event.usage() != null ? withReason.withUsage(event.usage()) : withReason;
        }

        private State contentBlockStart(WireAnthropicStreamEvent event) {
            var block = event.contentBlock();
            if (block != null && "redacted_thinking".equals(block.type())) {
                return emit(StreamChunk.thinking(responseId, nextIndex, ThinkingBlock.redacted(block.data())));
            }
            return toolUseStart(event);
        }

        private State toolUseStart(WireAnthropicStreamEvent event) {
            var block = event.contentBlock();
            if (block == null || !"tool_use".equals(block.type())) {
                return silent();
            }
            int ordinal = toolOrdinals.size();
            var ordinals = new HashMap<>(toolOrdinals);
            ordinals.put(event.index(), ordinal);
            var delta = new ToolCallDelta(ordinal, block.id(), block.name(), "");
            StreamChunk chunk = new StreamChunk(responseId, nextIndex, "", false, List.of(delta), null);
            if (nextIndex == 0 && !usage.isEmpty()) {
                chunk = new StreamChunk(responseId, nextIndex, "", false, List.of(delta), null, null, usage.toUsage());
            }
            return new State(responseId, nextIndex + 1, Map.copyOf(ordinals), stopReason, usage, chunk);
        }

        private StreamChunk contentDelta(WireAnthropicStreamEvent event) {
            var delta = event.delta();
            if (delta != null && (delta.thinking() != null || delta.signature() != null)) {
                return StreamChunk.thinking(responseId, nextIndex, ThinkingBlock.thinking(delta.thinking(), delta.signature()));
            }
            if (delta != null && delta.partialJson() != null && toolOrdinals.containsKey(event.index())) {
                var fragment = new ToolCallDelta(toolOrdinals.get(event.index()), null, null, delta.partialJson());
                return new StreamChunk(responseId, nextIndex, "", false, List.of(fragment), null);
            }
            String text = delta != null && delta.text() != null ? delta.text() : "";
            return new StreamChunk(responseId, nextIndex, text, false);
        }

        private Usage streamedUsage() {
            return usage.isEmpty() ? null : usage.toUsage();
        }
    }
}
