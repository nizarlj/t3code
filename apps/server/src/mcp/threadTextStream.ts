import {
  ORCHESTRATOR_MCP_TEXT_STREAM_META_KEY,
  type OrchestrationV2TurnItem,
  type OrchestratorMcpThreadTextChunk,
  OrchestratorMcpThreadTextView,
  type TurnItemId,
} from "@t3tools/contracts";
import * as Effect from "effect/Effect";
import * as Option from "effect/Option";
import * as Schema from "effect/Schema";
import { McpSchema } from "effect/ai";

import { withoutWebhookUrlToken } from "../scheduledTasks/webhookUrlToken.ts";
import * as McpProgress from "./McpProgress.ts";

/** What a `t3_thread_wait` call streams, and where its chunks go. */
export interface ThreadTextStream {
  readonly view: OrchestratorMcpThreadTextView;
  readonly emit: (chunks: ReadonlyArray<OrchestratorMcpThreadTextChunk>) => Effect.Effect<void>;
}

type StreamedItem = Extract<
  OrchestrationV2TurnItem,
  { readonly type: OrchestratorMcpThreadTextChunk["type"] }
>;

// t3_thread_read's `messages` view shows plans with messages; `activity` adds reasoning.
const STREAMED_TYPES: Record<
  OrchestratorMcpThreadTextView,
  ReadonlySet<OrchestrationV2TurnItem["type"]>
> = {
  messages: new Set(["assistant_message", "proposed_plan"]),
  activity: new Set(["assistant_message", "proposed_plan", "reasoning"]),
};

function streamedText(item: StreamedItem): string | undefined {
  if (item.type === "proposed_plan") return item.markdown;
  return item.textOmitted === true ? undefined : item.text;
}

const MAX_TRACKED_ITEMS = 32;

interface TrackedItem {
  readonly runId: OrchestratorMcpThreadTextChunk["runId"];
  readonly type: OrchestratorMcpThreadTextChunk["type"];
  latest: string;
  sent: string;
  done: boolean;
  dirty: boolean;
}

function commonPrefixLength(left: string, right: string): number {
  if (right.startsWith(left)) return left.length;
  const max = Math.min(left.length, right.length);
  let index = 0;
  while (index < max && left.charCodeAt(index) === right.charCodeAt(index)) index++;
  return index;
}

const isHighSurrogate = (code: number) => code >= 0xd800 && code <= 0xdbff;

/**
 * Turns streaming turn items into chunks in `t3_thread_read` coordinates: the same item ids and
 * the same redacted text, so a client can check each `offset` and read a gap back.
 */
export function makeThreadTextChunker(view: OrchestratorMcpThreadTextView) {
  const types = STREAMED_TYPES[view];
  const isStreamed = (item: OrchestrationV2TurnItem): item is StreamedItem => types.has(item.type);
  const items = new Map<TurnItemId, TrackedItem>();
  return {
    /** Records the item's latest text; true when there is something new to send. */
    observe(item: OrchestrationV2TurnItem): boolean {
      if (!isStreamed(item)) return false;
      const text = streamedText(item);
      if (text === undefined) return false;
      const latest = withoutWebhookUrlToken(text);
      const done = !item.streaming;
      const tracked = items.get(item.id);
      if (tracked === undefined) {
        if (items.size >= MAX_TRACKED_ITEMS) items.delete(items.keys().next().value!);
        items.set(item.id, {
          runId: item.runId,
          type: item.type,
          latest,
          sent: "",
          done,
          dirty: true,
        });
        return true;
      }
      if (tracked.latest === latest && tracked.done === done) return false;
      tracked.latest = latest;
      tracked.done = done;
      tracked.dirty = true;
      return true;
    },
    /** What changed since the last call, one chunk per item. */
    take(): Array<OrchestratorMcpThreadTextChunk> {
      const chunks: Array<OrchestratorMcpThreadTextChunk> = [];
      for (const [itemId, tracked] of items) {
        if (!tracked.dirty) continue;
        tracked.dirty = false;
        let offset = commonPrefixLength(tracked.sent, tracked.latest);
        // A rewrite that keeps half of an emoji would split it across chunks.
        if (offset > 0 && offset < tracked.latest.length) {
          if (isHighSurrogate(tracked.latest.charCodeAt(offset - 1))) offset -= 1;
        }
        const unchanged = offset === tracked.sent.length && offset === tracked.latest.length;
        tracked.sent = tracked.latest;
        if (unchanged && !tracked.done) continue;
        chunks.push({
          itemId,
          runId: tracked.runId,
          type: tracked.type,
          offset,
          text: tracked.latest.slice(offset),
          ...(tracked.done ? { done: true as const } : {}),
        });
      }
      return chunks;
    },
  };
}

const isTextView = Schema.is(OrchestratorMcpThreadTextView);
const isProgressToken = Schema.is(McpSchema.ProgressToken);

/**
 * The text stream this MCP call asked for in its `_meta`, sent as progress on the call itself.
 * Undefined unless the call names both a view and a `progressToken`.
 */
export const requestedThreadTextStream = Effect.gen(function* () {
  const meta = Option.getOrUndefined(
    yield* Effect.serviceOption(McpSchema.McpRequestContext),
  )?.requestMetadata;
  const view = meta?.[ORCHESTRATOR_MCP_TEXT_STREAM_META_KEY];
  const progressToken = meta?.progressToken;
  if (!isTextView(view) || !isProgressToken(progressToken)) return undefined;
  const { notify } = yield* McpProgress.McpProgress;
  let progress = 0;
  return {
    view,
    emit: (chunks) =>
      Effect.suspend(() =>
        notify({
          progressToken,
          progress: ++progress,
          _meta: { [ORCHESTRATOR_MCP_TEXT_STREAM_META_KEY]: { chunks } },
        }),
      ),
  } satisfies ThreadTextStream;
});
