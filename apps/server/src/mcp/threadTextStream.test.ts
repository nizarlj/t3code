import { describe, expect, it } from "@effect/vitest";
import {
  MessageId,
  NodeId,
  type OrchestrationV2TurnItem,
  type OrchestratorMcpThreadTextChunk,
  RunId,
  ThreadId,
  TurnItemId,
} from "@t3tools/contracts";
import * as DateTime from "effect/DateTime";

import { withoutWebhookUrlToken } from "../scheduledTasks/webhookUrlToken.ts";
import { makeThreadTextChunker } from "./threadTextStream.ts";

const NOW = DateTime.makeUnsafe("2026-12-16T12:00:00.000Z");
const runId = RunId.make("run-text-stream");
const base = {
  threadId: ThreadId.make("thread-text-stream"),
  runId,
  nodeId: NodeId.make("node-text-stream"),
  providerThreadId: null,
  providerTurnId: null,
  nativeItemRef: null,
  parentItemId: null,
  ordinal: 1,
  title: null,
  startedAt: NOW,
  completedAt: null,
  updatedAt: NOW,
};

const reply = (text: string, streaming = true, id = "reply"): OrchestrationV2TurnItem => ({
  ...base,
  id: TurnItemId.make(id),
  type: "assistant_message",
  status: streaming ? "running" : "completed",
  messageId: MessageId.make(`message-${id}`),
  text,
  streaming,
});

const reasoning = (text: string): OrchestrationV2TurnItem => ({
  ...base,
  id: TurnItemId.make("thinking"),
  type: "reasoning",
  status: "running",
  text,
  streaming: true,
});

/** What a client following the stream holds: text past a chunk's offset is replaced. */
const follow = (chunks: ReadonlyArray<OrchestratorMcpThreadTextChunk>) => {
  const held = new Map<string, string>();
  for (const chunk of chunks) {
    const have = held.get(chunk.itemId) ?? "";
    expect(chunk.offset).toBeLessThanOrEqual(have.length);
    held.set(chunk.itemId, have.slice(0, chunk.offset) + chunk.text);
  }
  return held;
};

describe("makeThreadTextChunker", () => {
  it("sends an item from where the client last stood, up to its final text", () => {
    const chunker = makeThreadTextChunker("messages");
    const chunks: Array<OrchestratorMcpThreadTextChunk> = [];

    expect(chunker.observe(reply("Hel"))).toBe(true);
    expect(chunker.observe(reply("Hello"))).toBe(true);
    chunks.push(...chunker.take());
    expect(chunker.observe(reply("Hello"))).toBe(false);
    expect(chunker.take()).toEqual([]);
    chunker.observe(reply("Hello, wor"));
    chunks.push(...chunker.take());
    chunker.observe(reply("Hello, world.", false));
    chunks.push(...chunker.take());

    expect(chunks).toEqual([
      { itemId: "reply", runId, type: "assistant_message", offset: 0, text: "Hello" },
      { itemId: "reply", runId, type: "assistant_message", offset: 5, text: ", wor" },
      {
        itemId: "reply",
        runId,
        type: "assistant_message",
        offset: 10,
        text: "ld.",
        done: true,
      },
    ]);
    // A finished item seen again sends nothing.
    expect(chunker.observe(reply("Hello, world.", false))).toBe(false);
  });

  it("streams only what the matching thread read view shows", () => {
    const omitted: OrchestrationV2TurnItem = {
      ...base,
      id: TurnItemId.make("deduped"),
      type: "assistant_message",
      status: "running",
      messageId: MessageId.make("message-deduped"),
      text: "",
      textOmitted: true,
      streaming: true,
    };

    const messages = makeThreadTextChunker("messages");
    expect(messages.observe(reasoning("Thinking"))).toBe(false);
    expect(messages.observe(omitted)).toBe(false);

    const activity = makeThreadTextChunker("activity");
    activity.observe(reasoning("Thinking"));
    expect(activity.take()).toMatchObject([{ itemId: "thinking", type: "reasoning" }]);
  });

  it("keeps offsets in the redacted text a read returns", () => {
    const url = "https://example.test/api/hooks/task-1/secret-token-value";
    const steps = ["See ", `See ${url.slice(0, 38)}`, `See ${url}`, `See ${url} now.`];
    const chunker = makeThreadTextChunker("messages");
    const chunks: Array<OrchestratorMcpThreadTextChunk> = [];
    for (const [index, text] of steps.entries()) {
      chunker.observe(reply(text, index < steps.length - 1));
      chunks.push(...chunker.take());
    }

    const final = withoutWebhookUrlToken(steps.at(-1)!);
    expect(final).not.toContain("secret-token-value");
    expect(chunks.map((chunk) => chunk.text).join("")).not.toContain("secret");
    expect(follow(chunks).get("reply")).toBe(final);
  });

  it("restarts a rewritten item at its first changed character, never inside a pair", () => {
    const chunker = makeThreadTextChunker("messages");
    chunker.observe(reply("Ready 😀 go"));
    const first = chunker.take();
    chunker.observe(reply("Ready 😃 go"));
    const rewrite = chunker.take();
    chunker.observe(reply("Ready", false));
    const cut = chunker.take();

    // Both emoji share their high surrogate; the chunk restarts before it.
    expect(rewrite).toMatchObject([{ offset: 6, text: "😃 go" }]);
    expect(cut).toMatchObject([{ offset: 5, text: "", done: true }]);
    expect(follow([...first, ...rewrite, ...cut]).get("reply")).toBe("Ready");
  });
});
