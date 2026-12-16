import * as Context from "effect/Context";
import type * as Effect from "effect/Effect";
import type { McpSchema } from "effect/ai";

/** Progress notifications on the MCP call the current fiber handles, delivered on its response. */
export class McpProgress extends Context.Service<
  McpProgress,
  {
    readonly notify: (
      notification: (typeof McpSchema.ProgressNotification.payloadSchema)["Type"],
    ) => Effect.Effect<void>;
  }
>()("t3/mcp/McpProgress") {}
