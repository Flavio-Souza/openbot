import { existsSync } from "node:fs";
import { logEntry, serveFakeAcpAgent } from "../acp-agent";

const release = process.env.FAKE_RELEASE_FILE ?? "";
let sessions = 0;

// Keeps `session/prompt` open: it streams text, then waits for the test to create the release file.
serveFakeAcpAgent({
  initialize: (request, peer) =>
    peer.reply(request, {
      protocolVersion: 1,
      agentInfo: { name: "fake-streaming-agent", version: "1.0.0" },
      agentCapabilities: { loadSession: true },
    }),
  "session/new": (request, peer) => {
    sessions += 1;
    peer.reply(request, {
      sessionId: `ses-${process.pid}-${sessions}`,
      models: { availableModels: [{ modelId: "quick", name: "Quick" }], currentModelId: "quick" },
    });
  },
  "session/prompt": (request, peer) => {
    const sessionId = request.params.sessionId ?? "";
    peer.say(sessionId, "Working on it. ");
    logEntry({ event: "streamed", sessionId });
    const timer = setInterval(() => {
      if (!existsSync(release)) return;
      clearInterval(timer);
      peer.say(sessionId, "Done.");
      peer.reply(request, { stopReason: "end_turn" });
      logEntry({ event: "prompt-returned", sessionId });
    }, 25);
  },
});
