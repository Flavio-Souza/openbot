import assert from "node:assert/strict";
import { mkdir, mkdtemp, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join, resolve } from "node:path";
import { customAgentFlavor } from "../src/backend/acp-flavor";
import type { AgentClient } from "../src/backend/agent-client";
import { runCauseEffect } from "../src/backend/effect-boundary";
import { type AppServerNotification, getRecord, getString, isRecord } from "../src/backend/protocol";
import { requireProviderDriver } from "../src/backend/provider-drivers";
import { CustomAgentStore } from "../src/main/custom-agent-store";
import { installFakeAgent, readJsonl, startThread, stopClients, xorCipher } from "./provider-fakes/host";

const OUT = resolve(import.meta.dirname, "../.openbot-build/custom-acp-stream-answer-e2e");
const TIMEOUT_MS = 20_000;

interface LogEntry {
  event: string;
}

interface Report {
  passed: boolean;
  flavor?: { custom: boolean; named: boolean; provisionalAnswers: boolean | undefined };
  streamed?: { delta: string; promptReturnedAtDelta: boolean; reply: string; status: string | null };
}

const root = await mkdtemp(join(tmpdir(), "openbot-custom-acp-stream-answer-e2e-"));
const report: Report = { passed: false };
const clients: AgentClient[] = [];

async function waitFor(label: string, ready: () => boolean | Promise<boolean>): Promise<void> {
  const deadline = Date.now() + TIMEOUT_MS;
  while (!(await ready())) {
    if (Date.now() > deadline) throw new Error(`Timed out waiting for ${label}.`);
    await new Promise((settle) => setTimeout(settle, 25));
  }
}

try {
  // custom flavor has streamAnswerBeforePromptReturns
  assert.equal(customAgentFlavor("/opt/bin/some-custom-agent").streamAnswerBeforePromptReturns, true);
  assert.equal(customAgentFlavor("kimi").streamAnswerBeforePromptReturns, true, "A named custom flavor keeps it.");

  const executable = join(root, "bin", "fake-acp-agent");
  const workspace = join(root, "workspace");
  const log = join(root, "stream.jsonl");
  const release = join(root, "release");
  await mkdir(workspace);
  await installFakeAgent(executable, "custom-acp-stream");

  const store = new CustomAgentStore({ path: join(root, "custom-agents.json"), cipher: xorCipher });
  await runCauseEffect(store.load());
  await runCauseEffect(
    store.save({
      id: "stream",
      name: "Stream",
      command: executable,
      args: [],
      env: [
        { name: "FAKE_LOG", value: log },
        { name: "FAKE_RELEASE_FILE", value: release },
      ],
      usagePrompt: null,
    }),
  );

  const driver = requireProviderDriver("acp");
  const cli = await runCauseEffect(driver.resolveCli());
  const client = driver.createClient(
    cli,
    TIMEOUT_MS,
    { apiKey: () => null, customProviders: () => [], mcpServers: () => [], customAgents: () => store.configs() },
    undefined,
  );
  clients.push(client);
  client.start();
  report.flavor = {
    custom: true,
    named: true,
    provisionalAnswers: client.provisionalAnswers,
  };
  assert.equal(client.provisionalAnswers, true, "A channel waits for a custom agent's streaming row to complete.");

  // a custom agent's agent_message_chunk emits item/agentMessage/delta before session/prompt resolves
  const thread = await startThread(client, {
    model: "stream/quick",
    cwd: workspace,
    runtimeWorkspaceRoots: [workspace],
  });
  const deltas: string[] = [];
  let reply = "";
  let status: string | null = null;
  const onNotification = (notification: AppServerNotification) => {
    if (getString(notification.params, "threadId") !== thread) return;
    if (notification.method === "item/agentMessage/delta") deltas.push(getString(notification.params, "delta") ?? "");
    if (notification.method === "item/completed" && isRecord(notification.params))
      reply += getString(notification.params.item, "text") ?? "";
    if (notification.method === "turn/completed") status = getString(getRecord(notification.params, "turn"), "status");
  };
  client.on("notification", onNotification);
  await runCauseEffect(
    client.request(
      "turn/start",
      { threadId: thread, model: "stream/quick", input: [{ type: "text", text: "work", text_elements: [] }] },
      (value) => value,
    ),
  );
  await waitFor("the first delta", () => deltas.length > 0);
  const promptReturnedAtDelta = (await readJsonl<LogEntry>(log)).some((entry) => entry.event === "prompt-returned");
  assert.equal(promptReturnedAtDelta, false, "The agent still holds session/prompt open.");
  assert.equal(status, null, "The turn is still running when the first delta arrives.");
  assert.equal(deltas[0], "Working on it. ");

  await writeFile(release, "go");
  await waitFor("the turn to complete", () => status !== null);
  client.off("notification", onNotification);
  assert.equal(status, "completed");
  assert.equal(reply, "Working on it. Done.");
  report.streamed = { delta: deltas[0] ?? "", promptReturnedAtDelta, reply, status };

  report.passed = true;
} finally {
  await stopClients(clients);
  await rm(root, { recursive: true, force: true });
  await mkdir(OUT, { recursive: true });
  await writeFile(join(OUT, "report.json"), `${JSON.stringify(report, null, 2)}\n`);
  process.stdout.write(`${JSON.stringify(report, null, 2)}\n`);
}
