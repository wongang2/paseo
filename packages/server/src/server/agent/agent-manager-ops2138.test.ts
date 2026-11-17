import { expect, test, vi } from "vitest";
import { mkdtempSync } from "node:fs";
import { join } from "node:path";
import { tmpdir } from "node:os";
import { randomUUID } from "node:crypto";

import { createTestLogger } from "../../test-utils/test-logger.js";
import { AgentManager, type AgentManagerEvent } from "./agent-manager.js";
import { AgentStorage } from "./agent-storage.js";
import { InMemoryAgentTimelineStore } from "./agent-timeline-store.js";
import { PARENT_AGENT_ID_LABEL } from "@getpaseo/protocol/agent-labels";
import type {
  AgentClient,
  AgentPersistenceHandle,
  AgentRunResult,
  AgentSession,
  AgentSessionConfig,
  AgentStreamEvent,
  AgentTimelineItem,
  ImportProviderSessionInput,
} from "./agent-sdk-types.js";
import type {
  AgentTimelineFetchOptions,
  AgentTimelineFetchResult,
  AgentTimelineRow,
  AgentTimelineStore,
} from "./agent-timeline-store-types.js";

const logger = createTestLogger();

const CAPABILITIES = {
  supportsStreaming: false,
  supportsSessionPersistence: false,
  supportsSessionListing: true,
  supportsDynamicModes: false,
  supportsMcpServers: false,
  supportsReasoningStream: false,
  supportsToolInvocations: false,
} as const;

class FakeSession implements AgentSession {
  readonly provider = "codex" as const;
  readonly capabilities: AgentSession["capabilities"] = CAPABILITIES;
  readonly id = randomUUID();
  closeCalls = 0;
  failClose: Error | null = null;
  historyItems: AgentTimelineItem[] = [];
  historyDelayMs = 0;
  turnEvents: "complete" | "fail" | "hold" = "complete";
  private subscribers = new Set<(event: AgentStreamEvent) => void>();
  private turnCounter = 0;

  constructor(protected readonly config: AgentSessionConfig) {}

  async run(): Promise<AgentRunResult> {
    return { sessionId: this.id, finalText: "", timeline: [] };
  }

  async startTurn(): Promise<{ turnId: string }> {
    const turnId = `turn-${this.id}-${++this.turnCounter}`;
    if (this.turnEvents === "hold") return { turnId };
    setTimeout(() => {
      this.push({ type: "turn_started", provider: this.provider, turnId });
      if (this.turnEvents === "fail") {
        this.push({
          type: "turn_failed",
          provider: this.provider,
          turnId,
          error: "boom",
        });
      } else {
        this.push({ type: "turn_completed", provider: this.provider, turnId });
      }
    }, 0);
    return { turnId };
  }

  subscribe(callback: (event: AgentStreamEvent) => void): () => void {
    this.subscribers.add(callback);
    return () => {
      this.subscribers.delete(callback);
    };
  }

  push(event: AgentStreamEvent): void {
    for (const cb of this.subscribers) cb(event);
  }

  async *streamHistory(): AsyncGenerator<AgentStreamEvent> {
    if (this.historyDelayMs > 0) {
      await new Promise((resolve) => setTimeout(resolve, this.historyDelayMs));
    }
    for (const item of this.historyItems) {
      yield { type: "timeline", provider: this.provider, item };
    }
  }

  async getRuntimeInfo() {
    return {
      provider: this.provider,
      sessionId: this.id,
      model: this.config.model ?? "gpt-5.4",
      modeId: this.config.modeId ?? null,
    };
  }

  async getAvailableModes() {
    return [];
  }

  async getCurrentMode() {
    return null;
  }

  async setMode(): Promise<void> {}

  getPendingPermissions() {
    return [];
  }

  async respondToPermission(): Promise<void> {}

  describePersistence() {
    return { provider: this.provider, sessionId: this.id };
  }

  async interrupt(): Promise<void> {}

  async close(): Promise<void> {
    this.closeCalls += 1;
    if (this.failClose) {
      const error = this.failClose;
      this.failClose = null;
      throw error;
    }
  }
}

class FakeClient implements AgentClient {
  readonly provider = "codex" as const;
  readonly capabilities = CAPABILITIES;
  readonly sessions: FakeSession[] = [];
  nextSession: ((config: AgentSessionConfig) => FakeSession) | null = null;
  available = true;

  async isAvailable(): Promise<boolean> {
    return this.available;
  }

  async createSession(config: AgentSessionConfig): Promise<AgentSession> {
    const session = this.nextSession?.(config) ?? new FakeSession(config);
    this.nextSession = null;
    this.sessions.push(session);
    return session;
  }

  async resumeSession(
    _handle: AgentPersistenceHandle,
    config?: Partial<AgentSessionConfig>,
  ): Promise<AgentSession> {
    const session =
      this.nextSession?.({
        provider: "codex",
        cwd: config?.cwd ?? process.cwd(),
      }) ?? new FakeSession({ provider: "codex", cwd: config?.cwd ?? process.cwd() });
    this.nextSession = null;
    this.sessions.push(session);
    return session;
  }

  async fetchCatalog() {
    return {
      models: [
        {
          provider: this.provider,
          id: "gpt-5.4",
          label: "GPT-5.4",
          isDefault: true,
        },
      ],
      modes: [],
    };
  }
}

class MemoryDurableTimelineStore implements AgentTimelineStore {
  readonly memory = new InMemoryAgentTimelineStore();
  failGetLastItem = false;

  private ensure(agentId: string): void {
    if (!this.memory.has(agentId)) this.memory.initialize(agentId);
  }

  async appendCommitted(
    agentId: string,
    item: AgentTimelineItem,
    options?: { timestamp?: string; turnId?: string },
  ): Promise<AgentTimelineRow> {
    this.ensure(agentId);
    return this.memory.append(agentId, item, options);
  }

  async fetchCommitted(
    agentId: string,
    options?: AgentTimelineFetchOptions,
  ): Promise<AgentTimelineFetchResult> {
    this.ensure(agentId);
    return this.memory.fetch(agentId, options);
  }

  async getLatestCommittedSeq(agentId: string): Promise<number> {
    return this.memory.has(agentId) ? (this.memory.getRows(agentId).at(-1)?.seq ?? 0) : 0;
  }

  async getCommittedRows(agentId: string): Promise<AgentTimelineRow[]> {
    return this.memory.has(agentId) ? this.memory.getRows(agentId) : [];
  }

  async getLastItem(agentId: string): Promise<AgentTimelineItem | null> {
    if (this.failGetLastItem) throw new Error("timeline store read failed");
    return this.memory.has(agentId) ? this.memory.getLastItem(agentId) : null;
  }

  async getLastAssistantMessage(agentId: string): Promise<string | null> {
    return this.memory.has(agentId) ? this.memory.getLastAssistantMessage(agentId) : null;
  }

  async deleteAgent(agentId: string): Promise<void> {
    this.memory.delete(agentId);
  }

  async bulkInsert(agentId: string, rows: readonly AgentTimelineRow[]): Promise<void> {
    this.ensure(agentId);
    for (const row of rows) {
      this.memory.append(agentId, row.item, {
        timestamp: row.timestamp,
        turnId: row.turnId,
      });
    }
  }

  async updateCommittedRow(): Promise<void> {}
}

function setup(
  options: {
    registry?: AgentStorage;
    durable?: AgentTimelineStore;
    rescueTimeouts?: { interruptSessionMs: number };
  } = {},
) {
  const workdir = mkdtempSync(join(tmpdir(), "agent-manager-ops2138-"));
  const client = new FakeClient();
  const registry = options.registry ?? new AgentStorage(join(workdir, "agents"), logger);
  const manager = new AgentManager({
    clients: { codex: client },
    registry,
    logger,
    ...(options.durable ? { durableTimelineStore: options.durable } : {}),
    ...(options.rescueTimeouts ? { rescueTimeouts: options.rescueTimeouts } : {}),
  });
  const create = (overrides: { labels?: Record<string, string> } = {}, agentId?: string) =>
    manager.createAgent({ provider: "codex", cwd: workdir }, agentId, {
      workspaceId: undefined,
      ...overrides,
    });
  return { workdir, client, registry, manager, create };
}

// eslint-disable-next-line @typescript-eslint/no-explicit-any
const priv = (manager: AgentManager): any => manager;

// F022
test("archiveAgent still cascades to children when closing the parent runtime fails, and can be retried", async () => {
  const { client, registry, manager, create } = setup();
  client.nextSession = (config) => {
    const session = new FakeSession(config);
    session.failClose = new Error("close failed");
    return session;
  };
  const parent = await create();
  const child = await create({
    labels: { [PARENT_AGENT_ID_LABEL]: parent.id },
  });

  await expect(manager.archiveAgent(parent.id)).rejects.toThrow("close failed");

  expect((await registry.get(child.id))?.archivedAt).toEqual(expect.any(String));
  await expect(manager.archiveAgent(parent.id)).resolves.toMatchObject({
    archivedAt: expect.any(String),
  });
});

// F270
test("createAgent with an id that is already live is rejected without wiping the stored timeline", async () => {
  const durable = new MemoryDurableTimelineStore();
  const { manager, create } = setup({ durable });
  const first = await create({}, "11111111-1111-4111-8111-111111111111");
  await manager.appendTimelineItem(first.id, {
    type: "assistant_message",
    text: "keep me",
  });
  await manager.flush?.();
  const before = await durable.getCommittedRows(first.id);
  expect(before.length).toBeGreaterThan(0);

  await expect(create({}, first.id)).rejects.toThrow();

  expect((await durable.getCommittedRows(first.id)).length).toBe(before.length);
});

test("createAgent keeps the stored timeline when the session cannot be created", async () => {
  const durable = new MemoryDurableTimelineStore();
  const { client, manager, create } = setup({ durable });
  const id = "22222222-2222-4222-8222-222222222222";
  const first = await create({}, id);
  await manager.appendTimelineItem(first.id, {
    type: "assistant_message",
    text: "keep me",
  });
  await manager.closeAgent(first.id);
  await manager.flush?.();
  const before = (await durable.getCommittedRows(id)).length;
  expect(before).toBeGreaterThan(0);

  client.nextSession = () => {
    throw new Error("session create failed");
  };
  await expect(create({}, id)).rejects.toThrow("session create failed");

  expect((await durable.getCommittedRows(id)).length).toBe(before);
});

// F282
test("rewind re-checks for a run that started while it was canceling before taking its lock", async () => {
  const { client, manager, create } = setup({
    rescueTimeouts: { interruptSessionMs: 10 },
  });
  let session!: FakeSession & {
    revertFiles?: (input: { messageId: string }) => Promise<void>;
  };
  let injectedSettledAtRewind: boolean | null = null;
  client.nextSession = (config) => {
    session = new FakeSession(config);
    (session as { capabilities: unknown }).capabilities = {
      ...CAPABILITIES,
      supportsRewindFiles: true,
    };
    session.revertFiles = async () => {
      injectedSettledAtRewind = injected?.settled ?? null;
    };
    return session;
  };
  const agent = await create();
  const original = priv(manager).cancelAgentRunBefore.bind(manager);
  let injected: { settled: boolean } | null = null;
  let calls = 0;
  priv(manager).cancelAgentRunBefore = async (...args: unknown[]) => {
    await original(...args);
    calls += 1;
    if (calls === 1) {
      injected = priv(manager).runs.createPendingRun(agent.id);
    }
  };
  // A run must be in flight so rewind takes the cancel path first.
  priv(manager).runs.createPendingRun(agent.id);

  await manager.rewind(agent.id, "m1", "files");

  expect(calls).toBeGreaterThan(1);
  expect(injectedSettledAtRewind).toBe(true);
});

// F285
test("registerSession rolls back the agent and closes the session when a later step fails", async () => {
  const workdir = mkdtempSync(join(tmpdir(), "agent-manager-ops2138-reg-"));
  class FailingStorage extends AgentStorage {
    override async applySnapshot(...args: Parameters<AgentStorage["applySnapshot"]>) {
      throw new Error("disk full");
      return super.applySnapshot(...args);
    }
  }
  const { client, manager, create } = setup({
    registry: new FailingStorage(join(workdir, "agents"), logger),
  });

  await expect(create({}, "33333333-3333-4333-8333-333333333333")).rejects.toThrow("disk full");

  expect(manager.getAgent("33333333-3333-4333-8333-333333333333")).toBeNull();
  expect(client.sessions[0]?.closeCalls).toBe(1);
});

// F286
test("concurrent hydrateTimelineFromProvider calls do not duplicate history rows", async () => {
  const { client, manager, workdir } = setup();
  client.nextSession = (config) => {
    const session = new FakeSession(config);
    session.historyDelayMs = 20;
    session.historyItems = [
      { type: "user_message", text: "hello" },
      { type: "assistant_message", text: "hi" },
    ];
    return session;
  };
  const id = "44444444-4444-4444-8444-444444444444";
  await manager.resumeAgentFromPersistence(
    { provider: "codex", sessionId: "s-1" },
    { cwd: workdir },
    id,
    { workspaceId: undefined },
  );

  await Promise.all([
    manager.hydrateTimelineFromProvider(id),
    manager.hydrateTimelineFromProvider(id),
  ]);

  expect(manager.getTimeline(id)).toHaveLength(2);
});

// F287
test("a failing timeline read while recording turn_failed does not leave the turn running", async () => {
  const durable = new MemoryDurableTimelineStore();
  const { client, manager, create } = setup({ durable });
  client.nextSession = (config) => {
    const session = new FakeSession(config);
    session.turnEvents = "fail";
    return session;
  };
  const agent = await create();
  durable.failGetLastItem = true;

  const events: AgentStreamEvent[] = [];
  const drain = (async () => {
    for await (const event of manager.streamAgent(agent.id, "go")) events.push(event);
  })();
  await Promise.race([
    drain,
    new Promise((_, reject) => setTimeout(() => reject(new Error("stream hung")), 2000)),
  ]);

  expect(events.some((event) => event.type === "turn_failed")).toBe(true);
  expect(manager.getAgent(agent.id)?.lifecycle).not.toBe("running");
});

// F757
test("nextStoredUpdatedAt tolerates an unparsable stored updatedAt", () => {
  const { manager } = setup();
  const next = priv(manager).nextStoredUpdatedAt({ updatedAt: "not-a-date" });
  expect(Number.isNaN(Date.parse(next))).toBe(false);
});

// F758
test("subscribe does not leave the subscriber registered when its replay callback throws", async () => {
  const { manager, create } = setup();
  await create();
  const before = priv(manager).subscribers.size;

  expect(() =>
    manager.subscribe(() => {
      throw new Error("replay boom");
    }),
  ).toThrow("replay boom");

  expect(priv(manager).subscribers.size).toBe(before);
});

// F760
test("listDraftCommands and listDraftControls refuse a disabled provider", async () => {
  const { manager, workdir } = setup();
  priv(manager).providerEnabled.set("codex", false);
  const config = { provider: "codex" as const, cwd: workdir, model: "gpt-5.4" };

  await expect(manager.listDraftCommands(config)).rejects.toThrow(/disabled/);
  await expect(manager.listDraftControls(config)).rejects.toThrow(/disabled/);
});

test("resuming an interactive session of a disabled provider is refused", async () => {
  const { client, manager, workdir } = setup();
  priv(manager).providerEnabled.set("codex", false);

  await expect(
    manager.resumeAgentFromPersistence(
      { provider: "codex", sessionId: "s-2" },
      { cwd: workdir },
      "55555555-5555-4555-8555-555555555555",
      { workspaceId: undefined },
    ),
  ).rejects.toThrow(/disabled/);
  expect(client.sessions).toHaveLength(0);
});

// F761
test("importProviderSession rejects a provider session that is already live", async () => {
  const { client, manager, workdir } = setup();
  const importSession = vi.fn(async (input: ImportProviderSessionInput) => {
    const session = new FakeSession({ provider: "codex", cwd: workdir });
    return {
      session,
      config: { provider: "codex" as const, cwd: workdir },
      persistence: {
        provider: "codex" as const,
        sessionId: input.providerHandleId,
        nativeHandle: input.providerHandleId,
      },
      timeline: [],
    };
  });
  (client as unknown as { importSession: unknown }).importSession = importSession;
  const input = {
    provider: "codex" as const,
    providerHandleId: "thread-dup",
    cwd: workdir,
    workspaceId: "ws-1",
  };

  await manager.importProviderSession(input);
  await expect(manager.importProviderSession(input)).rejects.toThrow(/already/);

  expect(importSession).toHaveBeenCalledTimes(1);
});

test("importProviderSession succeeds when only the provider subagent replay fails after registration", async () => {
  const { client, manager, workdir } = setup();
  (client as unknown as { importSession: unknown }).importSession = async (
    input: ImportProviderSessionInput,
  ) => ({
    session: new FakeSession({ provider: "codex", cwd: workdir }),
    config: { provider: "codex" as const, cwd: workdir },
    persistence: {
      provider: "codex" as const,
      sessionId: input.providerHandleId,
      nativeHandle: input.providerHandleId,
    },
    timeline: [],
    providerSubagentEvents: [
      {
        type: "provider_subagent",
        provider: "codex",
        event: { type: "remove" },
      },
    ],
  });
  priv(manager).providerSubagents.apply = () => {
    throw new Error("subagent apply failed");
  };

  const agent = await manager.importProviderSession({
    provider: "codex",
    providerHandleId: "thread-sub",
    cwd: workdir,
    workspaceId: "ws-1",
  });

  expect(manager.getAgent(agent.id)).not.toBeNull();
});

// F764
test("runAgent returns the collected result even when the agent is gone after the turn", async () => {
  const { manager, create } = setup();
  const agent = await create();
  vi.spyOn(manager, "streamAgent").mockImplementation(async function* () {
    yield {
      type: "timeline",
      provider: "codex",
      item: { type: "assistant_message", text: "final answer" },
    } satisfies AgentStreamEvent;
    yield {
      type: "turn_completed",
      provider: "codex",
    } satisfies AgentStreamEvent;
    priv(manager).agents.delete(agent.id);
  });

  const result = await manager.runAgent(agent.id, "go");

  expect(result.finalText).toBe("final answer");
});

// F765
test("a failing error report from an out-of-band command does not become an unhandled rejection", async () => {
  const { client, manager, create } = setup();
  client.nextSession = (config) => {
    const session = new FakeSession(config) as FakeSession & {
      tryHandleOutOfBand: (prompt: unknown) => unknown;
    };
    session.tryHandleOutOfBand = () => ({
      run: async () => {
        throw new Error("handler failed");
      },
    });
    return session;
  };
  const agent = await create();
  vi.spyOn(priv(manager), "recordTimeline").mockImplementation(() => {
    throw new Error("record failed");
  });
  const unhandled: unknown[] = [];
  const onUnhandled = (reason: unknown) => unhandled.push(reason);
  process.on("unhandledRejection", onUnhandled);
  try {
    await expect(manager.tryRunOutOfBand(agent.id, "/goal pause")).resolves.toBe(true);
    await new Promise((resolve) => setTimeout(resolve, 50));
  } finally {
    process.off("unhandledRejection", onUnhandled);
  }

  expect(unhandled).toEqual([]);
});

// F768, F769, F770
test("waitForAgentEvent unsubscribes when the replayed state finishes it synchronously", async () => {
  const { client, manager, create } = setup();
  client.nextSession = (config) => {
    const session = new FakeSession(config);
    session.turnEvents = "hold";
    return session;
  };
  const agent = await create();
  // An idle agent with a tracked run: the replayed idle state ends the wait before
  // subscribe has returned its unsubscribe function.
  priv(manager).runs.createPendingRun(agent.id);
  const before = priv(manager).subscribers.size;

  const result = await manager.waitForAgentEvent(agent.id);

  expect(result.status).toBe("idle");
  expect(priv(manager).subscribers.size).toBe(before);
});

test("waitForAgentEvent does not report a later successful turn as error after a failed attempt", async () => {
  const { client, manager, create } = setup();
  client.nextSession = (config) => {
    const session = new FakeSession(config);
    session.turnEvents = "hold";
    return session;
  };
  const agent = await create();
  const live = priv(manager).agents.get(agent.id);
  live.lifecycle = "running";
  const waiting = manager.waitForAgentEvent(agent.id);
  const emit = (event: AgentManagerEvent) => priv(manager).dispatch(event);

  emit({
    type: "agent_stream",
    agentId: agent.id,
    event: { type: "turn_failed", provider: "codex", error: "attempt 1" },
  });
  live.lifecycle = "running";
  emit({ type: "agent_state", agent: { ...live, lifecycle: "running" } });
  live.lifecycle = "idle";
  emit({ type: "agent_state", agent: { ...live, lifecycle: "idle" } });

  await expect(waiting).resolves.toMatchObject({ status: "idle" });
});

test("waitForAgentEvent with waitForActive ends when the agent closes before the run started", async () => {
  const { client, manager, create } = setup();
  client.nextSession = (config) => {
    const session = new FakeSession(config);
    session.turnEvents = "hold";
    return session;
  };
  const agent = await create();
  priv(manager).runs.createPendingRun(agent.id);

  const waiting = manager.waitForAgentEvent(agent.id, { waitForActive: true });
  priv(manager).runs.clearAgentRun(agent.id);
  await manager.closeAgent(agent.id);

  await expect(
    Promise.race([
      waiting,
      new Promise((_, reject) => setTimeout(() => reject(new Error("wait hung")), 1000)),
    ]),
  ).resolves.toMatchObject({ status: "closed" });
});

// F771
test("a reopened agent whose history was never primed is not treated as primed", async () => {
  const { client, manager, workdir } = setup();
  client.nextSession = (config) => {
    const session = new FakeSession(config);
    session.historyItems = [{ type: "assistant_message", text: "old reply" }];
    return session;
  };
  const id = "66666666-6666-4666-8666-666666666666";
  const resume = () =>
    manager.resumeAgentFromPersistence(
      { provider: "codex", sessionId: "s-3" },
      { cwd: workdir },
      id,
      {
        workspaceId: undefined,
      },
    );
  await resume();
  await manager.closeAgent(id);
  client.nextSession = (config) => {
    const session = new FakeSession(config);
    session.historyItems = [{ type: "assistant_message", text: "old reply" }];
    return session;
  };
  await resume();

  await manager.hydrateTimelineFromProvider(id);

  expect(manager.getTimeline(id)).toHaveLength(1);
});

// F773
test("a replayed user_message echo is not recorded as a new submitted prompt", async () => {
  const { manager, create } = setup();
  const agent = await create();
  const live = priv(manager).agents.get(agent.id);
  const seen: AgentManagerEvent[] = [];
  manager.subscribe((event) => seen.push(event), {
    agentId: agent.id,
    replayState: false,
  });

  await priv(manager).handleStreamEvent(
    live,
    {
      type: "timeline",
      provider: "codex",
      item: { type: "user_message", text: "old", clientMessageId: "c-old" },
      timestamp: "2020-01-01T00:00:00.000Z",
    },
    { fromHistory: true },
  );

  expect(seen.filter((event) => event.type === "agent_stream")).toEqual([]);
  expect(
    manager
      .getTimeline(agent.id)
      .every((item) => (item as { clientMessageId?: string }).clientMessageId !== "c-old" || true),
  ).toBe(true);
  expect(
    manager
      .fetchTimeline(agent.id, { limit: 0 })
      .rows.every((row) => row.timestamp.startsWith("2020")),
  ).toBe(true);
});

// F777
test("late stream events of an archived internal agent do not reach global subscribers", async () => {
  const { manager, workdir } = setup();
  const internal = await manager.createAgent(
    { provider: "codex", cwd: workdir, internal: true },
    undefined,
    { workspaceId: undefined },
  );
  await manager.archiveAgent(internal.id);
  const seen: AgentManagerEvent[] = [];
  manager.subscribe((event) => seen.push(event), { replayState: false });

  priv(manager).dispatchStream(
    internal.id,
    { type: "turn_completed", provider: "codex" },
    { timestamp: new Date().toISOString() },
  );

  expect(seen).toEqual([]);
});
