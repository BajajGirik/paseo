import { afterEach, describe, expect, it } from "vitest";
import { DaemonConnectionError } from "@getpaseo/client/internal/daemon-client";
import type { AgentTimelineItem } from "@getpaseo/protocol/agent-types";
import type { AgentStreamEventPayload } from "@getpaseo/protocol/messages";
import {
  createSetAgentInitializing,
  fetchWithAgentInitialization,
} from "@/hooks/use-agent-initialization";
import type { CachedTimeline } from "@/runtime/replica-cache";
import { selectAgentTimelineState, useSessionStore } from "@/stores/session-store";
import type { StreamItem } from "@/types/stream";
import { afterPaintScheduler } from "@/utils/after-paint-scheduler";
import { type AgentStreamReducerEvent, MAX_WAITING_STREAM_EVENTS } from "./session-stream-reducers";
import {
  planTimelineTailFetch,
  type ProjectedTimelineForwardFetchPlan,
} from "./timeline-sync-plan";
import {
  createTimelineReplica,
  createViewedTimelineOwner,
  type TimelinePageResult,
  type TimelineResponseApplyOptions,
  type TimelineResponsePayload,
  type ViewedTimelineOwner,
} from "./viewed-timeline-sync";

const SERVER_ID = "arrival-order-host";
const AGENT_ID = "agent-1";
const EPOCH = "epoch-1";
const START = Date.parse("2026-12-24T10:00:00.000Z");

type Row = Pick<TimelineResponsePayload["entries"][number], "item" | "turnId"> & { seq: number };
type Entry = TimelineResponsePayload["entries"][number];

const at = (seq: number) => new Date(START + seq * 1000);
const prompt = (text: string): AgentTimelineItem => ({
  type: "user_message",
  text,
  messageId: `prompt-${text}`,
  clientMessageId: `sent-${text}`,
});
const thought = (text: string): AgentTimelineItem => ({ type: "reasoning", text });
const reply = (text: string, messageId?: string): AgentTimelineItem => ({
  type: "assistant_message",
  text,
  ...(messageId ? { messageId } : {}),
});
const tool = (callId: string): AgentTimelineItem => ({
  type: "tool_call",
  callId,
  name: "Read",
  status: "completed",
  error: null,
  detail: { type: "read", filePath: "/tmp/file.ts" },
});

function continues(previous: Entry, row: Row): boolean {
  if (previous.turnId !== row.turnId || previous.seqEnd + 1 !== row.seq) return false;
  if (previous.item.type === "reasoning") return row.item.type === "reasoning";
  return (
    previous.item.type === "assistant_message" &&
    row.item.type === "assistant_message" &&
    (row.item.messageId === undefined || row.item.messageId === previous.item.messageId)
  );
}

/** The daemon's side: one stored row per chunk, read back as merged rows. */
class DaemonHistory {
  private readonly rows: Row[] = [];
  private turnId = "turn-1";

  get end(): number {
    return this.rows.length;
  }

  startTurn(turnId: string): void {
    this.turnId = turnId;
  }

  record(...items: AgentTimelineItem[]): void {
    for (const item of items) this.rows.push({ seq: this.end + 1, item, turnId: this.turnId });
  }

  live(seq: number): AgentStreamReducerEvent {
    const { item, turnId } = this.rows[seq - 1]!;
    return {
      event: { type: "timeline", provider: "claude", turnId, item } as AgentStreamEventPayload,
      seq,
      epoch: EPOCH,
      timestamp: at(seq),
    };
  }

  /** What the daemon answers when it reads its history after storing row `storedEnd`. */
  page(
    request: ProjectedTimelineForwardFetchPlan,
    options: { storedEnd?: number; pageEnd?: number } = {},
  ): TimelineResponsePayload {
    const maxSeq = options.storedEnd ?? this.end;
    const limit = options.pageEnd ?? maxSeq;
    const after = request.direction === "after" ? request.cursor.seq : 0;
    const entries = this.project(maxSeq).filter(
      (entry) => entry.seqEnd > after && entry.seqStart <= limit,
    );
    // Rows are never cut, so a page ends with its last row.
    const pageEnd = Math.max(limit, ...entries.map((entry) => entry.seqEnd));
    return {
      requestId: "read",
      agentId: AGENT_ID,
      agent: null,
      direction: request.direction,
      projection: "projected",
      reset: false,
      epoch: EPOCH,
      window: { minSeq: 1, maxSeq, nextSeq: maxSeq + 1 },
      startCursor: pageEnd > after ? { epoch: EPOCH, seq: after + 1 } : null,
      endCursor: pageEnd > after ? { epoch: EPOCH, seq: pageEnd } : null,
      entries,
      error: null,
      hasNewer: pageEnd < maxSeq,
      hasOlder: after > 0,
      staleCursor: false,
      gap: false,
    };
  }

  project(maxSeq = this.end): Entry[] {
    const entries: Entry[] = [];
    for (const row of this.rows) {
      if (row.seq > maxSeq) break;
      const previous = entries.at(-1);
      const { item } = row;
      if (
        previous &&
        continues(previous, row) &&
        "text" in previous.item &&
        "text" in item &&
        (item.type === "assistant_message" || item.type === "reasoning")
      ) {
        previous.item = {
          ...previous.item,
          text: `${previous.item.text}${item.text}`,
        } as Entry["item"];
        previous.seqEnd = row.seq;
        previous.sourceSeqRanges = [{ startSeq: previous.seqStart, endSeq: row.seq }];
        continue;
      }
      entries.push({
        provider: "claude",
        item,
        turnId: row.turnId,
        timestamp: at(row.seq).toISOString(),
        seqStart: row.seq,
        seqEnd: row.seq,
        sourceSeqRanges: [{ startSeq: row.seq, endSeq: row.seq }],
        collapsed: [],
      });
    }
    return entries;
  }
}

const turnEnd = (turnId = "turn-1"): AgentStreamReducerEvent => ({
  event: { type: "turn_completed", provider: "claude", turnId } as AgentStreamEventPayload,
  seq: undefined,
  epoch: undefined,
  timestamp: new Date(START + 10_000_000),
});

interface PendingRead {
  request: ProjectedTimelineForwardFetchPlan;
  deliver(page: TimelineResponsePayload): void;
  fail(error: Error): void;
}

function describeItem(item: StreamItem): string {
  if (item.kind === "assistant_message") return `reply(${item.messageId ?? "-"}): ${item.text}`;
  if (item.kind === "thought") return `thought: ${item.text}`;
  if (item.kind === "user_message") return `prompt: ${item.text}`;
  if (item.kind === "tool_call") {
    return `tool: ${item.payload.source === "agent" ? `${item.payload.data.callId} ${item.payload.data.status}` : ""}`;
  }
  return item.kind;
}

function describeEntry({ item }: Entry): string {
  if (item.type === "assistant_message") return `reply(${item.messageId ?? "-"}): ${item.text}`;
  if (item.type === "reasoning") return `thought: ${item.text}`;
  if (item.type === "user_message") return `prompt: ${item.text}`;
  if (item.type === "tool_call") return `tool: ${item.callId} ${item.status}`;
  return item.type;
}

/** One device: its saved cache outlives the page, which can be reloaded. */
class Device {
  saved: CachedTimeline | undefined;
  readonly reads: PendingRead[] = [];
  readonly errors: unknown[] = [];
  owner!: ViewedTimelineOwner;

  open(): void {
    useSessionStore.getState().initializeSession(SERVER_ID, null);
    const setAgentInitializing = createSetAgentInitializing(
      SERVER_ID,
      useSessionStore.getState().setInitializingAgents,
    );
    const read = (
      request: ProjectedTimelineForwardFetchPlan,
      options?: TimelineResponseApplyOptions,
    ): Promise<TimelinePageResult> => {
      const owner = this.owner;
      return new Promise<TimelinePageResult>((resolve, reject) => {
        this.reads.push({
          request,
          deliver: (page) => {
            owner.flushStreamAgent(AGENT_ID);
            const outcome = owner.applyTimelineResponse(page, options);
            if (outcome === "stale") throw new Error("Unexpected stale page");
            resolve({ hasNewer: page.hasNewer, endCursor: page.endCursor, outcome });
          },
          fail: reject,
        });
      });
    };
    this.owner = createViewedTimelineOwner({
      serverId: SERVER_ID,
      replica: createTimelineReplica({
        serverId: SERVER_ID,
        storage: {
          readTimeline: async () => this.saved,
          readTimelineSync: () => this.saved ?? null,
          commitTimeline: (_serverId, _agentId, timeline) => (this.saved = timeline),
        },
        prepareAgent: async () => undefined,
      }),
      replaceDemandedAgentIds: () => undefined,
      applyTurnLiveness: () => undefined,
      ports: {
        afterPaint: afterPaintScheduler,
        canCheckFreshness: () => true,
        observe: () => ({ ready: Promise.resolve(), release: async () => undefined }),
        readCursor: () => {
          const timeline = this.timeline();
          return timeline.status === "synced" && timeline.range
            ? { epoch: timeline.range.epoch, endSeq: timeline.range.endSeq }
            : undefined;
        },
        fetchPage: (_agentId, request, options) =>
          fetchWithAgentInitialization({
            serverId: SERVER_ID,
            agentId: AGENT_ID,
            direction: request.direction,
            setAgentInitializing,
            fetch: () => read(request, options),
          }),
        fetchLatestTail: async () => {
          await read(planTimelineTailFetch());
        },
        reportError: (error) => this.errors.push(error),
      },
    });
    this.owner.setConnected(true);
    this.owner.replaceVisibleAgentIds("test", [AGENT_ID]);
  }

  reload(): void {
    this.owner.dispose();
    this.reads.length = 0;
    useSessionStore.getState().clearSession(SERVER_ID);
    this.open();
  }

  reconnect(): void {
    this.owner.setConnected(false);
    this.reads.length = 0;
    this.owner.setConnected(true);
  }

  live(...events: AgentStreamReducerEvent[]): void {
    for (const event of events) {
      this.owner.applyStreamEvent(AGENT_ID, event);
      this.owner.flushStreamAgent(AGENT_ID);
    }
  }

  async nextRead(): Promise<PendingRead> {
    for (let turn = 0; turn < 50; turn += 1) {
      const read = this.reads.shift();
      if (read) return read;
      await new Promise((resolve) => setTimeout(resolve, 0));
    }
    throw new Error("The chat asked for no history");
  }

  /** Answers every read the chat still asks for, until it reports itself current. */
  async settle(daemon: DaemonHistory): Promise<void> {
    for (let turn = 0; turn < 50; turn += 1) {
      await new Promise((resolve) => setTimeout(resolve, 0));
      const read = this.reads.shift();
      if (read) read.deliver(daemon.page(read.request));
      else if (this.owner.getAgentTimelineStatus(AGENT_ID) === "ready") return;
    }
    throw new Error("The chat never caught up");
  }

  timeline() {
    return selectAgentTimelineState(useSessionStore.getState().sessions[SERVER_ID], AGENT_ID);
  }

  items(): StreamItem[] {
    const session = useSessionStore.getState().sessions[SERVER_ID];
    return [
      ...(session?.agentStreamTail.get(AGENT_ID) ?? []),
      ...(session?.agentStreamHead.get(AGENT_ID) ?? []),
    ];
  }

  shown(): string[] {
    return this.items().map(describeItem);
  }
}

let device: Device;

const settled = () => new Promise((resolve) => setTimeout(resolve, 0));

afterEach(() => {
  device.owner.dispose();
  useSessionStore.getState().clearSession(SERVER_ID);
});

/** Screen and saved copy both equal the daemon's history, each row once under its own ID. */
function expectDaemonHistory(daemon: DaemonHistory): void {
  const expected = daemon.project().map(describeEntry);
  expect(device.shown()).toEqual(expected);
  const ids = device.items().map(({ id }) => id);
  expect(new Set(ids).size).toBe(ids.length);
  expect(device.saved?.items.map(describeItem)).toEqual(expected);
  expect(device.saved?.range).toMatchObject({ epoch: EPOCH, endSeq: daemon.end });
}

/** The chat was open and current up to the daemon's present history. */
async function openCurrentChat(daemon: DaemonHistory): Promise<void> {
  device = new Device();
  device.open();
  (await device.nextRead()).deliver(daemon.page(planTimelineTailFetch()));
  await device.settle(daemon);
}

/** Reloads, lets live rows in before the page that holds them, then streams the rest of the turn. */
async function reloadWithLiveRowsFirst(
  daemon: DaemonHistory,
  liveSeqs: number[],
  rest: AgentTimelineItem[] = [],
): Promise<void> {
  device.reload();
  const catchUp = await device.nextRead();
  device.live(...liveSeqs.map((seq) => daemon.live(seq)));
  catchUp.deliver(daemon.page(catchUp.request));
  for (const item of rest) {
    daemon.record(item);
    device.live(daemon.live(daemon.end));
  }
  device.live(turnEnd());
  await device.settle(daemon);
}

describe("reload while a turn streams", () => {
  it("keeps the thought and the whole reply when its last chunks arrive before the page (2026-12-24)", async () => {
    const daemon = new DaemonHistory();
    daemon.record(prompt("ask"));
    await openCurrentChat(daemon);
    daemon.record(thought("step 1 "), thought("step 2 "));
    daemon.record(...["one ", "two ", "three ", "four "].map((text) => reply(text, "reply-1")));

    await reloadWithLiveRowsFirst(daemon, [5, 6, 7], [reply("five", "reply-1")]);

    expectDaemonHistory(daemon);
  });

  it.each([
    ["with", "reply-1", "reply-2"],
    ["without", undefined, undefined],
  ])("shows an identical reply once per turn, %s message IDs (#7917)", async (_name, one, two) => {
    const daemon = new DaemonHistory();
    daemon.record(prompt("first"), reply("Done.", one), prompt("second"));
    await openCurrentChat(daemon);
    daemon.record(reply("Do", two), reply("ne.", two));

    await reloadWithLiveRowsFirst(daemon, [5]);

    expectDaemonHistory(daemon);
  });

  it("keeps a long reply whole after the turn ends (#7917)", async () => {
    const daemon = new DaemonHistory();
    daemon.record(prompt("ask"));
    await openCurrentChat(daemon);
    daemon.record(thought("thin"), thought("king"));
    daemon.record(reply("beginning ", "reply-1"), reply("middle ", "reply-1"));

    await reloadWithLiveRowsFirst(daemon, [5], [reply("end", "reply-1")]);

    expectDaemonHistory(daemon);
  });

  it("extends a cached partial reply once (#7089)", async () => {
    const daemon = new DaemonHistory();
    daemon.record(prompt("ask"), reply("one ", "reply-1"), reply("two ", "reply-1"));
    await openCurrentChat(daemon);
    daemon.record(reply("three ", "reply-1"), reply("four ", "reply-1"));

    await reloadWithLiveRowsFirst(daemon, [4, 5]);

    expectDaemonHistory(daemon);
  });

  it.each([
    ["with", "step-77"],
    ["without", undefined],
  ])("keeps both halves of a reply an agent message split, %s message IDs", async (_name, id) => {
    const daemon = new DaemonHistory();
    daemon.record(prompt("ask"));
    await openCurrentChat(daemon);
    daemon.record(reply("First audit (sync", id), tool("paseo-agent-message:child"));
    daemon.record(reply(") is back", id), reply(" with catches.", id));

    await reloadWithLiveRowsFirst(daemon, [4, 5], [thought("next")]);

    expectDaemonHistory(daemon);
  });

  it("matches the split reply's live rows when its last reply is blank", async () => {
    const daemon = new DaemonHistory();
    daemon.record(prompt("ask"));
    await openCurrentChat(daemon);
    daemon.record(reply("first half", "step-77"), tool("paseo-agent-message:child"));
    daemon.record(reply(" second half", "step-77"), thought("long"), reply("\n\n\n", "step-84"));

    await reloadWithLiveRowsFirst(daemon, [4, 5, 6]);

    // A reply with no visible text draws no row, live or on a page.
    expect(device.shown()).toEqual(daemon.project().map(describeEntry).slice(0, -1));
    expect(device.saved?.items.map(describeItem)).toEqual(device.shown());
  });
});

describe("a catch-up of two pages", () => {
  it("keeps two replies without message IDs apart when a turn ends between the pages", async () => {
    const daemon = new DaemonHistory();
    daemon.record(prompt("first"));
    await openCurrentChat(daemon);
    daemon.record(reply("Done checking"));
    daemon.startTurn("turn-2");
    daemon.record(reply("Do"), reply("ne"));

    device.reload();
    const catchUp = await device.nextRead();
    device.live(daemon.live(3));
    device.owner.applyTimelineResponse(daemon.page(catchUp.request, { pageEnd: 2 }));
    device.live(turnEnd("turn-1"), daemon.live(4));
    device.owner.applyTimelineResponse(
      daemon.page({
        ...planTimelineTailFetch(),
        direction: "after",
        cursor: { epoch: EPOCH, seq: 2 },
      }),
    );
    catchUp.deliver(daemon.page(catchUp.request));
    device.live(turnEnd("turn-2"));
    await device.settle(daemon);

    expectDaemonHistory(daemon);
  });
});

describe("a long absence", () => {
  it("offers the older turns when the chat was empty before the connection dropped", async () => {
    const daemon = new DaemonHistory();
    await openCurrentChat(daemon);
    device.reconnect();
    daemon.record(prompt("go"), reply("one", "m1"), prompt("again"), reply("two", "m2"));

    const latest = await device.nextRead();
    const history = daemon.page(latest.request);
    latest.deliver({
      ...history,
      entries: history.entries.filter((entry) => entry.seqStart >= 3),
      startCursor: { epoch: EPOCH, seq: 3 },
      hasOlder: true,
    });
    await device.settle(daemon);

    expect(device.shown()).toEqual(["prompt: again", "reply(m2): two"]);
    expect(device.timeline()).toMatchObject({ status: "synced", older: "available" });
    expect(device.saved?.hasOlder).toBe(true);
  });
});

describe("a read that does not answer normally", () => {
  /** A current chat, then a gap in its live rows: row 3 never arrived, row 4 did. */
  async function openChatWithGap(daemon: DaemonHistory): Promise<PendingRead> {
    daemon.record(prompt("ask"), reply("one ", "m1"));
    await openCurrentChat(daemon);
    daemon.record(reply("two ", "m1"), reply("three ", "m1"));
    device.live(daemon.live(4));
    return device.nextRead();
  }

  it("streams rows that follow the loaded ones while a read is unanswered and after it fails", async () => {
    const daemon = new DaemonHistory();
    daemon.record(prompt("ask"), reply("one ", "m1"));
    await openCurrentChat(daemon);
    device.reconnect();
    const catchUp = await device.nextRead();
    daemon.record(reply("two ", "m1"));
    device.live(daemon.live(3));
    expectDaemonHistory(daemon);

    catchUp.fail(new Error("timed out"));
    await settled();
    daemon.record(reply("three", "m1"));
    device.live(daemon.live(4));
    expectDaemonHistory(daemon);
  });

  it("reads again once per failure streak, and a successful read ends the streak", async () => {
    const daemon = new DaemonHistory();
    const catchUp = await openChatWithGap(daemon);
    catchUp.fail(new Error("timed out"));
    const again = await device.nextRead();
    expect(again.request).toEqual(catchUp.request);
    again.deliver(daemon.page(again.request));
    await device.settle(daemon);
    expectDaemonHistory(daemon);

    daemon.record(reply("four ", "m1"), reply("five", "m1"));
    device.live(daemon.live(6));
    (await device.nextRead()).fail(new Error("timed out"));
    await device.settle(daemon);
    expectDaemonHistory(daemon);
  });

  it("leaves a read that failed with the connection to the reconnect", async () => {
    const daemon = new DaemonHistory();
    const catchUp = await openChatWithGap(daemon);
    // The request can fail before the chat hears that the connection is gone.
    catchUp.fail(new DaemonConnectionError("Transport closed", "DAEMON_CONNECTION_LOST"));
    await settled();
    expect(device.reads).toHaveLength(0);

    device.reconnect();
    const afterReconnect = await device.nextRead();
    await settled();
    expect(device.reads).toHaveLength(0);
    afterReconnect.deliver(daemon.page(afterReconnect.request));
    await device.settle(daemon);
    expectDaemonHistory(daemon);
  });
});

describe("a new chat", () => {
  /** The first live row follows rows only the first page has. */
  async function openWithReplyUnderWay(daemon: DaemonHistory): Promise<PendingRead> {
    device = new Device();
    device.open();
    const first = await device.nextRead();
    daemon.record(prompt("ask"), reply("one ", "m1"), reply("two ", "m1"));
    device.live(daemon.live(3));
    expect(device.shown()).toEqual([]);
    return first;
  }

  it("shows the whole reply by itself when its first read fails once", async () => {
    const daemon = new DaemonHistory();
    const first = await openWithReplyUnderWay(daemon);
    first.fail(new Error("timed out"));
    const second = await device.nextRead();
    expect(device.owner.getAgentTimelineStatus(AGENT_ID)).not.toBe("error");

    // Leaving the app and the chat and coming back finds that read running and adds none.
    device.owner.setActive(false);
    device.owner.setActive(true);
    device.owner.replaceVisibleAgentIds("test", []);
    device.owner.replaceVisibleAgentIds("test", [AGENT_ID]);
    await settled();
    expect(device.reads).toHaveLength(0);

    second.deliver(daemon.page(second.request));
    await device.settle(daemon);
    expectDaemonHistory(daemon);
  });

  it("reports the error when the second read fails too, and shows the whole reply after Retry", async () => {
    const daemon = new DaemonHistory();
    (await openWithReplyUnderWay(daemon)).fail(new Error("timed out"));
    (await device.nextRead()).fail(new Error("timed out"));
    await settled();
    expect(device.owner.getAgentTimelineStatus(AGENT_ID)).toBe("error");
    expect(device.reads).toHaveLength(0);
    expect(device.shown()).toEqual([]);

    device.owner.retryVisibleAgentTimeline(AGENT_ID);
    await device.settle(daemon);
    expectDaemonHistory(daemon);
  });
});

describe("a chat whose history cannot be read", () => {
  it("keeps a bounded number of live rows and reads the rest again after the retry", async () => {
    const daemon = new DaemonHistory();
    daemon.record(prompt("ask"));
    await openCurrentChat(daemon);
    device.reload();
    const catchUp = await device.nextRead();
    catchUp.fail(new Error("timed out"));
    await settled();

    daemon.record(thought("missed"), reply("0 ", "m1"));
    device.live(daemon.live(3));
    for (let count = 1; count <= MAX_WAITING_STREAM_EVENTS; count += 1) {
      daemon.record(reply(`${count} `, "m1"));
      device.owner.applyStreamEvent(AGENT_ID, daemon.live(daemon.end));
    }
    device.owner.retryVisibleAgentTimeline(AGENT_ID);
    const retry = await device.nextRead();
    // The page stops short of the live rows, so only the ones still held can follow it.
    retry.deliver(daemon.page(retry.request, { storedEnd: 3 }));
    await settled();

    expect(device.shown().at(-1)).toBe("reply(m1): 0 ");
    expect(device.reads.map(({ request }) => request)).toEqual([
      expect.objectContaining({ direction: "after", cursor: { epoch: EPOCH, seq: 3 } }),
    ]);
    await device.settle(daemon);
    expectDaemonHistory(daemon);
  });
});
