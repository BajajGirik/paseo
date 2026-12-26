import type { AgentTimelineItem } from "@getpaseo/protocol/agent-types";
import type { AgentStreamEventPayload } from "@getpaseo/protocol/messages";
import {
  type AgentTimelineState,
  selectAgentTimelineState,
  useSessionStore,
} from "@/stores/session-store";
import {
  type AssistantMessageItem,
  type StreamItem,
  type TimelinePosition,
  type TodoEntry,
} from "@/types/stream";
import type { TurnLivenessTransition } from "@/timeline/turn-liveness";
import { stampTimelineTurnMetrics, type TimelineMetricsEntry } from "@/timeline/turn-metrics";
import {
  applyStreamEvent,
  finalizeActiveThoughts,
  flushHeadToTail,
  hydrateStreamState,
  isAgentToolCallItem,
  isAwaitingDaemonRow,
  mergeAgentToolCallItem,
  normalizeChunk,
  reconcileSplitCompactions,
  replaceWithCanonicalStream,
  reduceStreamUpdate,
  streamTimelineItemIdentity,
  upsertUserMessageAcrossStream,
} from "@/types/stream";

// Ceiling for a pending commit. A frame callback normally gets there first; this
// is the fallback for when nothing is painting.
const AGENT_STREAM_REDUCER_FLUSH_DELAY_MS = 16 * 3;

// ---------------------------------------------------------------------------
// Shared cursor type
// ---------------------------------------------------------------------------

export interface TimelineLoadedRange {
  startSeq: number;
  endSeq: number;
  hasOlder?: boolean;
}

export interface TimelineCursor {
  epoch: string;
  startSeq: number;
  endSeq: number;
  activeSegmentStartSeq?: number;
  retainedRanges?: TimelineLoadedRange[];
}

// ---------------------------------------------------------------------------
// Side-effect discriminated unions
// ---------------------------------------------------------------------------

export type TimelineReducerSideEffect =
  | { type: "catch_up"; cursor: { epoch: string; endSeq: number } }
  | { type: "flush_pending_updates" };

export interface AgentStreamReducerSideEffect {
  type: "catch_up";
  cursor: { epoch: string; endSeq: number };
}

// ---------------------------------------------------------------------------
// processTimelineResponse
// ---------------------------------------------------------------------------

type TimelineDirection = "tail" | "before" | "after";
type InitRequestDirection = "tail" | "after";

type SessionTimelineSeqCursor =
  | {
      epoch: string;
      endSeq: number;
    }
  | null
  | undefined;

type SessionTimelineSeqDecision = "accept" | "drop_stale" | "drop_epoch" | "gap" | "init";

interface TimelineSeqRange {
  startSeq: number;
  endSeq: number;
}

/** A conversation rewind took the rows anchored in `[retireFromSeq, seq)` out of the conversation. */
export interface TimelineRetirement {
  seq: number;
  retireFromSeq: number;
}

/** The live form of a retirement; it is sequenced with the stream events around it. */
export interface TimelineRewindEvent {
  type: "rewind";
  retireFromSeq: number;
}

/**
 * Drops the rows a retirement took out of the conversation: those anchored in
 * `[retireFromSeq, seq)`. Anchors do not move on update, so an earlier row updated after the
 * rewound prompt stays, and a row that started after the retirement stays. Items without a
 * timeline position are local sends the daemon has not echoed and stay.
 */
function retireRewoundStreamItems(input: {
  tail: StreamItem[];
  head: StreamItem[];
  epoch: string;
  retirement: TimelineRetirement;
}): { tail: StreamItem[]; head: StreamItem[] } {
  const { tail, head, epoch, retirement } = input;
  const isRetired = (item: StreamItem) => {
    const position = item.timelineCursor;
    return (
      position?.epoch === epoch &&
      position.anchorSeq >= retirement.retireFromSeq &&
      position.anchorSeq < retirement.seq
    );
  };
  const nextTail = tail.filter((item) => !isRetired(item));
  const nextHead = head.filter((item) => !isRetired(item));
  return {
    tail: nextTail.length === tail.length ? tail : nextTail,
    head: nextHead.length === head.length ? head : nextHead,
  };
}

/**
 * Applies a page's retirements to what this client holds. The page's own entries are already
 * active. Applying a retirement twice changes nothing, since its range is bounded.
 */
function retireForPage(input: {
  payload: ProcessTimelineResponseInput["payload"];
  tail: StreamItem[];
  head: StreamItem[];
}): { tail: StreamItem[]; head: StreamItem[] } {
  const { payload } = input;
  let held = { tail: input.tail, head: input.head };
  for (const retirement of payload.retirements ?? []) {
    held = retireRewoundStreamItems({ ...held, epoch: payload.epoch, retirement });
  }
  return held;
}

function mergeTimelineCoverage(
  current: TimelineCursor,
  added: TimelineLoadedRange,
): TimelineCursor {
  const ranges = [
    { startSeq: current.startSeq, endSeq: current.endSeq },
    ...(current.retainedRanges ?? []),
    added,
  ].sort((left, right) => left.startSeq - right.startSeq || left.endSeq - right.endSeq);
  const merged: TimelineLoadedRange[] = [];
  for (const range of ranges) {
    const previous = merged.at(-1);
    if (!previous || range.startSeq > previous.endSeq + 1) {
      merged.push({ ...range });
      continue;
    }
    previous.endSeq = Math.max(previous.endSeq, range.endSeq);
  }
  const contiguousIndex = merged.findIndex(
    (range) => range.startSeq <= current.endSeq && range.endSeq >= current.endSeq,
  );
  const contiguous = merged[contiguousIndex];
  if (!contiguous) return current;
  const retainedRanges = merged.filter((_, index) => index !== contiguousIndex);
  return {
    epoch: current.epoch,
    startSeq: contiguous.startSeq,
    endSeq: contiguous.endSeq,
    ...(current.activeSegmentStartSeq !== undefined
      ? { activeSegmentStartSeq: current.activeSegmentStartSeq }
      : {}),
    ...(retainedRanges.length > 0 ? { retainedRanges } : {}),
  };
}

function timelineCursorEquals(left: TimelineCursor, right: TimelineCursor): boolean {
  if (
    left.epoch !== right.epoch ||
    left.startSeq !== right.startSeq ||
    left.endSeq !== right.endSeq ||
    (left.activeSegmentStartSeq ?? 0) !== (right.activeSegmentStartSeq ?? 0)
  ) {
    return false;
  }
  const leftRanges = left.retainedRanges ?? [];
  const rightRanges = right.retainedRanges ?? [];
  return (
    leftRanges.length === rightRanges.length &&
    leftRanges.every(
      (range, index) =>
        range.startSeq === rightRanges[index]?.startSeq &&
        range.endSeq === rightRanges[index]?.endSeq &&
        range.hasOlder === rightRanges[index]?.hasOlder,
    )
  );
}

interface TimelineResponseEntry extends TimelineMetricsEntry {
  sourceSeqRanges?: TimelineSeqRange[];
  collapsed?: string[];
  provider: string;
  item: AgentTimelineItem;
  timestamp: string;
}

export interface ProcessTimelineResponseInput {
  /** Null identifies an open legacy run. Absent when no run is streaming. */
  openTurnId?: string | null;
  payload: {
    agentId: string;
    direction: TimelineDirection;
    projection: "projected" | "canonical";
    reset: boolean;
    epoch: string;
    window: { minSeq: number; maxSeq: number; nextSeq: number };
    startCursor: { seq: number } | null;
    endCursor: { seq: number } | null;
    entries: TimelineResponseEntry[];
    error: string | null;
    hasNewer: boolean;
    hasOlder: boolean;
    mergeWindow?: boolean;
    retirements?: TimelineRetirement[];
    activeSegmentStartSeq?: number;
  };
  currentTail: StreamItem[];
  currentHead: StreamItem[];
  currentCursor: TimelineCursor | undefined;
  isInitializing: boolean;
  hasActiveInitDeferred: boolean;
  initRequestDirection: InitRequestDirection;
  sendingClientMessageIds: readonly string[];
}

export interface ProcessTimelineResponseOutput {
  commit: "apply" | "discard";
  tail: StreamItem[];
  head: StreamItem[];
  cursor: TimelineCursor | null | undefined;
  cursorChanged: boolean;
  older: "available" | "none" | "unchanged";
  initResolution: "resolve" | "reject" | null;
  clearInitializing: boolean;
  error: string | null;
  sideEffects: TimelineReducerSideEffect[];
  acknowledgedClientMessageIds: string[];
}

interface TimelineUnit {
  seq: number;
  seqEnd: number;
  sourceSeqRanges: TimelineSeqRange[];
  event: AgentStreamEventPayload;
  timestamp: Date;
}

interface TimelinePathResult {
  tail: StreamItem[];
  head: StreamItem[];
  cursor: TimelineCursor | null | undefined;
  cursorChanged: boolean;
  older: "available" | "none" | "unchanged";
  sideEffects: TimelineReducerSideEffect[];
  acknowledgedClientMessageIds: string[];
}

function matchesProjectedRow(existing: StreamItem, incoming: StreamItem): boolean {
  const incomingIdentity = streamTimelineItemIdentity(incoming);
  if (incomingIdentity !== null) {
    return streamTimelineItemIdentity(existing) === incomingIdentity;
  }
  if (existing.kind === "assistant_message" && incoming.kind === "assistant_message") {
    return (
      existing.messageId === incoming.messageId &&
      existing.text === incoming.text &&
      existing.timestamp.getTime() === incoming.timestamp.getTime()
    );
  }
  return (
    existing.kind === "thought" &&
    incoming.kind === "thought" &&
    existing.text === incoming.text &&
    existing.timestamp.getTime() === incoming.timestamp.getTime()
  );
}

function reconcilePromptWindowItems(input: {
  hydrated: StreamItem[];
  tail: StreamItem[];
  head: StreamItem[];
}): {
  page: StreamItem[];
  tail: StreamItem[];
  head: StreamItem[];
  acknowledgedClientMessageIds: string[];
} {
  let tail = input.tail;
  let head = input.head;
  const page: StreamItem[] = [];
  const acknowledgedClientMessageIds: string[] = [];
  for (const item of input.hydrated) {
    if (item.kind !== "user_message") {
      const tailIndex = tail.findIndex((candidate) => matchesProjectedRow(candidate, item));
      const headIndex =
        tailIndex < 0 ? head.findIndex((candidate) => matchesProjectedRow(candidate, item)) : -1;
      const lane = tailIndex >= 0 ? tail : head;
      const index = tailIndex >= 0 ? tailIndex : headIndex;
      const existing = lane[index];
      if (index >= 0 && existing) {
        const next = [...lane];
        next[index] =
          isAgentToolCallItem(existing) && isAgentToolCallItem(item)
            ? mergeAgentToolCallItem(
                existing,
                item.payload.data,
                item.timestamp,
                item.timelineCursor,
              )
            : { ...item, id: existing.id };
        if (tailIndex >= 0) tail = next;
        else head = next;
        continue;
      }
      page.push(item);
      continue;
    }
    const reconciled = upsertUserMessageAcrossStream({
      tail,
      head,
      message: item,
      insert: "none",
      presentation: "existing",
    });
    const location = reconciled.location;
    if (!location?.matched) {
      page.push(item);
      continue;
    }
    page.push(location.message);
    if (item.clientMessageId !== undefined) {
      acknowledgedClientMessageIds.push(item.clientMessageId);
    }
    tail = reconciled.tail;
    head = reconciled.head;
    if (location.lane === "tail") {
      tail = [...tail.slice(0, location.index), ...tail.slice(location.index + 1)];
    } else {
      head = [...head.slice(0, location.index), ...head.slice(location.index + 1)];
    }
  }
  return { page, tail, head, acknowledgedClientMessageIds };
}

function classifySessionTimelineSeq({
  cursor,
  epoch,
  seq,
}: {
  cursor: SessionTimelineSeqCursor;
  epoch: string;
  seq: number;
}): SessionTimelineSeqDecision {
  if (!cursor) {
    // A synced chat without coverage was empty when it last caught up. Only an epoch's
    // first row can start coverage; a later row means rows before it were missed, for
    // example while offline, and a cursor started there would hide them from catch-up.
    return seq === 1 ? "init" : "gap";
  }
  if (cursor.epoch !== epoch) {
    return "drop_epoch";
  }
  if (seq <= cursor.endSeq) {
    return "drop_stale";
  }
  if (seq === cursor.endSeq + 1) {
    return "accept";
  }
  return "gap";
}

function deriveBootstrapTailTimelinePolicy({
  direction,
  reset,
  epoch,
  endCursor,
  isInitializing,
  hasActiveInitDeferred,
  currentCursor,
}: {
  direction: TimelineDirection;
  reset: boolean;
  epoch: string;
  endCursor: { seq: number } | null;
  isInitializing: boolean;
  hasActiveInitDeferred: boolean;
  currentCursor: TimelineCursor | undefined;
}): {
  replace: boolean;
  catchUpCursor: { epoch: string; endSeq: number } | null;
} {
  if (reset) {
    return { replace: true, catchUpCursor: null };
  }

  // Live rows can load a new chat's history from its first row before its first page lands.
  const isBootstrapTailInit =
    direction === "tail" &&
    isInitializing &&
    hasActiveInitDeferred &&
    currentCursor?.epoch !== epoch;
  if (!isBootstrapTailInit) {
    return { replace: false, catchUpCursor: null };
  }

  return {
    replace: true,
    catchUpCursor: endCursor ? { epoch, endSeq: endCursor.seq } : null,
  };
}

type ResumeTailPolicy =
  | { kind: "not_resume" }
  | { kind: "discard" }
  | { kind: "append" }
  | { kind: "replace"; preserveContinuity: boolean };

function deriveResumeTailPolicy(input: {
  direction: TimelineDirection;
  reset: boolean;
  epoch: string;
  windowMaxSeq: number;
  pageStartSeq: number | null;
  currentCursor: TimelineCursor | undefined;
  bootstrapReplace: boolean;
}): ResumeTailPolicy {
  if (input.direction !== "tail" || input.reset || input.bootstrapReplace || !input.currentCursor) {
    return { kind: "not_resume" };
  }
  if (input.currentCursor.epoch !== input.epoch) {
    return { kind: "replace", preserveContinuity: false };
  }
  // Live rows can overtake a page on its way. History never shrinks within an epoch.
  if (input.windowMaxSeq <= input.currentCursor.endSeq) {
    return { kind: "discard" };
  }
  if (input.pageStartSeq !== null && input.pageStartSeq <= input.currentCursor.endSeq + 1) {
    return { kind: "append" };
  }
  return { kind: "replace", preserveContinuity: true };
}

function shouldPreserveReplacementContinuity(input: {
  isResumeReplacement: boolean;
  resumePolicy: ResumeTailPolicy;
  currentEpoch: string | undefined;
  responseEpoch: string;
  reset: boolean;
}): boolean {
  if (input.isResumeReplacement && input.resumePolicy.kind === "replace") {
    return input.resumePolicy.preserveContinuity;
  }
  return input.currentEpoch === input.responseEpoch || !input.reset;
}

function mergeTimelineWindow(args: {
  timelineUnits: TimelineUnit[];
  payload: ProcessTimelineResponseInput["payload"];
  currentTail: StreamItem[];
  currentHead: StreamItem[];
  currentCursor: TimelineCursor | undefined;
  toHydratedEvents: (units: TimelineUnit[]) => Array<{
    event: AgentStreamEventPayload;
    timestamp: Date;
    timelineCursor: TimelinePosition;
  }>;
}): TimelinePathResult {
  const { timelineUnits, payload, currentTail, currentHead, currentCursor, toHydratedEvents } =
    args;
  if (!payload.startCursor || !payload.endCursor || currentCursor?.epoch !== payload.epoch) {
    return {
      tail: currentTail,
      head: currentHead,
      cursor: currentCursor,
      cursorChanged: false,
      older: "unchanged",
      sideEffects: [],
      acknowledgedClientMessageIds: [],
    };
  }

  const startSeq = payload.startCursor.seq;
  const endSeq = payload.endCursor.seq;
  const projected = replacePartialRows({
    tail: currentTail,
    head: currentHead,
    units: timelineUnits,
    epoch: payload.epoch,
    loadedEndSeq: currentCursor.endSeq,
  });
  // Replaced rows already contain the page snapshot and skip hydration below.
  const replacedEnds = new Set(Array.from(projected.replacedUnits, (unit) => unit.seqEnd));
  // Later work on the page seals a live thought before history is ordered.
  const liveThought = projected.head.at(-1);
  const position = liveThought?.kind === "thought" ? liveThought.timelineCursor : undefined;
  const seal = position?.epoch === payload.epoch && position.seq < endSeq;
  let retainedHead = projected.head;
  let history = projected.tail;
  if (seal) {
    history = flushHeadToTail(history, retainedHead);
    retainedHead = [];
  }
  const retainedTail = history.filter((item) => {
    const cursor = item.timelineCursor;
    if (cursor?.epoch !== payload.epoch) return true;
    const outsideWindow = cursor.seq < startSeq || cursor.seq > endSeq;
    return outsideWindow || replacedEnds.has(cursor.seq);
  });
  const reservedItemIds = new Set([...retainedTail, ...retainedHead].map((item) => item.id));
  const missing = timelineUnits.filter((unit) => {
    if (projected.replacedUnits.has(unit)) return false;
    if (unit.event.type !== "timeline" || unit.event.item.type !== "reasoning") return true;
    return !retainedHead.some((item) => {
      if (item.kind !== "thought" || item.timelineCursor?.epoch !== payload.epoch) return false;
      return item.timelineCursor.anchorSeq <= unit.seq && item.timelineCursor.seq >= unit.seqEnd;
    });
  });
  const hydrated = hydrateStreamState(toHydratedEvents(missing), {
    source: "canonical",
    reservedItemIds,
  });
  const reconciled = reconcilePromptWindowItems({
    hydrated,
    tail: retainedTail,
    head: retainedHead,
  });
  const tail = [...reconciled.tail, ...reconciled.page]
    .map((item, order) => ({ item, order }))
    .sort((left, right) => {
      const leftSeq = left.item.timelineCursor?.anchorSeq ?? Number.POSITIVE_INFINITY;
      const rightSeq = right.item.timelineCursor?.anchorSeq ?? Number.POSITIVE_INFINITY;
      return leftSeq - rightSeq || left.order - right.order;
    })
    .map(({ item }) => item);
  const cursor = mergeTimelineCoverage(currentCursor, {
    startSeq,
    endSeq,
    hasOlder: payload.hasOlder,
  });
  const earliestLoadedSeq = Math.min(
    currentCursor.startSeq,
    ...(currentCursor.retainedRanges ?? []).map((range) => range.startSeq),
  );
  let older: TimelinePathResult["older"] = "unchanged";
  if (startSeq <= earliestLoadedSeq) {
    older = payload.hasOlder ? "available" : "none";
  }

  return {
    tail,
    head: reconciled.head,
    cursor,
    cursorChanged: !timelineCursorEquals(currentCursor, cursor),
    older,
    sideEffects: [],
    acknowledgedClientMessageIds: reconciled.acknowledgedClientMessageIds,
  };
}

function shouldResolveTimelineInit({
  hasActiveInitDeferred,
  hasNewer,
  isInitializing,
  initRequestDirection,
  responseDirection,
  reset,
}: {
  hasActiveInitDeferred: boolean;
  hasNewer: boolean;
  isInitializing: boolean;
  initRequestDirection: InitRequestDirection;
  responseDirection: TimelineDirection;
  reset: boolean;
}): boolean {
  if (!hasActiveInitDeferred || !isInitializing) {
    return false;
  }
  if (reset) {
    return true;
  }
  if (responseDirection === "after" && hasNewer) {
    return false;
  }
  return responseDirection === initRequestDirection;
}

function applyTimelineReplacePath(args: {
  timelineUnits: TimelineUnit[];
  payload: ProcessTimelineResponseInput["payload"];
  bootstrapPolicy: ReturnType<typeof deriveBootstrapTailTimelinePolicy>;
  currentTail: StreamItem[];
  currentHead: StreamItem[];
  sendingClientMessageIds: readonly string[];
  preserveContinuity: boolean;
  toHydratedEvents: (
    units: TimelineUnit[],
  ) => Array<{ event: AgentStreamEventPayload; timestamp: Date }>;
}): TimelinePathResult {
  const {
    timelineUnits,
    payload,
    bootstrapPolicy,
    currentTail,
    currentHead,
    sendingClientMessageIds,
    preserveContinuity,
    toHydratedEvents,
  } = args;
  const hydratedTail = hydrateStreamState(toHydratedEvents(timelineUnits), {
    source: "canonical",
  });
  const { tail, head, acknowledgedClientMessageIds } = replaceWithCanonicalStream({
    canonical: hydratedTail,
    previousTail: currentTail,
    previousHead: currentHead,
    sendingClientMessageIds,
    preserveContinuity,
    canonicalCoverage: {
      epoch: payload.epoch,
      endSeq: payload.endCursor?.seq ?? null,
    },
  });
  const cursor: TimelineCursor | null =
    payload.startCursor && payload.endCursor
      ? {
          epoch: payload.epoch,
          startSeq: payload.startCursor.seq,
          endSeq: payload.endCursor.seq,
        }
      : null;
  const sideEffects: TimelineReducerSideEffect[] = [];
  // Only schedule a follow-up catch-up after a bootstrap tail when live rows already overtook the
  // snapshot while it was in flight; otherwise the live subscription delivers seq endSeq + 1 next.
  const catchUpCursor = bootstrapPolicy.catchUpCursor;
  if (
    catchUpCursor &&
    currentHead.some((item) => {
      const itemCursor = item.timelineCursor;
      return itemCursor?.epoch === catchUpCursor.epoch && itemCursor.seq > catchUpCursor.endSeq;
    })
  ) {
    sideEffects.push({ type: "catch_up", cursor: catchUpCursor });
  }
  return {
    tail,
    head,
    cursor,
    cursorChanged: true,
    older: payload.hasOlder ? "available" : "none",
    sideEffects,
    acknowledgedClientMessageIds,
  };
}
interface IncrementalAcceptResult {
  acceptedUnits: TimelineUnit[];
  cursor: TimelineCursor | undefined;
  gapCursor: { epoch: string; endSeq: number } | null;
}

function acceptIncrementalTimelineUnits(args: {
  timelineUnits: TimelineUnit[];
  payload: ProcessTimelineResponseInput["payload"];
  currentCursor: TimelineCursor | undefined;
}): IncrementalAcceptResult {
  const { timelineUnits, payload, currentCursor } = args;
  const firstUnit = timelineUnits[0];
  const lastUnit = timelineUnits[timelineUnits.length - 1];
  const responseStartSeq = payload.startCursor?.seq ?? firstUnit?.seq;
  const responseEndSeq = payload.endCursor?.seq ?? lastUnit?.seqEnd;

  if (responseStartSeq === undefined || responseEndSeq === undefined) {
    return { acceptedUnits: [], cursor: currentCursor, gapCursor: null };
  }

  if (!currentCursor) {
    return {
      acceptedUnits: timelineUnits,
      cursor: { epoch: payload.epoch, startSeq: responseStartSeq, endSeq: responseEndSeq },
      gapCursor: null,
    };
  }

  if (currentCursor.epoch !== payload.epoch) {
    return { acceptedUnits: [], cursor: currentCursor, gapCursor: null };
  }

  if (
    (!payload.startCursor || !payload.endCursor) &&
    responseStartSeq <= currentCursor.endSeq &&
    responseEndSeq > currentCursor.endSeq
  ) {
    return {
      acceptedUnits: [],
      cursor: currentCursor,
      gapCursor: { epoch: currentCursor.epoch, endSeq: currentCursor.endSeq },
    };
  }

  if (responseEndSeq <= currentCursor.endSeq) {
    return { acceptedUnits: [], cursor: currentCursor, gapCursor: null };
  }

  if (responseStartSeq > currentCursor.endSeq + 1) {
    return {
      acceptedUnits: [],
      cursor: currentCursor,
      gapCursor: { epoch: currentCursor.epoch, endSeq: currentCursor.endSeq },
    };
  }

  return {
    acceptedUnits: timelineUnits.filter((unit) => unit.seqEnd > currentCursor.endSeq),
    cursor: { ...currentCursor, endSeq: responseEndSeq },
    gapCursor: null,
  };
}

function acceptOlderTimelineUnits(args: {
  timelineUnits: TimelineUnit[];
  payload: ProcessTimelineResponseInput["payload"];
  currentCursor: TimelineCursor | undefined;
}): IncrementalAcceptResult {
  const { timelineUnits, payload, currentCursor } = args;
  if (!currentCursor || currentCursor.epoch !== payload.epoch) {
    return { acceptedUnits: [], cursor: currentCursor, gapCursor: null };
  }

  const firstUnit = timelineUnits[0];
  const lastUnit = timelineUnits[timelineUnits.length - 1];
  const responseStartSeq = payload.startCursor?.seq ?? firstUnit?.seq;
  const responseEndSeq = payload.endCursor?.seq ?? lastUnit?.seqEnd;
  if (
    responseStartSeq === undefined ||
    responseEndSeq === undefined ||
    responseEndSeq !== currentCursor.startSeq - 1
  ) {
    return { acceptedUnits: [], cursor: currentCursor, gapCursor: null };
  }

  return {
    acceptedUnits: timelineUnits,
    cursor: mergeTimelineCoverage(currentCursor, {
      startSeq: responseStartSeq,
      endSeq: responseEndSeq,
      hasOlder: payload.hasOlder,
    }),
    gapCursor: null,
  };
}

function mergePrependedCanonicalTail(olderTail: StreamItem[], currentTail: StreamItem[]) {
  if (olderTail.length === 0) {
    return currentTail;
  }
  if (currentTail.length === 0) {
    return olderTail;
  }

  const remainingOlder: StreamItem[] = [];
  let reconciledCurrent = currentTail;
  for (const item of olderTail) {
    if (item.kind !== "user_message") {
      remainingOlder.push(item);
      continue;
    }
    const result = upsertUserMessageAcrossStream({
      tail: reconciledCurrent,
      head: [],
      message: item,
      insert: "prepend-tail",
      presentation: "existing",
    });
    if (result.location?.matched) {
      remainingOlder.push(result.location.message);
      reconciledCurrent = [
        ...result.tail.slice(0, result.location.index),
        ...result.tail.slice(result.location.index + 1),
      ];
    } else {
      remainingOlder.push(item);
    }
  }
  olderTail = remainingOlder;
  currentTail = reconciledCurrent;
  if (olderTail.length === 0) return currentTail;

  const olderLast = olderTail.at(-1);
  const currentFirst = currentTail[0];

  const identityMerge = mergeTimelineIdentityBoundary(olderTail, currentTail);
  if (identityMerge) return identityMerge;

  if (olderLast?.kind !== "assistant_message" || currentFirst?.kind !== "assistant_message") {
    return [...olderTail, ...currentTail];
  }

  const mergedAssistant: AssistantMessageItem = {
    ...currentFirst,
    text: `${olderLast.text}${currentFirst.text}`,
  };
  if (mergedAssistant.messageId === undefined && olderLast.messageId !== undefined) {
    mergedAssistant.messageId = olderLast.messageId;
  }

  return [...olderTail.slice(0, -1), mergedAssistant, ...currentTail.slice(1)];
}

function mergeTimelineIdentityBoundary(
  olderTail: StreamItem[],
  currentTail: StreamItem[],
): StreamItem[] | null {
  const olderLast = olderTail.at(-1);
  const currentFirst = currentTail[0];
  if (!olderLast || !currentFirst) return null;
  const olderIdentity = streamTimelineItemIdentity(olderLast);
  if (olderIdentity === null || olderIdentity !== streamTimelineItemIdentity(currentFirst)) {
    return null;
  }
  if (olderLast.kind === "plugin" && currentFirst.kind === "plugin") {
    return [...olderTail.slice(0, -1), currentFirst, ...currentTail.slice(1)];
  }
  if (!isAgentToolCallItem(olderLast) || !isAgentToolCallItem(currentFirst)) return null;
  return [
    ...olderTail.slice(0, -1),
    mergeAgentToolCallItem(olderLast, currentFirst.payload.data, currentFirst.timestamp),
    ...currentTail.slice(1),
  ];
}

function mergeOlderTimelinePage(input: {
  page: StreamItem[];
  currentTail: StreamItem[];
  epoch: string;
  startSeq: number;
  endSeq: number;
}): StreamItem[] {
  const retainedBefore: StreamItem[] = [];
  const currentAtOrAfterPage: StreamItem[] = [];
  for (const item of input.currentTail) {
    const cursor = item.timelineCursor;
    if (cursor?.epoch !== input.epoch) {
      currentAtOrAfterPage.push(item);
    } else if (cursor.seq < input.startSeq) {
      retainedBefore.push(item);
    } else if (cursor.seq > input.endSeq) {
      currentAtOrAfterPage.push(item);
    }
  }
  return [...retainedBefore, ...mergePrependedCanonicalTail(input.page, currentAtOrAfterPage)];
}

function coversItem(unit: TimelineUnit, epoch: string, item: StreamItem): boolean {
  const cursor = item.timelineCursor;
  return (
    cursor?.epoch === epoch &&
    unit.sourceSeqRanges.some((range) => range.startSeq <= cursor.seq && cursor.seq <= range.endSeq)
  );
}

/**
 * A page returns whole rows, so a reply or thought the chat holds part of comes back complete and
 * takes the place of that part. Rows match by source position: the daemon can split one provider
 * message into several rows, and an earlier reply can have the same text.
 */
function replacePartialRow(params: {
  tail: StreamItem[];
  head: StreamItem[];
  unit: TimelineUnit;
  epoch: string;
}): { tail: StreamItem[]; head: StreamItem[] } | null {
  const { tail, head, unit, epoch } = params;
  if (unit.event.type !== "timeline") return null;
  const { item: row } = unit.event;
  if (row.type !== "assistant_message" && row.type !== "reasoning") return null;

  const kind = row.type === "reasoning" ? "thought" : "assistant_message";
  const isPart = (item: StreamItem) => item.kind === kind && coversItem(unit, epoch, item);
  // A prompt sent mid-row can split the row the chat holds. The first part keeps the place.
  const first = tail.find(isPart) ?? head.find(isPart);
  if (first?.kind !== "assistant_message" && first?.kind !== "thought") return null;

  const messageId = row.type === "assistant_message" ? row.messageId : undefined;
  const whole = {
    ...first,
    ...(messageId ? { messageId } : {}),
    text: normalizeChunk(row.text).chunk,
    timestamp: unit.timestamp,
    timelineCursor: { epoch, seq: unit.seqEnd, anchorSeq: unit.seq },
  };
  const replaceIn = (items: StreamItem[]) =>
    items.some(isPart)
      ? items.flatMap((item) => {
          if (item === first) return [whole];
          return isPart(item) ? [] : [item];
        })
      : items;
  return { tail: replaceIn(tail), head: replaceIn(head) };
}

function replacePartialRows(params: {
  tail: StreamItem[];
  head: StreamItem[];
  units: TimelineUnit[];
  epoch: string;
  loadedEndSeq: number | undefined;
}): { tail: StreamItem[]; head: StreamItem[]; replacedUnits: Set<TimelineUnit> } {
  const { units, epoch, loadedEndSeq } = params;
  let { tail, head } = params;
  const replacedUnits = new Set<TimelineUnit>();
  if (loadedEndSeq === undefined) return { tail, head, replacedUnits };
  for (const unit of units) {
    if (unit.seq > loadedEndSeq || unit.seqEnd < loadedEndSeq) continue;
    const replaced = replacePartialRow({ tail, head, unit, epoch });
    if (!replaced) continue;
    ({ tail, head } = replaced);
    replacedUnits.add(unit);
  }
  return { tail, head, replacedUnits };
}

function applyCanonicalForwardUnit(params: {
  tail: StreamItem[];
  head: StreamItem[];
  unit: TimelineUnit;
  epoch: string;
  contiguousFromSeq?: number;
}): { tail: StreamItem[]; head: StreamItem[]; acknowledgedClientMessageIds: string[] } {
  const { event, timestamp, seq, seqEnd } = params.unit;
  const timelineCursor: TimelinePosition = { epoch: params.epoch, seq: seqEnd, anchorSeq: seq };
  if (event.type === "timeline" && event.item.type === "user_message") {
    const applied = applyStreamEvent({
      tail: params.tail,
      head: params.head,
      event,
      timestamp,
      source: "canonical",
      timelineCursor,
    });
    return {
      tail: applied.tail,
      head: applied.head,
      acknowledgedClientMessageIds: applied.acknowledgedClientMessageIds ?? [],
    };
  }
  // The row follows everything the chat holds, so what was streaming before it is finished.
  return {
    tail: reduceStreamUpdate(flushHeadToTail(params.tail, params.head), event, timestamp, {
      source: "canonical",
      timelineCursor,
      contiguousFromSeq: params.contiguousFromSeq,
    }),
    head: [],
    acknowledgedClientMessageIds: [],
  };
}

function applyAcceptedForwardTimelineUnits(params: {
  units: TimelineUnit[];
  epoch: string;
  currentTail: StreamItem[];
  currentHead: StreamItem[];
  currentStartSeq: number | undefined;
  currentEndSeq: number | undefined;
}): { tail: StreamItem[]; head: StreamItem[]; acknowledgedClientMessageIds: string[] } {
  const replaced = replacePartialRows({
    tail: params.currentTail,
    head: params.currentHead,
    units: params.units,
    epoch: params.epoch,
    loadedEndSeq: params.currentEndSeq,
  });
  let { tail, head } = replaced;

  for (const unit of params.units) {
    if (replaced.replacedUnits.has(unit)) continue;
    const applied = applyCanonicalForwardUnit({
      tail,
      head,
      unit,
      epoch: params.epoch,
      contiguousFromSeq: params.currentStartSeq,
    });
    tail = applied.tail;
    head = applied.head;
  }

  return {
    tail: finalizeActiveThoughts(tail),
    head,
    acknowledgedClientMessageIds: deriveCanonicalAcknowledgements({
      units: params.units,
      epoch: params.epoch,
      currentTail: params.currentTail,
      currentHead: params.currentHead,
    }),
  };
}

function deriveCanonicalAcknowledgements(params: {
  units: TimelineUnit[];
  epoch: string;
  currentTail: StreamItem[];
  currentHead: StreamItem[];
}): string[] {
  let tail = params.currentTail;
  let head = params.currentHead;
  const acknowledged = new Set<string>();
  for (const unit of params.units) {
    if (unit.event.type !== "timeline" || unit.event.item.type !== "user_message") continue;
    const applied = applyCanonicalForwardUnit({ tail, head, unit, epoch: params.epoch });
    tail = applied.tail;
    head = applied.head;
    for (const clientMessageId of applied.acknowledgedClientMessageIds) {
      acknowledged.add(clientMessageId);
    }
  }
  return [...acknowledged];
}

function selectEntriesOwnedByTimelinePage(
  payload: ProcessTimelineResponseInput["payload"],
): TimelineResponseEntry[] {
  // COMPAT(projectedBeforePageOwnership): added in v0.2.6, remove after 2027-02-02
  // once the supported daemon floor paginates projected before pages.
  if (
    payload.direction !== "before" ||
    payload.projection !== "projected" ||
    !payload.startCursor ||
    !payload.endCursor
  ) {
    return payload.entries;
  }

  const pageStartSeq = payload.startCursor.seq;
  const pageEndSeq = payload.endCursor.seq;
  return payload.entries.filter(
    (entry) => entry.seqStart >= pageStartSeq && entry.seqStart <= pageEndSeq,
  );
}

function resolveOlderTimelineAvailability(input: {
  payload: ProcessTimelineResponseInput["payload"];
  cursor: TimelineCursor | null | undefined;
  currentCursor: TimelineCursor | undefined;
}): TimelinePathResult["older"] {
  const { payload, cursor, currentCursor } = input;
  // The first page of an empty chat is the only one that knows whether older turns exist.
  if (payload.direction === "tail" && !currentCursor) {
    return payload.hasOlder ? "available" : "none";
  }
  if (
    payload.direction !== "before" ||
    !cursor ||
    !currentCursor ||
    cursor.startSeq === currentCursor.startSeq
  ) {
    return "unchanged";
  }
  const connectedRetainedRange = currentCursor.retainedRanges?.find(
    (range) => range.startSeq === cursor.startSeq,
  );
  return (connectedRetainedRange?.hasOlder ?? payload.hasOlder) ? "available" : "none";
}

function applyAcceptedTimelinePage(input: {
  acceptedUnits: TimelineUnit[];
  payload: ProcessTimelineResponseInput["payload"];
  currentTail: StreamItem[];
  currentHead: StreamItem[];
  currentCursor: TimelineCursor | undefined;
}): {
  tail: StreamItem[];
  head: StreamItem[];
  acknowledgedClientMessageIds: string[];
} {
  const { acceptedUnits, payload, currentTail, currentHead, currentCursor } = input;
  if (acceptedUnits.length === 0) {
    return { tail: currentTail, head: currentHead, acknowledgedClientMessageIds: [] };
  }
  if (payload.direction !== "before") {
    return applyAcceptedForwardTimelineUnits({
      units: acceptedUnits,
      epoch: payload.epoch,
      currentTail,
      currentHead,
      currentStartSeq: currentCursor?.startSeq,
      currentEndSeq: currentCursor?.endSeq,
    });
  }
  const olderTail = hydrateStreamState(
    acceptedUnits.map(({ event, timestamp, seq, seqEnd }) => ({
      event,
      timestamp,
      timelineCursor: { epoch: payload.epoch, seq: seqEnd, anchorSeq: seq },
    })),
    {
      source: "canonical",
      reservedItemIds: new Set(currentTail.map((item) => item.id)),
    },
  );
  return {
    tail: mergeOlderTimelinePage({
      page: olderTail,
      currentTail,
      epoch: payload.epoch,
      startSeq: payload.startCursor?.seq ?? acceptedUnits[0]?.seq ?? 0,
      endSeq: payload.endCursor?.seq ?? acceptedUnits.at(-1)?.seqEnd ?? 0,
    }),
    head: currentHead,
    acknowledgedClientMessageIds: [],
  };
}

function applyTimelineIncrementalPath(args: {
  timelineUnits: TimelineUnit[];
  payload: ProcessTimelineResponseInput["payload"];
  currentTail: StreamItem[];
  currentHead: StreamItem[];
  currentCursor: TimelineCursor | undefined;
}): TimelinePathResult {
  const { timelineUnits, payload, currentTail, currentHead, currentCursor } = args;
  let nextCursor: TimelineCursor | null | undefined = currentCursor;
  let cursorChanged = false;
  const sideEffects: TimelineReducerSideEffect[] = [];

  // A forward page of retirements alone still advances the loaded end.
  if (
    timelineUnits.length === 0 &&
    payload.direction !== "before" &&
    (payload.retirements?.length ?? 0) === 0
  ) {
    return {
      tail: currentTail,
      head: currentHead,
      cursor: nextCursor,
      cursorChanged,
      older: "unchanged",
      sideEffects,
      acknowledgedClientMessageIds: [],
    };
  }

  const { acceptedUnits, cursor, gapCursor } =
    payload.direction === "before"
      ? acceptOlderTimelineUnits({
          timelineUnits,
          payload,
          currentCursor,
        })
      : acceptIncrementalTimelineUnits({
          timelineUnits,
          payload,
          currentCursor,
        });

  const applied = applyAcceptedTimelinePage({
    acceptedUnits,
    payload,
    currentTail,
    currentHead,
    currentCursor,
  });

  if (cursor && (!currentCursor || !timelineCursorEquals(currentCursor, cursor))) {
    nextCursor = cursor;
    cursorChanged = true;
  }

  if (gapCursor) {
    sideEffects.push({ type: "catch_up", cursor: gapCursor });
  }

  return {
    tail: applied.tail,
    head: applied.head,
    cursor: nextCursor,
    cursorChanged,
    older: resolveOlderTimelineAvailability({ payload, cursor, currentCursor }),
    sideEffects,
    acknowledgedClientMessageIds: applied.acknowledgedClientMessageIds,
  };
}

function mergeResponseActiveSegmentCursor(
  cursor: TimelineCursor | null | undefined,
  cursorChanged: boolean,
  currentCursor: TimelineCursor | undefined,
  incomingActiveSegmentStartSeq: number | undefined,
): { cursor: TimelineCursor | null | undefined; cursorChanged: boolean } {
  if (!cursor) {
    return { cursor, cursorChanged };
  }
  const prevSegment =
    currentCursor?.epoch === cursor.epoch ? (currentCursor.activeSegmentStartSeq ?? 0) : 0;
  const incomingSegment = incomingActiveSegmentStartSeq ?? cursor.activeSegmentStartSeq ?? 0;
  const mergedSegment = Math.max(prevSegment, incomingSegment);
  if (mergedSegment > 0 && cursor.activeSegmentStartSeq !== mergedSegment) {
    return { cursor: { ...cursor, activeSegmentStartSeq: mergedSegment }, cursorChanged: true };
  }
  return { cursor, cursorChanged };
}

function advanceLiveActiveSegmentCursor(input: {
  shouldApply: boolean;
  event: AgentStreamEventPayload;
  seq: number | undefined;
  epoch: string | undefined;
  nextCursor: TimelineCursor | null;
  cursorChanged: boolean;
  currentCursor: TimelineCursor | undefined;
}): { cursor: TimelineCursor | null; cursorChanged: boolean } {
  const { shouldApply, event, seq, epoch, nextCursor, cursorChanged, currentCursor } = input;
  if (
    !shouldApply ||
    event.type !== "timeline" ||
    event.item.type !== "provider_switch" ||
    typeof seq !== "number" ||
    typeof epoch !== "string"
  ) {
    return { cursor: nextCursor, cursorChanged };
  }
  const baseCursor =
    nextCursor ??
    (currentCursor?.epoch === epoch ? currentCursor : { epoch, startSeq: seq, endSeq: seq });
  const nextActiveSegment = Math.max(baseCursor.activeSegmentStartSeq ?? 0, seq);
  if (baseCursor.activeSegmentStartSeq !== nextActiveSegment || nextCursor === null) {
    return {
      cursor: { ...baseCursor, activeSegmentStartSeq: nextActiveSegment },
      cursorChanged: true,
    };
  }
  return { cursor: nextCursor, cursorChanged };
}

// A replacement hydrates even a live thought as ready. At an already known
// position only an exact live copy can resume, never a row settled by approval.
function isNewOrStreamingThought(
  input: ProcessTimelineResponseInput,
  cursor: TimelinePosition,
): boolean {
  const previous = input.currentCursor;
  if (previous?.epoch !== cursor.epoch || previous.endSeq < cursor.seq) return true;
  if (previous.endSeq > cursor.seq) return false;
  const current = input.currentHead.at(-1) ?? input.currentTail.at(-1);
  if (current?.kind !== "thought" || current.status !== "loading") return false;
  if ((current.turnId ?? null) !== input.openTurnId) return false;
  const position = current.timelineCursor;
  return position?.epoch === cursor.epoch && position.seq === cursor.seq;
}

// A compaction can load its completion and its start from different pages.
function pairSplitCompactions(result: TimelinePathResult): TimelinePathResult {
  const { cursor } = result;
  if (!cursor) return result;
  const lanes = reconcileSplitCompactions(
    { tail: result.tail, head: result.head },
    { epoch: cursor.epoch, ranges: [cursor, ...(cursor.retainedRanges ?? [])] },
  );
  return { ...result, ...lanes };
}

// A reset, prompt jump or forward page can all end in an open snapshot.
// The latest visible row can precede a hidden event, so check the daemon position.
function resumeOpenThought(
  result: TimelinePathResult,
  input: ProcessTimelineResponseInput,
): TimelinePathResult {
  if (result.head.length || input.openTurnId === undefined) return result;
  const last = result.tail.at(-1);
  if (last?.kind !== "thought" || (last.turnId ?? null) !== input.openTurnId) return result;
  const cursor = last.timelineCursor;
  const { payload } = input;
  if (cursor?.epoch !== payload.epoch || cursor.seq !== payload.window.maxSeq) return result;
  if (!isNewOrStreamingThought(input, cursor)) return result;
  if (result.cursor?.endSeq !== cursor.seq) return result;
  if (!payload.entries.some((entry) => entry.seqEnd === cursor.seq)) return result;
  return { ...result, tail: result.tail.slice(0, -1), head: [{ ...last, status: "loading" }] };
}

export function processTimelineResponse(
  input: ProcessTimelineResponseInput,
): ProcessTimelineResponseOutput {
  const {
    payload,
    currentCursor,
    isInitializing,
    hasActiveInitDeferred,
    initRequestDirection,
    sendingClientMessageIds,
  } = input;

  // ------------------------------------------------------------------
  // Error path: reject init and leave stream state unchanged
  // ------------------------------------------------------------------
  if (payload.error) {
    return {
      commit: "apply",
      tail: input.currentTail,
      head: input.currentHead,
      cursor: currentCursor,
      cursorChanged: false,
      older: "unchanged",
      initResolution: hasActiveInitDeferred ? "reject" : null,
      clearInitializing: isInitializing,
      error: payload.error,
      sideEffects: [],
      acknowledgedClientMessageIds: [],
    };
  }

  // Entries are already free of retired rows; the retirements apply to what this client holds.
  const { tail: currentTail, head: currentHead } = retireForPage({
    payload,
    tail: input.currentTail,
    head: input.currentHead,
  });

  // ------------------------------------------------------------------
  // Convert entries to timeline units
  // ------------------------------------------------------------------
  const pageEntries = selectEntriesOwnedByTimelinePage(payload);
  const timelineUnits = pageEntries.map((entry) => ({
    seq: entry.seqStart,
    seqEnd: entry.seqEnd,
    sourceSeqRanges:
      entry.sourceSeqRanges && entry.sourceSeqRanges.length > 0
        ? entry.sourceSeqRanges
        : [{ startSeq: entry.seqStart, endSeq: entry.seqEnd }],
    event: {
      type: "timeline",
      provider: entry.provider,
      item: entry.item,
      ...(entry.turnId ? { turnId: entry.turnId } : {}),
    } as AgentStreamEventPayload,
    timestamp: new Date(entry.timestamp),
  }));

  const toHydratedEvents = (
    units: TimelineUnit[],
  ): Array<{
    event: AgentStreamEventPayload;
    timestamp: Date;
    timelineCursor: TimelinePosition;
  }> =>
    units.map(({ event, timestamp, seq, seqEnd }) => ({
      event,
      timestamp,
      timelineCursor: { epoch: payload.epoch, seq: seqEnd, anchorSeq: seq },
    }));

  // ------------------------------------------------------------------
  // Derive bootstrap policy (replace vs incremental)
  // ------------------------------------------------------------------
  const bootstrapPolicy = deriveBootstrapTailTimelinePolicy({
    direction: payload.direction,
    reset: payload.reset,
    epoch: payload.epoch,
    endCursor: payload.endCursor,
    isInitializing,
    hasActiveInitDeferred,
    currentCursor,
  });
  const replace = bootstrapPolicy.replace;
  const sideEffects: TimelineReducerSideEffect[] = [];
  const resumeTailPolicy = deriveResumeTailPolicy({
    direction: payload.direction,
    reset: payload.reset,
    epoch: payload.epoch,
    windowMaxSeq: payload.window.maxSeq,
    pageStartSeq: payload.startCursor?.seq ?? null,
    currentCursor,
    bootstrapReplace: replace,
  });
  const discard = resumeTailPolicy.kind === "discard";
  let timelineResult: TimelinePathResult;
  if (discard) {
    timelineResult = {
      tail: currentTail,
      head: currentHead,
      cursor: currentCursor,
      cursorChanged: false,
      older: "unchanged",
      sideEffects: [],
      acknowledgedClientMessageIds: deriveCanonicalAcknowledgements({
        units: timelineUnits,
        epoch: payload.epoch,
        currentTail,
        currentHead,
      }).filter((clientMessageId) => sendingClientMessageIds.includes(clientMessageId)),
    };
  } else if (payload.mergeWindow === true) {
    timelineResult = mergeTimelineWindow({
      timelineUnits,
      payload,
      currentTail,
      currentHead,
      currentCursor,
      toHydratedEvents,
    });
  } else if (replace || resumeTailPolicy.kind === "replace") {
    const isResumeReplacement = resumeTailPolicy.kind === "replace";
    timelineResult = applyTimelineReplacePath({
      timelineUnits,
      payload,
      bootstrapPolicy: isResumeReplacement
        ? { replace: true, catchUpCursor: null }
        : bootstrapPolicy,
      currentTail,
      currentHead,
      sendingClientMessageIds,
      preserveContinuity: shouldPreserveReplacementContinuity({
        isResumeReplacement,
        resumePolicy: resumeTailPolicy,
        currentEpoch: currentCursor?.epoch,
        responseEpoch: payload.epoch,
        reset: payload.reset,
      }),
      toHydratedEvents,
    });
  } else {
    timelineResult = applyTimelineIncrementalPath({
      timelineUnits,
      payload,
      currentTail,
      currentHead,
      currentCursor,
    });
  }

  if (!discard) {
    timelineResult = resumeOpenThought(pairSplitCompactions(timelineResult), input);
  }
  const nextTail = stampTimelineTurnMetrics(timelineResult.tail, payload.epoch, pageEntries);
  const nextHead = stampTimelineTurnMetrics(timelineResult.head, payload.epoch, pageEntries);
  const { cursor: nextCursor, cursorChanged } = mergeResponseActiveSegmentCursor(
    timelineResult.cursor,
    timelineResult.cursorChanged,
    currentCursor,
    payload.activeSegmentStartSeq,
  );
  sideEffects.push(...timelineResult.sideEffects);

  // ------------------------------------------------------------------
  // Flush pending agent updates side effect
  // ------------------------------------------------------------------
  sideEffects.push({ type: "flush_pending_updates" });

  // ------------------------------------------------------------------
  // Init resolution
  // ------------------------------------------------------------------
  const shouldResolveDeferredInit = shouldResolveTimelineInit({
    hasActiveInitDeferred,
    hasNewer: payload.hasNewer,
    isInitializing,
    initRequestDirection,
    responseDirection: payload.direction,
    reset: payload.reset,
  });
  const timelineResponseComplete = payload.direction !== "after" || !payload.hasNewer;
  const clearInitializing =
    (shouldResolveDeferredInit || (isInitializing && !hasActiveInitDeferred)) &&
    timelineResponseComplete;

  const initResolution: "resolve" | "reject" | null = shouldResolveDeferredInit ? "resolve" : null;
  const commit = discard ? "discard" : "apply";

  return {
    commit,
    tail: nextTail,
    head: nextHead,
    cursor: nextCursor,
    cursorChanged,
    older: timelineResult.older,
    initResolution,
    clearInitializing,
    error: null,
    sideEffects,
    acknowledgedClientMessageIds: timelineResult.acknowledgedClientMessageIds,
  };
}

// ---------------------------------------------------------------------------
// processAgentStreamEvent
// ---------------------------------------------------------------------------

export interface ProcessAgentStreamEventInput {
  event: AgentStreamEventPayload | TimelineRewindEvent;
  seq: number | undefined;
  epoch: string | undefined;
  currentTail: StreamItem[];
  currentHead: StreamItem[];
  currentCursor: TimelineCursor | undefined;
  hasAuthoritativeBaseline?: boolean;
  timestamp: Date;
}

export interface ProcessAgentStreamEventOutput {
  tail: StreamItem[];
  head: StreamItem[];
  changedTail: boolean;
  changedHead: boolean;
  cursor: TimelineCursor | null;
  cursorChanged: boolean;
  acknowledgedClientMessageIds: string[];
  taskSnapshot?: TodoEntry[];
  sideEffects: AgentStreamReducerSideEffect[];
}

export interface AgentStreamReducerEvent {
  event: AgentStreamEventPayload | TimelineRewindEvent;
  seq: number | undefined;
  epoch: string | undefined;
  timestamp: Date;
}

interface TimelineSequencingGateResult {
  shouldApplyStreamEvent: boolean;
  nextTimelineCursor: TimelineCursor | null;
  cursorChanged: boolean;
  resetLiveTimeline: boolean;
  sideEffects: AgentStreamReducerSideEffect[];
}

/**
 * What a chat's loaded rows say about a live row that does not directly follow them.
 * - `current`: the chat had caught up, so the rows in between were missed and have to be asked for.
 * - `catching-up`: the chat is already owed the rows in between.
 * - `unplaced`: also owed, and the rows it shows have no known position, so no row can follow them.
 */
export type LoadedHistoryState = "current" | "catching-up" | "unplaced";

export interface ProcessAgentStreamEventsInput {
  events: AgentStreamReducerEvent[];
  currentTail: StreamItem[];
  currentHead: StreamItem[];
  currentCursor: TimelineCursor | undefined;
  /** Defaults to `current`. */
  history?: LoadedHistoryState;
}

export interface ProcessAgentStreamEventsOutput extends Omit<
  ProcessAgentStreamEventOutput,
  "sideEffects"
> {
  /** The first event that does not follow the loaded end, and everything that arrived after it. */
  waiting: AgentStreamReducerEvent[];
  /** The loaded end after which rows were missed. Null when nothing has to be asked for. */
  missingAfter: TimelineEnd | null;
}

interface TimelineEnd {
  epoch: string;
  endSeq: number;
}

export type AgentStreamReducerSnapshot = Omit<ProcessAgentStreamEventsInput, "events">;

/**
 * Applies each chat's live events in history order. An event the loaded history does not lead up
 * to waits here, with everything that arrived after it, until a page brings the chat up to it.
 */
export interface AgentStreamReducerQueue {
  enqueue: (agentId: string, event: AgentStreamReducerEvent) => void;
  flush: () => void;
  flushAgent: (agentId: string) => void;
  /** A page of the chat's newest history was applied: continues from the end it loaded. */
  historyLoaded: (agentId: string) => void;
  /** Whether events are left that only a page of history can place. */
  hasWaitingEvents: (agentId: string) => boolean;
  /** Forgets the events of a chat that lost its transcript. Showing it again reads history. */
  discardAgent: (agentId: string) => void;
  dispose: (options?: { flush?: boolean }) => void;
}

export interface CreateAgentStreamReducerQueueInput {
  getSnapshot: (agentId: string) => AgentStreamReducerSnapshot;
  commit: (
    agentId: string,
    result: ProcessAgentStreamEventsOutput,
    appliedEvents: AgentStreamReducerEvent[],
  ) => void;
  recoverGap: (agentId: string, missingAfter: { epoch: string; endSeq: number }) => void;
  scheduleFlush: (callback: () => void) => number;
  cancelFlush: (id: number) => void;
}

function processTimelineSequencingGate(input: {
  event: AgentStreamEventPayload;
  seq: number | undefined;
  epoch: string | undefined;
  currentCursor: TimelineCursor | undefined;
  hasAuthoritativeBaseline: boolean;
}): TimelineSequencingGateResult {
  const { event, seq, epoch, currentCursor, hasAuthoritativeBaseline } = input;
  const base: TimelineSequencingGateResult = {
    shouldApplyStreamEvent: true,
    nextTimelineCursor: null,
    cursorChanged: false,
    resetLiveTimeline: false,
    sideEffects: [],
  };
  if (event.type !== "timeline" || typeof seq !== "number" || typeof epoch !== "string") {
    return base;
  }
  if (!hasAuthoritativeBaseline) {
    return base;
  }

  const decision = classifySessionTimelineSeq({
    cursor: currentCursor ? { epoch: currentCursor.epoch, endSeq: currentCursor.endSeq } : null,
    epoch,
    seq,
  });

  if (decision === "init") {
    return {
      ...base,
      nextTimelineCursor: { epoch, startSeq: seq, endSeq: seq },
      cursorChanged: true,
    };
  }
  if (decision === "accept") {
    return {
      ...base,
      nextTimelineCursor: {
        ...(currentCursor ?? { epoch, startSeq: seq, endSeq: seq }),
        epoch,
        endSeq: seq,
      },
      cursorChanged: true,
    };
  }
  if (decision === "drop_epoch" && seq === 1) {
    return {
      ...base,
      nextTimelineCursor: { epoch, startSeq: seq, endSeq: seq },
      cursorChanged: true,
      resetLiveTimeline: true,
    };
  }
  // A gap and an epoch change both mean the local cursor cannot certify the next row.
  // The epoch case is a rewind or replacement this client did not observe as an
  // invalidation; the daemon answers an `after` request carrying the stale epoch with a
  // reset tail, which installs current history. Dropping those rows would leave the chat
  // on pre-rewind history while the new epoch streams.
  if (decision === "gap" || decision === "drop_epoch") {
    return {
      ...base,
      shouldApplyStreamEvent: false,
      sideEffects: [
        {
          type: "catch_up",
          cursor: currentCursor
            ? { epoch: currentCursor.epoch, endSeq: currentCursor.endSeq }
            : { epoch, endSeq: 0 },
        },
      ],
    };
  }
  return {
    ...base,
    shouldApplyStreamEvent: false,
  };
}

/**
 * Applies a live rewind in sequence with the stream. One that does not follow the loaded end is
 * stale (already applied, or older than a page this client took) or leaves a gap to catch up.
 */
function processTimelineRewind(
  input: ProcessAgentStreamEventInput & { event: TimelineRewindEvent },
): ProcessAgentStreamEventOutput {
  const { event, seq, epoch, currentTail, currentHead, currentCursor } = input;
  const unchanged: ProcessAgentStreamEventOutput = {
    tail: currentTail,
    head: currentHead,
    changedTail: false,
    changedHead: false,
    cursor: null,
    cursorChanged: false,
    acknowledgedClientMessageIds: [],
    sideEffects: [],
  };
  if (seq === undefined || epoch === undefined) return unchanged;
  const decision =
    input.hasAuthoritativeBaseline === false
      ? "overlay"
      : classifySessionTimelineSeq({
          cursor: currentCursor
            ? { epoch: currentCursor.epoch, endSeq: currentCursor.endSeq }
            : null,
          epoch,
          seq,
        });
  if (decision === "gap" && currentCursor) {
    return {
      ...unchanged,
      sideEffects: [
        { type: "catch_up", cursor: { epoch: currentCursor.epoch, endSeq: currentCursor.endSeq } },
      ],
    };
  }
  if (decision !== "accept" && decision !== "init" && decision !== "overlay") return unchanged;
  const retired = retireRewoundStreamItems({
    tail: currentTail,
    head: currentHead,
    epoch,
    retirement: { seq, retireFromSeq: event.retireFromSeq },
  });
  let cursor: TimelineCursor | null = null;
  if (decision === "accept" && currentCursor) cursor = { ...currentCursor, endSeq: seq };
  if (decision === "init") cursor = { epoch, startSeq: seq, endSeq: seq };
  return {
    ...unchanged,
    tail: retired.tail,
    head: retired.head,
    changedTail: retired.tail !== currentTail,
    changedHead: retired.head !== currentHead,
    cursor,
    cursorChanged: cursor !== null,
  };
}

export function processAgentStreamEvent(
  input: ProcessAgentStreamEventInput,
): ProcessAgentStreamEventOutput {
  const event = input.event;
  if (event.type === "rewind") return processTimelineRewind({ ...input, event });
  const {
    seq,
    epoch,
    currentTail,
    currentHead,
    currentCursor,
    timestamp,
    hasAuthoritativeBaseline = true,
  } = input;

  const sequencing = processTimelineSequencingGate({
    event,
    seq,
    epoch,
    currentCursor,
    hasAuthoritativeBaseline,
  });
  const timelineCursor =
    event.type === "timeline" && seq !== undefined && epoch !== undefined
      ? { epoch, seq, anchorSeq: seq }
      : undefined;
  // ------------------------------------------------------------------
  // Apply stream event to tail/head
  // ------------------------------------------------------------------
  let streamResult: ReturnType<typeof applyStreamEvent>;
  if (!sequencing.shouldApplyStreamEvent) {
    streamResult = {
      tail: currentTail,
      head: currentHead,
      changedTail: false,
      changedHead: false,
    };
  } else if (!hasAuthoritativeBaseline) {
    if (event.type === "timeline" && event.item.type === "user_message") {
      streamResult = applyStreamEvent({
        tail: currentTail,
        head: currentHead,
        event,
        timestamp,
        source: "live",
        timelineCursor,
        unmatchedUserMessageInsert: "head",
      });
    } else {
      // Before history arrives, the overlay is one ordered stream. Reducing it
      // directly keeps consecutive reasoning chunks in the same row.
      const overlay = reduceStreamUpdate(currentHead, event, timestamp, {
        source: "live",
        timelineCursor,
      });
      streamResult = {
        tail: currentTail,
        head: overlay,
        changedTail: false,
        changedHead: overlay !== currentHead,
      };
    }
  } else {
    streamResult = applyStreamEvent({
      tail: sequencing.resetLiveTimeline ? [] : currentTail,
      head: sequencing.resetLiveTimeline ? [] : currentHead,
      event,
      timestamp,
      source: "live",
      timelineCursor,
      contiguousFromSeq: currentCursor?.startSeq,
    });
  }
  const { tail, head, changedTail, changedHead } = streamResult;
  const { cursor: nextTimelineCursor, cursorChanged } = advanceLiveActiveSegmentCursor({
    shouldApply: sequencing.shouldApplyStreamEvent,
    event,
    seq,
    epoch,
    nextCursor: sequencing.nextTimelineCursor,
    cursorChanged: sequencing.cursorChanged,
    currentCursor,
  });

  return {
    tail,
    head,
    changedTail,
    changedHead,
    cursor: nextTimelineCursor,
    cursorChanged,
    acknowledgedClientMessageIds: streamResult.acknowledgedClientMessageIds ?? [],
    ...(sequencing.shouldApplyStreamEvent && event.type === "timeline" && event.item.type === "todo"
      ? { taskSnapshot: event.item.items }
      : {}),
    sideEffects: sequencing.sideEffects,
  };
}

function hasTimelinePosition(
  event: AgentStreamReducerEvent,
): event is AgentStreamReducerEvent & { seq: number; epoch: string } {
  return (
    (event.event.type === "timeline" || event.event.type === "rewind") &&
    event.seq !== undefined &&
    event.epoch !== undefined
  );
}

/** Whether rows are missing between the loaded end and this event. */
function isAheadOfHistory(
  event: AgentStreamReducerEvent,
  cursor: TimelineCursor | undefined,
  history: LoadedHistoryState,
): boolean {
  // Turn and permission events write no rows, so they have no place to miss.
  if (!hasTimelinePosition(event)) return false;
  if (history === "unplaced") return true;
  const { epoch, seq } = event;
  const decision = classifySessionTimelineSeq({ cursor: cursor ?? null, epoch, seq });
  // The first row of a new epoch replaces a current chat. One still catching up has a page coming.
  if (decision === "drop_epoch") return history !== "current" || seq !== 1;
  return decision === "gap";
}

/** Applies events in order until one is ahead of the loaded history. */
export function processAgentStreamEvents(
  input: ProcessAgentStreamEventsInput,
): ProcessAgentStreamEventsOutput {
  const { history = "current" } = input;
  let tail = input.currentTail;
  let head = input.currentHead;
  let cursor = input.currentCursor;
  let changedTail = false;
  let changedHead = false;
  let cursorChanged = false;
  let taskSnapshot: TodoEntry[] | undefined;
  let waiting: AgentStreamReducerEvent[] = [];
  let missingAfter: TimelineEnd | null = null;
  const acknowledgedClientMessageIds = new Set<string>();

  for (const [index, reducerEvent] of input.events.entries()) {
    if (isAheadOfHistory(reducerEvent, cursor, history)) {
      waiting = input.events.slice(index);
      if (history === "current") {
        missingAfter = {
          epoch: cursor?.epoch ?? reducerEvent.epoch ?? "",
          endSeq: cursor?.endSeq ?? 0,
        };
      }
      break;
    }
    const result = processAgentStreamEvent({
      event: reducerEvent.event,
      seq: reducerEvent.seq,
      epoch: reducerEvent.epoch,
      currentTail: tail,
      currentHead: head,
      currentCursor: cursor,
      timestamp: reducerEvent.timestamp,
    });

    tail = result.tail;
    head = result.head;
    changedTail = changedTail || result.changedTail;
    changedHead = changedHead || result.changedHead;
    for (const clientMessageId of result.acknowledgedClientMessageIds) {
      acknowledgedClientMessageIds.add(clientMessageId);
    }
    if (result.taskSnapshot !== undefined) {
      taskSnapshot = result.taskSnapshot;
    }

    if (result.cursorChanged) {
      cursor = result.cursor ?? undefined;
      cursorChanged = true;
    }
  }

  return {
    tail,
    head,
    changedTail,
    changedHead,
    cursor: cursor ?? null,
    cursorChanged,
    acknowledgedClientMessageIds: [...acknowledgedClientMessageIds],
    ...(taskSnapshot !== undefined ? { taskSnapshot } : {}),
    waiting,
    missingAfter,
  };
}

/**
 * A chat whose history cannot be read keeps receiving events. Past this many it keeps only the
 * newest row: that row is still ahead of the loaded end, so the ones before it are read again.
 */
export const MAX_WAITING_STREAM_EVENTS = 5_000;

interface AgentEventQueue {
  events: AgentStreamReducerEvent[];
  /** The loaded end whose following rows were already asked for. */
  askedAfter: TimelineEnd | null;
}

export function createAgentStreamReducerQueue(
  input: CreateAgentStreamReducerQueueInput,
): AgentStreamReducerQueue {
  const queues = new Map<string, AgentEventQueue>();
  let scheduledFlushId: number | null = null;

  const cancelScheduledFlush = () => {
    if (scheduledFlushId === null) {
      return;
    }
    input.cancelFlush(scheduledFlushId);
    scheduledFlushId = null;
  };

  const forgetQueue = (agentId: string) => {
    queues.delete(agentId);
    if (queues.size === 0) {
      cancelScheduledFlush();
    }
  };

  /** Returns the loaded end after which rows are missing, if the waiting events prove any are. */
  const applyFollowingEvents = (agentId: string, queue: AgentEventQueue): TimelineEnd | null => {
    const { events } = queue;
    if (events.length === 0) return null;
    const result = processAgentStreamEvents({ events, ...input.getSnapshot(agentId) });
    queue.events = result.waiting;
    if (result.waiting.length === 0) forgetQueue(agentId);

    const applied = events.slice(0, events.length - result.waiting.length);
    if (applied.length > 0) input.commit(agentId, result, applied);
    return result.missingAfter;
  };

  const askOnce = (agentId: string, queue: AgentEventQueue, missingAfter: TimelineEnd | null) => {
    if (!missingAfter || isSameEnd(queue.askedAfter, missingAfter)) return;
    queue.askedAfter = missingAfter;
    input.recoverGap(agentId, missingAfter);
  };

  const flushAgent = (agentId: string) => {
    const queue = queues.get(agentId);
    if (!queue) return;
    askOnce(agentId, queue, applyFollowingEvents(agentId, queue));
  };

  const historyLoaded = (agentId: string) => {
    const queue = queues.get(agentId);
    if (!queue) return;
    let missingAfter = applyFollowingEvents(agentId, queue);
    // The daemon was asked for the rows after this end and has none, so nothing leads to the event.
    while (missingAfter && isSameEnd(queue.askedAfter, missingAfter)) {
      queue.events = queue.events.slice(1);
      if (queue.events.length === 0) forgetQueue(agentId);
      missingAfter = applyFollowingEvents(agentId, queue);
    }
    askOnce(agentId, queue, missingAfter);
  };

  const dropWaitingEvents = (agentId: string, queue: AgentEventQueue) => {
    flushAgent(agentId);
    if (queue.events.length <= MAX_WAITING_STREAM_EVENTS) return;
    const newestRow = queue.events.findLast(hasTimelinePosition);
    queue.events = newestRow ? [newestRow] : [];
  };

  const flush = () => {
    const agentIds = Array.from(queues.keys());
    for (const agentId of agentIds) {
      flushAgent(agentId);
    }
  };

  const scheduleFlush = () => {
    if (scheduledFlushId !== null) {
      return;
    }
    scheduledFlushId = input.scheduleFlush(() => {
      scheduledFlushId = null;
      flush();
    });
  };

  return {
    enqueue(agentId, event) {
      const queue = queues.get(agentId);
      if (queue) {
        queue.events.push(event);
        if (queue.events.length > MAX_WAITING_STREAM_EVENTS) dropWaitingEvents(agentId, queue);
      } else {
        queues.set(agentId, { events: [event], askedAfter: null });
      }
      scheduleFlush();
    },
    flush,
    flushAgent,
    historyLoaded,
    hasWaitingEvents: (agentId) => {
      flushAgent(agentId);
      return queues.has(agentId);
    },
    discardAgent: forgetQueue,
    dispose(options) {
      cancelScheduledFlush();
      if (options?.flush) {
        flush();
      }
      queues.clear();
    },
  };
}

function isSameEnd(left: TimelineEnd | null, right: TimelineEnd): boolean {
  return left?.epoch === right.epoch && left.endSeq === right.endSeq;
}

interface StreamStatePatch {
  tail?: StreamItem[];
  head?: StreamItem[];
  acknowledgedClientMessageIds?: readonly string[];
  deliveredQueueMessageIds?: readonly string[];
  taskSnapshot?: TodoEntry[];
}

const DELIVERED_TOOL_CALL_PREFIXES = ["paseo-agent-message:", "paseo-change-request:"] as const;

function extractDeliveredQueueMessageIds(events: readonly AgentStreamReducerEvent[]): string[] {
  const ids: string[] = [];
  for (const { event } of events) {
    if (event.type !== "timeline") continue;
    if (event.item.type === "user_message" && event.turnId) {
      if (event.item.clientMessageId) ids.push(event.item.clientMessageId);
      if (event.item.messageId && event.item.messageId !== event.item.clientMessageId) {
        ids.push(event.item.messageId);
      }
      continue;
    }
    if (event.item.type === "tool_call") {
      const callId = event.item.callId;
      for (const prefix of DELIVERED_TOOL_CALL_PREFIXES) {
        if (callId.startsWith(prefix)) {
          ids.push(callId.slice(prefix.length));
          break;
        }
      }
    }
  }
  return ids;
}

export function deriveAgentStreamTurnLiveness(
  events: readonly AgentStreamReducerEvent[],
): TurnLivenessTransition[] {
  const transitions: TurnLivenessTransition[] = [];
  for (const { event, timestamp } of events) {
    if (event.type === "turn_started") {
      transitions.push({
        type: "stream_open",
        turn: { turnId: event.turnId ?? null, startedAt: timestamp },
      });
    } else if (event.type === "timeline" && event.item.type === "user_message" && event.turnId) {
      // Accepted user prompts broadcast before turn_started; opening liveness on the prompt
      // itself anchors the running turn to its prompt on the very first commit.
      transitions.push({
        type: "stream_open",
        turn: { turnId: event.turnId, startedAt: timestamp },
        fromPrompt: true,
      });
    } else if (event.type === "turn_completed" || event.type === "turn_canceled") {
      transitions.push({
        type: "stream_close",
        turnId: event.turnId ?? null,
        ...(event.nextTurnPending ? { nextTurnPending: true } : {}),
      });
    } else if (event.type === "turn_failed") {
      transitions.push({ type: "stream_close", turnId: event.turnId ?? null });
    }
  }
  return transitions;
}

export interface CreateSessionAgentStreamReducerQueueInput {
  serverId: string;
  setAgentStreamState: (serverId: string, agentId: string, state: StreamStatePatch) => void;
  setAgentTimelineCursor: (
    serverId: string,
    state: (prev: Map<string, TimelineCursor>) => Map<string, TimelineCursor>,
  ) => void;
  recoverTimelineGap: (agentId: string, cursor: { epoch: string; endSeq: number }) => void;
  onCommitted?: (agentId: string) => void;
}

interface ScheduledReducerFlush {
  frameId: number | null;
  timerId: ReturnType<typeof setTimeout>;
}

const scheduledReducerFlushes = new Map<number, ScheduledReducerFlush>();
let nextScheduledReducerFlushId = 1;

function clearScheduledReducerFlush(handle: ScheduledReducerFlush): void {
  if (handle.frameId !== null) {
    cancelAnimationFrame(handle.frameId);
  }
  clearTimeout(handle.timerId);
}

// Commit deltas on a frame boundary so text lands in step with paint instead of on
// an arbitrary timer that drifts on and off the display beat. A frame callback
// never fires in a hidden tab, so a timer races it and wins when nothing is
// painting — the store has to keep advancing either way.
function scheduleAgentStreamReducerFlush(callback: () => void): number {
  const id = nextScheduledReducerFlushId;
  nextScheduledReducerFlushId += 1;

  const run = () => {
    const handle = scheduledReducerFlushes.get(id);
    if (!handle) {
      return;
    }
    scheduledReducerFlushes.delete(id);
    clearScheduledReducerFlush(handle);
    callback();
  };

  const timerId = setTimeout(run, AGENT_STREAM_REDUCER_FLUSH_DELAY_MS);
  const frameId = typeof requestAnimationFrame === "function" ? requestAnimationFrame(run) : null;
  scheduledReducerFlushes.set(id, { frameId, timerId });
  return id;
}

function cancelAgentStreamReducerFlush(id: number) {
  const handle = scheduledReducerFlushes.get(id);
  if (!handle) {
    return;
  }
  scheduledReducerFlushes.delete(id);
  clearScheduledReducerFlush(handle);
}

function deriveLoadedHistoryState(input: {
  timeline: AgentTimelineState;
  currentTail: StreamItem[];
  currentHead: StreamItem[];
  currentCursor: TimelineCursor | undefined;
}): LoadedHistoryState {
  const { timeline, currentTail, currentHead, currentCursor } = input;
  if (timeline.status === "synced") {
    return timeline.newer === "available" ? "catching-up" : "current";
  }
  if (currentCursor) return "catching-up";
  // A new chat can already show the prompt it was created with. The daemon's first row follows it.
  const isEmpty = currentTail.every(isAwaitingDaemonRow) && currentHead.every(isAwaitingDaemonRow);
  return isEmpty ? "catching-up" : "unplaced";
}

export function createSessionAgentStreamReducerQueue(
  input: CreateSessionAgentStreamReducerQueueInput,
): AgentStreamReducerQueue {
  const { serverId, setAgentStreamState, setAgentTimelineCursor, recoverTimelineGap, onCommitted } =
    input;

  return createAgentStreamReducerQueue({
    getSnapshot: (agentId) => {
      const session = useSessionStore.getState().sessions[serverId];
      const timeline = selectAgentTimelineState(session, agentId);
      const currentTail = timeline.status === "cold" ? [] : timeline.items;
      const currentHead = session?.agentStreamHead.get(agentId) ?? [];
      const currentCursor = session?.agentTimelineCursor.get(agentId);
      return {
        currentTail,
        currentHead,
        currentCursor,
        history: deriveLoadedHistoryState({ timeline, currentTail, currentHead, currentCursor }),
      };
    },
    commit: (agentId, result, events) => {
      for (const { event, seq, epoch } of events) {
        if (event.type !== "rewind" || seq === undefined || epoch === undefined) continue;
        useSessionStore.getState().recordAgentTimelineRewind(serverId, agentId, { epoch, seq });
      }
      const deliveredQueueMessageIds = extractDeliveredQueueMessageIds(events);
      if (
        result.changedTail ||
        result.changedHead ||
        result.acknowledgedClientMessageIds.length > 0 ||
        deliveredQueueMessageIds.length > 0 ||
        result.taskSnapshot !== undefined
      ) {
        setAgentStreamState(serverId, agentId, {
          ...(result.changedTail ? { tail: result.tail } : {}),
          ...(result.changedHead ? { head: result.head } : {}),
          ...(result.acknowledgedClientMessageIds.length > 0
            ? { acknowledgedClientMessageIds: result.acknowledgedClientMessageIds }
            : {}),
          ...(deliveredQueueMessageIds.length > 0 ? { deliveredQueueMessageIds } : {}),
          ...(result.taskSnapshot !== undefined ? { taskSnapshot: result.taskSnapshot } : {}),
        });
      }
      if (result.cursorChanged && result.cursor) {
        const nextCursor = result.cursor;
        const lastEvent = events.at(-1);
        setAgentTimelineCursor(serverId, (prev) => {
          const current = prev.get(agentId);
          if (
            current &&
            lastEvent &&
            typeof lastEvent.seq === "number" &&
            typeof lastEvent.epoch === "string" &&
            current.epoch === lastEvent.epoch &&
            lastEvent.seq >= current.startSeq &&
            lastEvent.seq <= current.endSeq
          ) {
            return prev;
          }
          if (
            current &&
            current.epoch === nextCursor.epoch &&
            current.startSeq === nextCursor.startSeq &&
            current.endSeq === nextCursor.endSeq
          ) {
            return prev;
          }
          const next = new Map(prev);
          next.set(agentId, nextCursor);
          return next;
        });
      }
      onCommitted?.(agentId);
    },
    recoverGap: recoverTimelineGap,
    scheduleFlush: scheduleAgentStreamReducerFlush,
    cancelFlush: cancelAgentStreamReducerFlush,
  });
}
