/**
 * [p27-c2/f8] MutationBuffer time-slicing scheduler primitives.
 *
 * Prism fork additions (C2). Upstream rrweb has no equivalent — the
 * `asyncMutationProcessing` key was verified unoccupied on upstream main
 * (P27 补证①, 2026-12-08) before this module was introduced.
 *
 * Contents:
 *  - option resolution + defaults (v3 §5 parameter table)
 *  - per-buffer diagnostics (C3: dropped / escalation & level histograms /
 *    per-phase timing / tick stats / yield primitive / errors)
 *  - monotonic clock helper (performance.now with Date.now fallback)
 *  - escalation ladder budgets (8/16/32/48ms by default, hard-capped by
 *    maxTickMs — P27 v3 §5 闸①)
 *  - yield-to-main primitive chain: scheduler.yield → MessageChannel →
 *    setTimeout(0). queueMicrotask / requestIdleCallback are deliberately
 *    NOT used (D8: microtasks do not unblock the main thread; rIC is
 *    starvation-prone).
 *  - stop-time stats aggregation for `stop.__prismScheduling` (F6)
 */
import type { AsyncMutationProcessing } from '../types';

export type YieldPrimitive =
  | 'override'
  | 'scheduler-yield'
  | 'message-channel'
  | 'set-timeout';

/** Resolved slice options (defaults per v3 §5 parameter table). */
export interface ResolvedSliceOptions {
  enabled: boolean;
  budgetMs: number;
  maxTickMs: number;
  yieldMode: 'auto' | YieldPrimitive;
  maxPendingRecords: number;
  maxQueueDelayMs: number;
  drainBudgetMs: number;
  timestampMode: 'finalize' | 'collect';
  yieldFn?: () => PromiseLike<void>;
}

const DEFAULTS: Omit<ResolvedSliceOptions, 'enabled' | 'yieldFn'> = {
  budgetMs: 8,
  maxTickMs: 48,
  yieldMode: 'auto',
  maxPendingRecords: 50000,
  maxQueueDelayMs: 3000,
  drainBudgetMs: 50,
  timestampMode: 'finalize',
};

const YIELD_MODES: ReadonlySet<string> = new Set([
  'auto',
  'scheduler-yield',
  'message-channel',
  'set-timeout',
]);

let warnedTimestampMode = false;

/**
 * Resolve the `asyncMutationProcessing` record option (boolean | options
 * object | undefined) into concrete values. Absent or falsy → disabled
 * (original synchronous path, zero diff). `timestampMode: 'collect'` is
 * reserved per D7 but not yet implemented — warned once, behaves as
 * 'finalize' (payload timestamp stamped by wrappedEmit at mutationCb time).
 */
export function resolveAsyncMutationOptions(
  input: AsyncMutationProcessing | undefined,
): ResolvedSliceOptions {
  const enabled =
    input === true ||
    (typeof input === 'object' && input !== null && input.enabled === true);
  const raw =
    typeof input === 'object' && input !== null
      ? (input as Partial<ResolvedSliceOptions>)
      : {};
  let timestampMode: ResolvedSliceOptions['timestampMode'] =
    DEFAULTS.timestampMode;
  if (raw.timestampMode === 'collect') {
    if (!warnedTimestampMode) {
      warnedTimestampMode = true;
      console.warn(
        "[p27] asyncMutationProcessing.timestampMode='collect' is reserved (D7) but not implemented yet; falling back to 'finalize'.",
      );
    }
    timestampMode = 'finalize';
  }
  const yieldMode =
    raw.yieldMode && YIELD_MODES.has(raw.yieldMode)
      ? (raw.yieldMode as ResolvedSliceOptions['yieldMode'])
      : DEFAULTS.yieldMode;
  const num = (v: unknown, d: number): number =>
    typeof v === 'number' && Number.isFinite(v) && v >= 0 ? v : d;
  return {
    enabled,
    budgetMs: num(raw.budgetMs, DEFAULTS.budgetMs),
    maxTickMs: num(raw.maxTickMs, DEFAULTS.maxTickMs),
    yieldMode,
    maxPendingRecords: num(raw.maxPendingRecords, DEFAULTS.maxPendingRecords),
    maxQueueDelayMs: num(raw.maxQueueDelayMs, DEFAULTS.maxQueueDelayMs),
    drainBudgetMs: num(raw.drainBudgetMs, DEFAULTS.drainBudgetMs),
    timestampMode,
    yieldFn: raw.yieldFn,
  };
}

// ---------------------------------------------------------------------------
// [p27-c3] diagnostics
// ---------------------------------------------------------------------------

export interface SlicePhaseStat {
  /** 'collect' or one of the pack segments */
  phase: 'collect' | 'mapRemoves' | 'movedSet' | 'addedSet' | 'texts' | 'attributes';
  ticks: number;
  consumed: number;
  totalMs: number;
  maxMs: number;
}

export interface SliceDiagnostics {
  /** MO records dropped at stop (drain budget exhausted) */
  dropped: number;
  droppedBatches: number;
  /** records force-completed past the drain deadline (G1.2 overrun) */
  pendingSlices: number;
  /** enqueue-time escalation level counts, index 0..3 */
  escalateHistogram: [number, number, number, number];
  /** tick-time escalation level counts (budget actually used) */
  levelHistogram: [number, number, number, number];
  /** per-segment timing (H6: case4/5 per-tick histogram evidence) */
  phaseHistogram: SlicePhaseStat[];
  tickCount: number;
  maxTickMs: number;
  yieldPrimitive: YieldPrimitive;
  errors: number;
}

/** Per-buffer result of `drainSync` at stop time. */
export interface SliceDrainResult {
  dropped: number;
  droppedBatches: number;
  pendingSlices: number;
  forcedComplete: boolean;
  overrunMs: number;
}

/**
 * [p27-c2/f6] Aggregate shape attached to the record stop closure as
 * `stop.__prismScheduling`. sdk S3 reads this after stop() to forward
 * telemetry; consumers must treat it as optional.
 */
export interface PrismSchedulingStats {
  dropped: number;
  droppedBatches: number;
  pendingSlices: number;
  escalateHistogram: number[];
  levelHistogram: number[];
  phaseHistogram: SlicePhaseStat[];
  tickCount: number;
  maxTickMs: number;
  yieldPrimitive: string;
  errors: number;
  buffers: number;
}

interface SliceDiagProvider {
  getSliceDiagnostics(): Readonly<SliceDiagnostics>;
}

/**
 * Sum diagnostics across a record's buffers + their drain results into the
 * `stop.__prismScheduling` payload.
 */
export function aggregateSchedulingStats(
  buffers: SliceDiagProvider[],
  drains: SliceDrainResult[],
): PrismSchedulingStats {
  const stats: PrismSchedulingStats = {
    dropped: 0,
    droppedBatches: 0,
    pendingSlices: 0,
    escalateHistogram: [0, 0, 0, 0],
    levelHistogram: [0, 0, 0, 0],
    phaseHistogram: [],
    tickCount: 0,
    maxTickMs: 0,
    yieldPrimitive: '',
    errors: 0,
    buffers: buffers.length,
  };
  const phaseIndex = new Map<string, SlicePhaseStat>();
  buffers.forEach((buf, i) => {
    const d = buf.getSliceDiagnostics();
    const drain = drains[i];
    if (drain) {
      stats.dropped += drain.dropped;
      stats.droppedBatches += drain.droppedBatches;
      stats.pendingSlices += drain.pendingSlices;
    } else {
      stats.dropped += d.dropped;
      stats.droppedBatches += d.droppedBatches;
      stats.pendingSlices += d.pendingSlices;
    }
    d.escalateHistogram.forEach((v, idx) => {
      stats.escalateHistogram[idx] += v;
    });
    d.levelHistogram.forEach((v, idx) => {
      stats.levelHistogram[idx] += v;
    });
    d.phaseHistogram.forEach((p) => {
      let agg = phaseIndex.get(p.phase);
      if (!agg) {
        agg = { phase: p.phase, ticks: 0, consumed: 0, totalMs: 0, maxMs: 0 };
        phaseIndex.set(p.phase, agg);
        stats.phaseHistogram.push(agg);
      }
      agg.ticks += p.ticks;
      agg.consumed += p.consumed;
      agg.totalMs += p.totalMs;
      if (p.maxMs > agg.maxMs) agg.maxMs = p.maxMs;
    });
    stats.tickCount += d.tickCount;
    if (d.maxTickMs > stats.maxTickMs) stats.maxTickMs = d.maxTickMs;
    stats.errors += d.errors;
    if (!stats.yieldPrimitive) stats.yieldPrimitive = d.yieldPrimitive;
  });
  return stats;
}

/** Escalation level 0..3 → tick budget (ms). index 3 is the hard top. */
export const ESCALATION_BUDGET_LADDER: readonly [number, number, number, number] =
  [8, 16, 32, 48];

/** Monotonic-ish clock. performance.now where available, Date.now otherwise. */
export function monotonicNow(): number {
  if (typeof performance !== 'undefined' && performance.now) {
    return performance.now();
  }
  return Date.now();
}

/**
 * Budget for a tick at the given escalation level:
 * base budget doubling per level, last rung is maxTickMs (hard top),
 * everything clamped to maxTickMs. With defaults (budgetMs=8, maxTickMs=48)
 * this yields the v3 ladder 8/16/32/48.
 */
export function tickBudgetForLevel(
  level: number,
  budgetMs: number,
  maxTickMs: number,
): number {
  const idx = Math.max(0, Math.min(ESCALATION_BUDGET_LADDER.length - 1, level));
  const ladder = [
    budgetMs,
    budgetMs * 2,
    budgetMs * 4,
    maxTickMs,
  ] as const;
  return Math.min(ladder[idx], maxTickMs);
}

// ---------------------------------------------------------------------------
// MessageChannel singleton — one channel per JS realm, FIFO queue of resolvers.
// ---------------------------------------------------------------------------

interface PendingYield {
  resolve: () => void;
}

let sharedChannel: MessageChannel | null = null;
const pendingYields: PendingYield[] = [];

function ensureMessageChannel(): MessageChannel | null {
  if (sharedChannel) return sharedChannel;
  if (typeof MessageChannel === 'undefined') return null;
  sharedChannel = new MessageChannel();
  sharedChannel.port1.onmessage = () => {
    // FIFO: message events are delivered in post order; shift the oldest.
    const next = pendingYields.shift();
    next?.resolve();
  };
  return sharedChannel;
}

function yieldViaMessageChannel(): Promise<void> {
  const ch = ensureMessageChannel();
  if (!ch) return yieldViaSetTimeout();
  return new Promise<void>((resolve) => {
    pendingYields.push({ resolve });
    ch.port2.postMessage(null);
  });
}

function yieldViaSetTimeout(): Promise<void> {
  return new Promise<void>((resolve) => {
    setTimeout(resolve, 0);
  });
}

function yieldViaSchedulerYield(): Promise<void> {
  // scheduler.yield is Chromium 115+; guarded dynamically.
  const sched = (globalThis as { scheduler?: { yield?: () => Promise<void> } })
    .scheduler;
  if (sched && typeof sched.yield === 'function') {
    return sched.yield();
  }
  return yieldViaMessageChannel();
}

/**
 * Build the yield function for a MutationBuffer.
 *
 * @param mode 'auto' walks the degradation chain
 *        (scheduler.yield → MessageChannel → setTimeout(0));
 *        explicit modes pin one primitive (test/diagnostic use).
 * @param override host/test seam — when provided it always wins and the
 *        reported primitive becomes 'override'.
 * @returns the yield thunk and the primitive actually in effect (for diag).
 */
export function createYieldToMain(
  mode: 'auto' | YieldPrimitive,
  override?: () => PromiseLike<void>,
): { yieldToMain: () => PromiseLike<void>; primitive: YieldPrimitive } {
  if (override) {
    return { yieldToMain: override, primitive: 'override' };
  }
  switch (mode) {
    case 'scheduler-yield':
      return { yieldToMain: yieldViaSchedulerYield, primitive: 'scheduler-yield' };
    case 'message-channel':
      return {
        yieldToMain: yieldViaMessageChannel,
        primitive: 'message-channel',
      };
    case 'set-timeout':
      return { yieldToMain: yieldViaSetTimeout, primitive: 'set-timeout' };
    case 'auto':
    default: {
      // Detection: scheduler.yield if present, else MessageChannel, else
      // setTimeout. Detection is by feature presence; scheduler.yield and
      // MessageChannel both exist in all supported Chromium webviews.
      const sched = (
        globalThis as { scheduler?: { yield?: () => Promise<void> } }
      ).scheduler;
      if (sched && typeof sched.yield === 'function') {
        return {
          yieldToMain: yieldViaSchedulerYield,
          primitive: 'scheduler-yield',
        };
      }
      if (typeof MessageChannel !== 'undefined') {
        return {
          yieldToMain: yieldViaMessageChannel,
          primitive: 'message-channel',
        };
      }
      return { yieldToMain: yieldViaSetTimeout, primitive: 'set-timeout' };
    }
  }
}

/**
 * [p27-c2/f6] The record stop closure augmented with prism scheduling
 * telemetry. Present when any buffer of the record had slicing enabled;
 * consumers (sdk S3) must treat the property as optional.
 */
export type PrismStopHandler = (() => void) & {
  __prismScheduling?: PrismSchedulingStats;
};
