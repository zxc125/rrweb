/**
 * @vitest-environment jsdom
 *
 * [p27-c2] MutationBuffer time-slicing tests (T-series, v3 §8.1).
 *
 * Strategy: drive `MutationBuffer` directly (no puppeteer) with a manual
 * yield override — every tick boundary is queued as a resolvable thunk, so
 * tests step the pipeline deterministically (T1b's "mutate between ticks"
 * needs exactly that). Budget 0 = pause after every record/segment item;
 * a huge budget = one tick per batch (≈∞ for batch content).
 *
 * Upstream caveat, AMENDED by the P27-fix (see the "P27-fix cross-batch
 * pending nextSibling" describe below): upstream 2.4.0 skipped a node whose
 * next sibling had no mirror id ("Couldn't find mirror id for nextSibling"
 * warn + drop). The fork now walks past unrecorded siblings like
 * IGNORED_NODE ones, so cross-batch body siblings survive; the pre-existing
 * multi-batch scenarios below still keep batches in per-batch container
 * slots to stay independent of anchoring semantics.
 *
 * Buffer-level payloads carry no timestamps (wrappedEmit stamps them at
 * mutationCb, i.e. finalize order) — so golden equivalence asserts
 * deep-equal payloads, and T9 asserts the FIFO emission order that makes
 * finalize-order timestamps monotonic.
 */
import { describe, it, expect, vi, afterEach } from 'vitest';

vi.setConfig({ testTimeout: 30_000 });
import { Mirror, snapshot } from 'rrweb-snapshot';
import MutationBuffer from '../../src/record/mutation';
import { tickBudgetForLevel } from '../../src/record/mutation-scheduler';
import {
  registerErrorHandler,
  unregisterErrorHandler,
} from '../../src/record/error-handler';
import record from '../../src/record';
import {
  EventType,
  IncrementalSource,
  type eventWithTime,
  type listenerHandler,
} from '@rrweb/types';
import type {
  MutationBufferParam,
  AsyncMutationProcessing,
} from '../../src/types';

// ---------------------------------------------------------------------------
// helpers
// ---------------------------------------------------------------------------

interface ManualYield {
  yieldFn: () => PromiseLike<void>;
  /** number of tick boundaries currently queued */
  queued: () => number;
  /** fire n queued boundaries (one tick each), settling between */
  step: (n?: number) => Promise<void>;
  /** fire boundaries until none left (guarding against runaway chains) */
  flushAll: () => Promise<number>;
}

function createManualYield(): ManualYield {
  const pending: Array<() => void> = [];
  const settle = async () => {
    await new Promise((r) => setTimeout(r, 0));
    await Promise.resolve();
  };
  return {
    yieldFn: () =>
      new Promise<void>((resolve) => {
        pending.push(resolve);
      }),
    queued: () => pending.length,
    step: async (n = 1) => {
      for (let i = 0; i < n; i++) {
        if (!pending.length) {
          await new Promise((r) => setTimeout(r, 0));
        }
        const fire = pending.shift();
        if (!fire) return;
        fire();
        await settle();
      }
    },
    flushAll: async () => {
      let fired = 0;
      while (pending.length) {
        pending.shift()!();
        await settle();
        fired++;
        if (fired > 100000) throw new Error('tick chain did not drain');
      }
      await settle();
      return fired;
    },
  };
}

function createBuffer(
  doc: Document,
  mirror: Mirror,
  mutationCb: (p: unknown) => void = () => undefined,
  asyncMutationProcessing?: AsyncMutationProcessing,
  yieldFn?: () => PromiseLike<void>,
): MutationBuffer {
  const buffer = new MutationBuffer();
  const noopManager = {
    addShadowRoot: vi.fn(),
    removeShadowRootsIn: vi.fn(),
    reset: vi.fn(),
  };
  let opts: AsyncMutationProcessing | undefined = asyncMutationProcessing;
  if (typeof opts === 'object' && opts !== null && yieldFn) {
    opts = {
      ...(opts as Record<string, unknown>),
      yieldFn,
    } as AsyncMutationProcessing;
  }
  buffer.init({
    mutationCb: mutationCb as never,
    blockClass: 'rr-block',
    blockSelector: null,
    maskTextClass: 'rr-mask',
    maskTextSelector: null,
    inlineStylesheet: true,
    maskInputOptions: {},
    maskTextFn: undefined,
    maskInputFn: undefined,
    keepIframeSrcFn: () => false,
    recordCanvas: false,
    inlineImages: false,
    slimDOMOptions: {},
    dataURLOptions: {},
    doc,
    mirror,
    iframeManager: {
      addIframe: vi.fn(),
      attachIframe: vi.fn(),
    },
    stylesheetManager: {
      trackLinkElement: vi.fn(),
      attachLinkElement: vi.fn(),
    },
    shadowDomManager: noopManager,
    processedNodeManager: {
      inOtherBuffer: () => false,
      add: () => undefined,
    },
    asyncMutationProcessing: opts,
  } as unknown as MutationBufferParam);
  return buffer;
}

function childListMutation(
  target: Node,
  added: Node[] = [],
  removed: Node[] = [],
): MutationRecord {
  return {
    type: 'childList',
    target,
    addedNodes: added as unknown as NodeList,
    removedNodes: removed as unknown as NodeList,
    previousSibling: null,
    nextSibling: null,
    attributeName: null,
    attributeNamespace: null,
    oldValue: null,
  } as unknown as MutationRecord;
}

function attributesMutation(
  target: Element,
  attributeName: string,
  oldValue: string | null,
): MutationRecord {
  return {
    type: 'attributes',
    target,
    addedNodes: [] as unknown as NodeList,
    removedNodes: [] as unknown as NodeList,
    previousSibling: null,
    nextSibling: null,
    attributeName,
    attributeNamespace: null,
    oldValue,
  } as unknown as MutationRecord;
}

function characterDataMutation(target: Node, oldValue: string): MutationRecord {
  return {
    type: 'characterData',
    target,
    addedNodes: [] as unknown as NodeList,
    removedNodes: [] as unknown as NodeList,
    previousSibling: null,
    nextSibling: null,
    attributeName: null,
    attributeNamespace: null,
    oldValue,
  } as unknown as MutationRecord;
}

interface RunContext {
  doc: Document;
  mirror: Mirror;
  slots: HTMLElement[];
}

/**
 * Fresh document + baseline snapshot so mirror ids are deterministic.
 * `slotCount` pre-created empty container divs: batch i appends into
 * slot[i] so a batch's added nodes never border another batch's
 * not-yet-serialized nodes as body siblings.
 */
function setupDoc(slotCount = 0): RunContext {
  const doc = document.implementation.createHTMLDocument();
  doc.body.innerHTML =
    '<div id="anchor">anchor</div>' +
    Array.from({ length: slotCount }, () => '<div class="slot"></div>').join(
      '',
    );
  const mirror = new Mirror();
  snapshot(doc, { mirror });
  const slots = Array.from(
    doc.body.querySelectorAll('.slot'),
  ) as HTMLElement[];
  return { doc, mirror, slots };
}

/**
 * One full run over a mutation script with the given mode; returns payloads.
 * The buffer is initialized on the CALLER's document/mirror (ctx) — the
 * script's records and DOM refer to that same document, so payload ids and
 * filters are exercised for real (a private doc here would leave mirror
 * lookups missing on every node and every payload empty).
 */
async function runScript(
  ctx: RunContext,
  batches: MutationRecord[][],
  opts: {
    asyncMutationProcessing?: AsyncMutationProcessing;
    manual?: ManualYield;
  } = {},
): Promise<unknown[]> {
  const emitted: unknown[] = [];
  const buffer = createBuffer(
    ctx.doc,
    ctx.mirror,
    (p) => emitted.push(p),
    opts.asyncMutationProcessing,
    opts.manual?.yieldFn,
  );
  for (const batch of batches) {
    buffer.processMutations(batch);
    if (opts.manual) await opts.manual.flushAll();
  }
  if (opts.manual) await opts.manual.flushAll();
  return emitted;
}

/**
 * Normalize payloads for cross-run comparison. rrweb-snapshot's genId is a
 * module-level counter, so two runs in one test file get different mirror-id
 * baselines (and rootId is undefined for the file's first document, numeric
 * afterwards). Canonicalize by remapping every id to first-occurrence order
 * within the run and dropping rootId (single-document runs are semantically
 * identical regardless of the doc's counter position). What survives is
 * exactly the serialization/fold ORDER equivalence the goldens assert.
 */
function canonicalize(payloads: unknown[]): unknown[] {
  const map = new Map<number, number>();
  let next = 1;
  const id = (v: unknown): unknown => {
    if (typeof v !== 'number' || !Number.isFinite(v) || v <= 0) return v;
    if (!map.has(v)) map.set(v, next++);
    return map.get(v);
  };
  const walk = (x: unknown): unknown => {
    if (Array.isArray(x)) return x.map(walk);
    if (x && typeof x === 'object') {
      const o = x as Record<string, unknown>;
      const out: Record<string, unknown> = {};
      for (const k of Object.keys(o)) {
        if (k === 'rootId') continue; // baseline noise — see docstring
        if (k === 'id' || k === 'parentId' || k === 'nextId') {
          out[k] = id(o[k]);
        } else {
          out[k] = walk(o[k]);
        }
      }
      return out;
    }
    return x;
  };
  return payloads.map(walk);
}

afterEach(() => {
  unregisterErrorHandler();
  vi.restoreAllMocks();
});

// ---------------------------------------------------------------------------
// T1 — batch-boundary golden equivalence (G5: with collapse whitelist)
// ---------------------------------------------------------------------------

describe('T1 batch-boundary golden equivalence', () => {
  /** script touching adds + texts + attributes across three batches */
  function buildScript(doc: Document, slots: HTMLElement[]) {
    const batches: MutationRecord[][] = [];
    const d1 = doc.createElement('div');
    d1.id = 'd1';
    const s1 = doc.createElement('span');
    s1.textContent = 'one';
    d1.append(s1);
    const d2 = doc.createElement('div');
    d2.id = 'd2';
    const s2 = doc.createElement('span');
    s2.textContent = 'two';
    d2.append(s2);
    const anchor = doc.getElementById('anchor')!;
    batches.push([childListMutation(slots[0], [d1], [])]);
    batches.push([childListMutation(slots[1], [d2], [])]);
    batches.push([
      attributesMutation(anchor, 'class', null),
      characterDataMutation(s1.firstChild!, ''),
    ]);
    // apply to the DOM so inDom/mirror checks see the final state
    slots[0].appendChild(d1);
    slots[1].appendChild(d2);
    anchor.setAttribute('class', 'c1');
    s1.textContent = 'one!';
    return batches;
  }

  it('budget 0 vs huge budget vs disabled: identical payloads (non-empty sanity)', async () => {
    const ctxSync = setupDoc(2);
    const sync = await runScript(
      ctxSync,
      buildScript(ctxSync.doc, ctxSync.slots),
      { asyncMutationProcessing: false },
    );
    // guard against vacuous equivalence: the golden must exercise real
    // payloads (adds + texts + attributes), not compare empty arrays
    expect(sync.length).toBeGreaterThan(0);
    const syncAdds = sync.reduce(
      (n, p) => n + (p as { adds: unknown[] }).adds.length,
      0,
    );
    expect(syncAdds).toBeGreaterThan(0);

    const ctxSliced = setupDoc(2);
    const manual = createManualYield();
    const sliced = await runScript(
      ctxSliced,
      buildScript(ctxSliced.doc, ctxSliced.slots),
      {
        asyncMutationProcessing: { enabled: true, budgetMs: 0, maxTickMs: 48 },
        manual,
      },
    );

    const ctxOne = setupDoc(2);
    const oneTick = await runScript(
      ctxOne,
      buildScript(ctxOne.doc, ctxOne.slots),
      {
        asyncMutationProcessing: {
          enabled: true,
          budgetMs: 1e9,
          maxTickMs: 1e9,
        },
        manual: createManualYield(),
      },
    );

    expect(sliced).toHaveLength(sync.length);
    expect(oneTick).toHaveLength(sync.length);
    expect(canonicalize(sliced)).toEqual(canonicalize(sync));
    expect(canonicalize(oneTick)).toEqual(canonicalize(sync));
  });
});

// ---------------------------------------------------------------------------
// T1b — collapse special case (G5/D20): add+remove racing a tick boundary
// ---------------------------------------------------------------------------

describe('T1b collapse special case (whitelist)', () => {
  it('add-then-remove across a tick boundary: mirror end state is identical; event stream collapses to empty (declared exception)', async () => {
    // sync run: batch1 adds n (serialized + add event), batch2 removes n
    // (remove event) → 2 events. sliced run with budget 0: n sits unserialized
    // in addedSet across the tick boundary; the remove record drops it from
    // addedSet, serialization then skips it (parent-less), the remove is
    // filtered (never serialized) → 0 events. v3 declares this the one
    // sanctioned diff (add+remove nets to the same replay state).
    const docA = setupDoc();
    const syncEmitted: unknown[] = [];
    const bufA = createBuffer(docA.doc, docA.mirror, (p) =>
      syncEmitted.push(p),
    );
    const nA = docA.doc.createElement('div');
    docA.doc.body.appendChild(nA);
    bufA.processMutations([childListMutation(docA.doc.body, [nA])]);
    const idA = docA.mirror.getId(nA); // serialized by the add
    expect(idA).toBeGreaterThan(0);
    nA.remove();
    bufA.processMutations([childListMutation(docA.doc.body, [], [nA])]);
    expect(syncEmitted).toHaveLength(2); // add + remove

    const docB = setupDoc();
    const sliceEmitted: unknown[] = [];
    const manual = createManualYield();
    const bufB = createBuffer(
      docB.doc,
      docB.mirror,
      (p) => sliceEmitted.push(p),
      { enabled: true, budgetMs: 0 },
      manual.yieldFn,
    );
    const nB = docB.doc.createElement('div');
    docB.doc.body.appendChild(nB);
    bufB.processMutations([childListMutation(docB.doc.body, [nB])]);
    // n is parked in the session (unserialized); remove it from the DOM and
    // feed the removal record while the session is still in flight
    nB.remove();
    bufB.processMutations([childListMutation(docB.doc.body, [], [nB])]);
    await manual.flushAll();
    expect(sliceEmitted).toHaveLength(0); // collapsed

    // G5's assertion form: mirror end state identical + event streams
    // replay-equivalent (add+remove ≡ nothing), NOT field-equal. Probes are
    // the idNodeMap (has/getNode) — nodeMetaMap survives removals by design.
    expect(docA.mirror.has(idA)).toBe(false);
    expect(docA.mirror.getNode(idA)).toBeNull();
    expect(docB.mirror.getIds().length).toBe(docA.mirror.getIds().length);
  });
});

// ---------------------------------------------------------------------------
// T2 — intake suspension FIFO, one payload per batch (批界保持)
// ---------------------------------------------------------------------------

describe('T2 intake FIFO & batch preservation', () => {
  it('batches arriving mid-session queue whole and emit one payload each, in order', async () => {
    const { doc, mirror, slots } = setupDoc(3);
    const emitted: unknown[] = [];
    const manual = createManualYield();
    const buffer = createBuffer(
      doc,
      mirror,
      (p) => emitted.push(p),
      { enabled: true, budgetMs: 0 },
      manual.yieldFn,
    );

    const mk = (i: number, tag: string) => {
      const el = doc.createElement('div');
      el.setAttribute('data-tag', tag);
      slots[i].appendChild(el);
      return childListMutation(slots[i], [el]);
    };

    buffer.processMutations([mk(0, 't1')]); // session starts, parks mid-flight
    buffer.processMutations([mk(1, 't2')]); // queued
    buffer.processMutations([mk(2, 't3')]); // queued
    expect(manual.queued()).toBeGreaterThan(0);

    await manual.flushAll();

    expect(emitted).toHaveLength(3);
    const tags = emitted.map((p) =>
      (p as { adds: { node: { attributes?: Record<string, string> } }[] }).adds
        .map((a) => a.node.attributes?.['data-tag'])
        .join(','),
    );
    expect(tags).toEqual(['t1', 't2', 't3']); // FIFO, one payload per batch
  });
});

// ---------------------------------------------------------------------------
// T3 — freeze / lock suspend the chain, unfreeze / unlock resume it
// ---------------------------------------------------------------------------

describe('T3 freeze/lock interleave', () => {
  const setupParked = () => {
    const { doc, mirror, slots } = setupDoc(1);
    const emitted: unknown[] = [];
    const manual = createManualYield();
    const buffer = createBuffer(
      doc,
      mirror,
      (p) => emitted.push(p),
      { enabled: true, budgetMs: 0 },
      manual.yieldFn,
    );
    const el = doc.createElement('div');
    slots[0].appendChild(el);
    buffer.processMutations([childListMutation(slots[0], [el])]);
    expect(emitted).toHaveLength(0);
    return { buffer, manual, emitted };
  };

  it('freeze parks the session; unfreeze resumes and drains', async () => {
    const { buffer, manual, emitted } = setupParked();
    buffer.freeze();
    await manual.flushAll();
    expect(emitted).toHaveLength(0); // suspended

    buffer.unfreeze();
    await manual.flushAll();
    expect(emitted).toHaveLength(1);
    expect(manual.queued()).toBe(0);
  });

  it('lock parks the session; unlock resumes and drains', async () => {
    const { buffer, manual, emitted } = setupParked();
    buffer.lock();
    await manual.flushAll();
    expect(emitted).toHaveLength(0);

    buffer.unlock();
    await manual.flushAll();
    expect(emitted).toHaveLength(1);
  });

  it('T3b prepareForFullSnapshot completes an in-flight session synchronously', async () => {
    const { buffer, manual, emitted } = setupParked();
    buffer.prepareForFullSnapshot(); // checkout guard
    expect(emitted).toHaveLength(1); // flushed synchronously
    await manual.flushAll();
    expect(emitted).toHaveLength(1); // nothing double-emitted
  });
});

// ---------------------------------------------------------------------------
// T4 — drainSync (stop-time bounded flush, G1 semantics)
// ---------------------------------------------------------------------------

describe('T4 drainSync', () => {
  const setupParked = (slotCount: number) => {
    const { doc, mirror, slots } = setupDoc(slotCount);
    const emitted: unknown[] = [];
    const manual = createManualYield();
    const buffer = createBuffer(
      doc,
      mirror,
      (p) => emitted.push(p),
      { enabled: true, budgetMs: 0 },
      manual.yieldFn,
    );
    return { doc, mirror, emitted, manual, buffer, slots };
  };

  it('generous budget: session + pending batches all flush, nothing dropped', async () => {
    const ctx = setupParked(3);
    const batches = ctx.slots.map((slot, i) => {
      const el = ctx.doc.createElement('div');
      el.setAttribute('data-tag', `p${i}`);
      slot.appendChild(el);
      return [childListMutation(slot, [el])];
    });
    ctx.buffer.processMutations(batches[0]);
    ctx.buffer.processMutations(batches[1]);
    ctx.buffer.processMutations(batches[2]);
    const r = ctx.buffer.drainSync(10_000);
    expect(r.dropped).toBe(0);
    expect(r.droppedBatches).toBe(0);
    expect(ctx.emitted).toHaveLength(3);
    const tags = ctx.emitted.map(
      (p) =>
        (p as { adds: { node: { attributes?: Record<string, string> } }[] })
          .adds[0]?.node.attributes?.['data-tag'],
    );
    expect(tags).toEqual(['p0', 'p1', 'p2']);
  });

  it('zero budget: force-complete keeps every record (G1.1 no loss), counts overrun', async () => {
    const ctx = setupParked(3);
    // batch0 has TWO records → budget 0 parks mid-collect after record 1
    const batch0: MutationRecord[] = [];
    for (let i = 0; i < 2; i++) {
      const el = ctx.doc.createElement('div');
      el.setAttribute('data-tag', `q0-${i}`);
      ctx.slots[0].appendChild(el);
      batch0.push(childListMutation(ctx.slots[0], [el]));
    }
    ctx.buffer.processMutations(batch0);
    for (let i = 1; i < 3; i++) {
      const el = ctx.doc.createElement('div');
      el.setAttribute('data-tag', `q${i}`);
      ctx.slots[i].appendChild(el);
      ctx.buffer.processMutations([childListMutation(ctx.slots[i], [el])]);
    }
    const r = ctx.buffer.drainSync(0);
    // zero budget: the in-flight session's remaining records complete inline
    // (nothing collected is lost), pending batches miss the stale budget and
    // are counted then dropped
    expect(r.forcedComplete).toBe(true);
    expect(r.pendingSlices).toBeGreaterThan(0); // records completed past deadline
    expect(r.overrunMs).toBeGreaterThanOrEqual(0);
    expect(r.droppedBatches).toBe(2);
    expect(r.dropped).toBe(2);
    expect(ctx.emitted).toHaveLength(1);
    const totalAdds = ctx.emitted.reduce(
      (n, p) => n + (p as { adds: unknown[] }).adds.length,
      0,
    );
    expect(totalAdds).toBe(2); // batch0's records — collected state fully preserved
  });

  it('texts drain before attributes in the inline-completed payload (G1.1 order)', async () => {
    const ctx = setupParked(0);
    const target = ctx.doc.getElementById('anchor')!;
    const textNode = target.firstChild!;
    // apply DOM changes FIRST so the records register as real changes —
    // mutate the text node's data directly (element-level textContent would
    // replace the node and break its mirror linkage)
    (textNode as Text).textContent = 'anchor2';
    target.setAttribute('class', 'cx');
    // both records collected, pack parked mid-texts by budget 0
    ctx.buffer.processMutations([
      characterDataMutation(textNode, 'anchor'),
      attributesMutation(target, 'class', null),
    ]);
    const r = ctx.buffer.drainSync(0);
    expect(r.forcedComplete).toBe(true);
    expect(ctx.emitted).toHaveLength(1);
    const p = ctx.emitted[0] as {
      texts: unknown[];
      attributes: unknown[];
    };
    expect(p.texts).toHaveLength(1);
    expect(p.attributes).toHaveLength(1);
  });

  it('inline completion carries the TEXTAREA reverse-write (texts→attributes order is observable, G1.1)', async () => {
    // The only observable carrier of the texts→attributes segment order is
    // genTextAreaValueMutation: seg3 folding a TEXTAREA child text record
    // reverse-writes a value mutation onto this.attributes, which seg4 then
    // folds. If the segments were reordered/interleaved, the reverse-write
    // would land after seg4 finished, the non-empty finalize would clear
    // this.attributes, and the entry would vanish — silent replay-side
    // textarea value loss. This test turns that regression red.
    const ctx = setupParked(1);
    const ta = ctx.doc.createElement('textarea');
    const seed = ctx.doc.createTextNode('seed');
    ta.appendChild(seed);
    ctx.slots[0].appendChild(ta);
    // leg 1: add the textarea + flush → it lands in the mirror (its text
    // child is skipped by the TEXTAERA branch in seg2, so it is NOT mirrored)
    ctx.buffer.processMutations([childListMutation(ctx.slots[0], [ta])]);
    await ctx.manual.flushAll();
    expect(ctx.emitted).toHaveLength(1);
    const taId = ctx.mirror.getId(ta);
    expect(taId).toBeGreaterThan(0);

    // leg 2: mutate the text child (value ≠ oldValue → collected); budget 0
    // parks the session mid-collect, drainSync(0) inline-completes it
    ;(seed as Text).data = 'typed-more';
    ctx.buffer.processMutations([characterDataMutation(seed, 'seed')]);
    const r = ctx.buffer.drainSync(0);
    expect(r.forcedComplete).toBe(true);
    expect(ctx.emitted).toHaveLength(2);
    const p = ctx.emitted[1] as {
      texts: unknown[];
      attributes: { id: number; attributes: Record<string, unknown> }[];
    };
    // the text child itself stays unmirrored → texts folded empty…
    expect(p.texts).toHaveLength(0);
    // …but its TEXTAREA reverse-write MUST be in this same payload's
    // attributes (order guarantee); a lost entry here = order regression
    expect(p.attributes).toHaveLength(1);
    expect(p.attributes[0].id).toBe(taId);
    expect(p.attributes[0].attributes.value).toBe('typed-more');
  });

  it('idle buffer: drainSync is an instant no-op (no spin)', async () => {
    const ctx = setupParked(0);
    const t0 = Date.now();
    const r = ctx.buffer.drainSync(50);
    expect(Date.now() - t0).toBeLessThan(50);
    expect(r.dropped).toBe(0);
    expect(ctx.emitted).toHaveLength(0);
  });

  it('pending batches that miss the budget are counted then dropped', async () => {
    const ctx = setupParked(4);
    const batches = ctx.slots.map((slot, i) => {
      const el = ctx.doc.createElement('div');
      el.setAttribute('data-tag', `d${i}`);
      slot.appendChild(el);
      return [childListMutation(slot, [el])];
    });
    // session parked on batch 0; batches 1..3 queue up
    ctx.buffer.processMutations(batches[0]);
    for (let i = 1; i < 4; i++) {
      ctx.buffer.processMutations(batches[i]);
    }
    // zero budget: pending flush loop never runs → batches 1..3 dropped
    const r = ctx.buffer.drainSync(0);
    expect(r.droppedBatches).toBe(3);
    expect(r.dropped).toBe(3);
    expect(ctx.emitted).toHaveLength(1); // only the force-completed session
  });
});

// ---------------------------------------------------------------------------
// T5 — G6 blocker: empty payload × empty queue must not recurse
// ---------------------------------------------------------------------------

describe('T5 G6 empty-payload / empty-queue', () => {
  it('leftover collected state with an empty queue opens NO empty session (no infinite recursion)', async () => {
    const { doc, mirror } = setupDoc();
    const emitted: unknown[] = [];
    const manual = createManualYield();
    const buffer = createBuffer(
      doc,
      mirror,
      (p) => emitted.push(p),
      { enabled: true, budgetMs: 0 },
      manual.yieldFn,
    );
    // characterData on a node that is NOT in the mirror: collected into
    // this.texts, filtered in seg 3 → empty payload → early return without
    // clearing collected state → queue empty + collected non-empty.
    const orphan = doc.createTextNode('orphan');
    buffer.processMutations([characterDataMutation(orphan, 'x')]);
    const steps = await manual.flushAll();
    expect(emitted).toHaveLength(0);
    // if resumePipeline had the hasCollected branch this would recurse forever
    // (flushAll has its own runaway guard); steps stay bounded
    expect(steps).toBeLessThan(100000);
    expect((buffer as unknown as { session: unknown }).session).toBeNull();

    // a real batch carries the leftover out; no phantom payload afterwards
    const el = doc.createElement('div');
    const t = doc.createTextNode('real');
    el.appendChild(t);
    doc.body.appendChild(el);
    buffer.processMutations([childListMutation(doc.body, [el])]);
    await manual.flushAll();
    expect(emitted).toHaveLength(1);
    const p = emitted[0] as { adds: unknown[]; texts: { id: number }[] };
    // genAdds walks children into addedSet: el + its text child both serialize
    expect(p.adds).toHaveLength(2);
    // the orphan text stays filtered (not in mirror), the real text node was
    // serialized as an add — filtered from texts by addedIds
    expect(p.texts).toHaveLength(0);
    // and nothing else arrives without new batches
    const count = await manual.flushAll();
    expect(count).toBe(0);
    expect(emitted).toHaveLength(1);
  });
});

// ---------------------------------------------------------------------------
// T6 — escalation ladder (G8 definition exercised end to end)
// ---------------------------------------------------------------------------

describe('T6 escalation ladder', () => {
  it('queue depth drives levels up; drain falls back to L0; histogram records enqueues', async () => {
    const { doc, mirror, slots } = setupDoc(12);
    const emitted: unknown[] = [];
    const manual = createManualYield();
    const buffer = createBuffer(
      doc,
      mirror,
      (p) => emitted.push(p),
      // maxPendingRecords 8 → depth 3 ⇒ L1, 5 ⇒ L2, 9 ⇒ L3
      { enabled: true, budgetMs: 0, maxPendingRecords: 8 },
      manual.yieldFn,
    );
    const mkBatch = (i: number, tag: string) => {
      const el = doc.createElement('div');
      el.setAttribute('data-tag', tag);
      slots[i].appendChild(el);
      return [childListMutation(slots[i], [el])];
    };

    buffer.processMutations(mkBatch(0, 'e0')); // session in flight
    for (let i = 1; i <= 10; i++) {
      buffer.processMutations(mkBatch(i, `e${i}`)); // enqueued → escalateCheck
    }
    const diag = buffer.getSliceDiagnostics();
    const escalateTotal = diag.escalateHistogram.reduce((a, b) => a + b, 0);
    expect(escalateTotal).toBe(10); // one record per enqueue
    // exact ladder: enqueue depths are 1..10 against maxPendingRecords 8
    // (depth 1,2 → L0; 3,4 → L1; 5-8 → L2; 9,10 → L3) — per-level thresholds
    // are pinned, a dead L1/L2/L3 arm cannot pass silently
    expect(Array.from(diag.escalateHistogram)).toEqual([2, 2, 4, 2]);
    expect(diag.levelHistogram.some((v) => v > 0)).toBe(true);

    await manual.flushAll();
    expect(emitted).toHaveLength(11); // FIFO intact under escalation

    // queue drained → a fresh enqueue escalates at L0 again (new session
    // starts synchronously, so no enqueue-time histogram bump)
    const before = Array.from(
      buffer.getSliceDiagnostics().escalateHistogram,
    );
    buffer.processMutations(mkBatch(11, 'tail'));
    const after = buffer.getSliceDiagnostics().escalateHistogram;
    expect(Array.from(after)).toEqual(before);
    await manual.flushAll();
    expect(emitted).toHaveLength(12);
  });
});

// ---------------------------------------------------------------------------
// T6b — delay gate (maxQueueDelayMs, the primary ladder arm) + budget ladder
// ---------------------------------------------------------------------------

describe('T6b delay gate & budget ladder', () => {
  it('aged queue head drives escalation levels via maxQueueDelayMs', async () => {
    const { doc, mirror, slots } = setupDoc(4);
    const emitted: unknown[] = [];
    const manual = createManualYield();
    const buffer = createBuffer(
      doc,
      mirror,
      (p) => emitted.push(p),
      // delay thresholds: L1 > 20ms, L2 > 40ms, L3 > 60ms (maxQueueDelayMs 60)
      { enabled: true, budgetMs: 0, maxQueueDelayMs: 60 },
      manual.yieldFn,
    );
    const mkBatch = (i: number, tag: string) => {
      const el = doc.createElement('div');
      el.setAttribute('data-tag', tag);
      slots[i].appendChild(el);
      return [childListMutation(slots[i], [el])];
    };

    buffer.processMutations(mkBatch(0, 'g0')); // session in flight
    buffer.processMutations(mkBatch(1, 'g1')); // fresh queue → L0
    expect(Array.from(buffer.getSliceDiagnostics().escalateHistogram)).toEqual([
      1, 0, 0, 0,
    ]);

    // age the queue head past maxQueueDelayMs/3 → L1+. The depth arm is
    // structurally silent here (3 records ≪ maxPendingRecords/4 of the
    // 50000 default), so ANY L1+ hit proves the delay arm computes.
    await new Promise((r) => setTimeout(r, 30));
    buffer.processMutations(mkBatch(2, 'g2'));
    const h1 = buffer.getSliceDiagnostics().escalateHistogram;
    expect(h1[0]).toBe(1);
    expect(h1[1] + h1[2] + h1[3]).toBeGreaterThanOrEqual(1); // delay arm fired

    // age it past maxQueueDelayMs → L3
    await new Promise((r) => setTimeout(r, 70));
    buffer.processMutations(mkBatch(3, 'g3'));
    expect(buffer.getSliceDiagnostics().escalateHistogram[3]).toBe(1); // delay > max

    await manual.flushAll();
    expect(emitted).toHaveLength(4); // FIFO intact under escalation
  });

  it('tickBudgetForLevel pins the 8/16/32/48 ladder and the maxTickMs clamp', async () => {
    expect(tickBudgetForLevel(0, 8, 48)).toBe(8);
    expect(tickBudgetForLevel(1, 8, 48)).toBe(16);
    expect(tickBudgetForLevel(2, 8, 48)).toBe(32);
    expect(tickBudgetForLevel(3, 8, 48)).toBe(48);
    // hard top clamps intermediate rungs and out-of-range levels
    expect(tickBudgetForLevel(2, 8, 20)).toBe(20);
    expect(tickBudgetForLevel(9, 8, 48)).toBe(48);
    expect(tickBudgetForLevel(-1, 8, 48)).toBe(8);
    // budget 0 stays 0 at L0 (deterministic test stepping)
    expect(tickBudgetForLevel(0, 0, 48)).toBe(0);
  });
});

// ---------------------------------------------------------------------------
// T7 — off switch: enabled:false is the original path verbatim
// ---------------------------------------------------------------------------

describe('T7 off switch', () => {
  it('disabled: payload arrives synchronously, identical to pre-fork behavior', async () => {
    const { doc, mirror } = setupDoc();
    const emitted: unknown[] = [];
    const buffer = createBuffer(doc, mirror, (p) => emitted.push(p), false);
    const el = doc.createElement('div');
    doc.body.appendChild(el);
    buffer.processMutations([childListMutation(doc.body, [el])]);
    expect(emitted).toHaveLength(1); // synchronous — no tick chain involved
    expect(
      (buffer as unknown as { isSliceEnabled(): boolean }).isSliceEnabled(),
    ).toBe(false);
  });
});

// ---------------------------------------------------------------------------
// T8 — errorHandler abort semantics
// ---------------------------------------------------------------------------

describe('T8 slice error policy', () => {
  it('throwing tick aborts the session, preserves collected state, notifies the handler, and recovers', async () => {
    const { doc, mirror, slots } = setupDoc(2);
    const emitted: unknown[] = [];
    const errors: unknown[] = [];
    registerErrorHandler((e) => {
      errors.push(e);
      return true; // claim
    });
    const manual = createManualYield();
    const buffer = createBuffer(
      doc,
      mirror,
      (p) => emitted.push(p),
      { enabled: true, budgetMs: 0 },
      manual.yieldFn,
    );
    const anyBuf = buffer as unknown as {
      processMutation: (m: MutationRecord) => void;
    };
    const original = anyBuf.processMutation;
    anyBuf.processMutation = () => {
      throw new Error('boom');
    };

    const el = doc.createElement('div');
    slots[0].appendChild(el);
    buffer.processMutations([childListMutation(slots[0], [el])]);
    await manual.flushAll();
    expect(emitted).toHaveLength(0); // aborted, nothing emitted
    expect(errors).toHaveLength(1);
    expect(buffer.getSliceDiagnostics().errors).toBe(1);
    expect((buffer as unknown as { session: unknown }).session).toBeNull();

    // recover: restore behavior, feed a real batch
    anyBuf.processMutation = original;
    const el2 = doc.createElement('div');
    slots[1].appendChild(el2);
    buffer.processMutations([childListMutation(slots[1], [el2])]);
    await manual.flushAll();
    expect(emitted).toHaveLength(1);
  });
});

// ---------------------------------------------------------------------------
// T9 — emission order FIFO (timestamp monotonicity precondition)
// ---------------------------------------------------------------------------

describe('T9 emission order', () => {
  it('payloads are emitted strictly in batch order across queued sessions', async () => {
    const { doc, mirror, slots } = setupDoc(8);
    const emitted: unknown[] = [];
    const manual = createManualYield();
    const buffer = createBuffer(
      doc,
      mirror,
      (p) => emitted.push(p),
      { enabled: true, budgetMs: 0 },
      manual.yieldFn,
    );
    const mk = (i: number) => {
      const el = doc.createElement('div');
      el.setAttribute('data-tag', `o${i}`);
      slots[i].appendChild(el);
      return [childListMutation(slots[i], [el])];
    };
    for (let i = 0; i < 8; i++) buffer.processMutations(mk(i));
    await manual.flushAll();
    const tags = emitted.map(
      (p) =>
        (p as { adds: { node: { attributes?: Record<string, string> } }[] })
          .adds[0]?.node.attributes?.['data-tag'],
    );
    expect(tags).toEqual(Array.from({ length: 8 }, (_, i) => `o${i}`));
  });
});

// ---------------------------------------------------------------------------
// T10 — jsdom MO + full record() wiring + stop.__prismScheduling
// ---------------------------------------------------------------------------

describe('T10 record() jsdom smoke with slicing enabled', () => {
  it('end-to-end: MO → sliced pipeline → payloads; stop() drains and exposes stats', async () => {
    const manual = createManualYield();
    const events: eventWithTime[] = [];
    const stop = record({
      emit: (e) => events.push(e),
      asyncMutationProcessing: {
        enabled: true,
        budgetMs: 0,
        maxTickMs: 48,
        yieldFn: manual.yieldFn,
      },
    }) as listenerHandler | undefined;
    expect(stop).toBeDefined();

    const el = document.createElement('div');
    el.setAttribute('data-tag', 'smoke');
    document.body.appendChild(el);
    // jsdom delivers MO records asynchronously
    await new Promise((r) => setTimeout(r, 20));
    await manual.flushAll();

    const mutationEvents = events.filter(
      (e) =>
        e.type === EventType.IncrementalSnapshot &&
        (e as { data: { source?: IncrementalSource } }).data.source ===
          IncrementalSource.Mutation,
    );
    expect(mutationEvents.length).toBeGreaterThan(0);
    // T9 at record level: wrappedEmit stamps finalize-order timestamps —
    // sliced emission must keep them non-decreasing
    for (let i = 1; i < mutationEvents.length; i++) {
      expect(mutationEvents[i].timestamp).toBeGreaterThanOrEqual(
        mutationEvents[i - 1].timestamp,
      );
    }

    // stats attach when stop() runs (F6)
    stop!();
    const stats = (
      stop as { __prismScheduling?: { dropped: number; buffers: number } }
    ).__prismScheduling;
    expect(stats).toBeDefined();
    expect(stats!.dropped).toBe(0);
    expect(stats!.buffers).toBeGreaterThan(0);
  });
});

// ---------------------------------------------------------------------------
// T11 — pack-segment slicing equivalence at scale (style attributes)
// ---------------------------------------------------------------------------

describe('T11 pack segment equivalence at scale', () => {
  it('hundreds of style attribute mutations: sliced payload deep-equals sync', async () => {
    const build = (doc: Document, n: number) => {
      const targets: HTMLElement[] = [];
      const slot = doc.createElement('div');
      doc.body.appendChild(slot);
      for (let i = 0; i < n; i++) {
        const el = doc.createElement('div');
        el.style.cssText = 'color: red; background-color: blue;';
        slot.appendChild(el);
        targets.push(el);
      }
      return targets;
    };
    const script = (targets: HTMLElement[]) =>
      targets.map((t) =>
        attributesMutation(
          t,
          'style',
          'color: red; background-color: blue;',
        ),
      );
    const applyStyles = (targets: HTMLElement[]) =>
      targets.forEach((t) => t.style.setProperty('color', 'green'));

    const N = 120;
    // seed run puts the styled targets into the mirror first (a seed batch
    // flushes synchronously when disabled; via flushAll when sliced), so the
    // style attributes fold against real mirror ids in both runs
    const buildAll = (doc: Document) => {
      const slot = doc.createElement('div');
      doc.body.appendChild(slot);
      const targets: HTMLElement[] = [];
      for (let i = 0; i < N; i++) {
        const el = doc.createElement('div');
        el.style.cssText = 'color: red; background-color: blue;';
        slot.appendChild(el);
        targets.push(el);
      }
      return { seed: [childListMutation(doc.body, [slot])], targets };
    };

    const docA = setupDoc();
    const a = buildAll(docA.doc);
    applyStyles(a.targets);
    const sync = await runScript(docA, [a.seed, script(a.targets)], {
      asyncMutationProcessing: false,
    });
    // non-empty guard: the seg4 fold must actually produce entries
    const syncAttrs = sync.reduce(
      (n, p) => n + (p as { attributes: unknown[] }).attributes.length,
      0,
    );
    expect(syncAttrs).toBeGreaterThan(0);

    const docB = setupDoc();
    const b = buildAll(docB.doc);
    applyStyles(b.targets);
    const manual = createManualYield();
    const sliced = await runScript(docB, [b.seed, script(b.targets)], {
      asyncMutationProcessing: { enabled: true, budgetMs: 0 },
      manual,
    });

    expect(sliced).toHaveLength(sync.length);
    expect(canonicalize(sliced)).toEqual(canonicalize(sync));
  });
});

// ---------------------------------------------------------------------------
// T12 — page-switch bursts + per-phase histograms (H6)
// ---------------------------------------------------------------------------

describe('T12 burst load & per-phase diagnostics', () => {
  it('five rapid bursts: FIFO intact, escalate/level histograms and phase stats populated', async () => {
    const { doc, mirror, slots } = setupDoc(5);
    const emitted: unknown[] = [];
    const manual = createManualYield();
    const buffer = createBuffer(
      doc,
      mirror,
      (p) => emitted.push(p),
      { enabled: true, budgetMs: 0 },
      manual.yieldFn,
    );

    const mkBatch = (r: number, n: number) => {
      const recs: MutationRecord[] = [];
      for (let i = 0; i < n; i++) {
        const el = doc.createElement('div');
        el.setAttribute('data-tag', `b${r}-${i}`);
        slots[r].appendChild(el);
        recs.push(childListMutation(slots[r], [el]));
      }
      return recs;
    };

    for (let r = 0; r < 5; r++) {
      buffer.processMutations(mkBatch(r, 20));
    }
    await manual.flushAll();

    const diag = buffer.getSliceDiagnostics();
    expect(emitted).toHaveLength(5);
    const totalAdds = emitted.reduce(
      (n, p) => n + (p as { adds: unknown[] }).adds.length,
      0,
    );
    expect(totalAdds).toBe(100); // nothing lost
    // bursts enqueue at depths 20..80 — far below the default
    // maxPendingRecords/4 → every enqueue escalates at L0 (exact array pins
    // the shallow-queue path; deep-queue levels are T6/T6b's job)
    expect(Array.from(diag.escalateHistogram)).toEqual([4, 0, 0, 0]);
    expect(diag.levelHistogram[0]).toBeGreaterThan(0); // ticks ran at L0 too
    const phases = diag.phaseHistogram.map((p) => p.phase);
    expect(phases).toContain('collect');
    expect(phases).toContain('addedSet');
    expect(diag.tickCount).toBeGreaterThan(5);
    expect(diag.maxTickMs).toBeGreaterThanOrEqual(0);
    expect(diag.yieldPrimitive).toBe('override');
  });
});

// ---------------------------------------------------------------------------
// T13 — detached DOM pinned by a parked session; stop-time drain cleans it
// ---------------------------------------------------------------------------

describe('T13 detached DOM pinning', () => {
  it('removal parked mid-collect pins the detached subtree; drainSync flushes and cleans the mirror', async () => {
    const { doc, mirror } = setupDoc();
    const emitted: unknown[] = [];
    const manual = createManualYield();
    const buffer = createBuffer(
      doc,
      mirror,
      (p) => emitted.push(p),
      { enabled: true, budgetMs: 0 },
      manual.yieldFn,
    );
    // subtree added AND fully emitted first, so it lives in the mirror
    const host = doc.createElement('div');
    const child = doc.createElement('span');
    child.textContent = 'pin';
    host.appendChild(child);
    doc.body.appendChild(host);
    buffer.processMutations([childListMutation(doc.body, [host])]);
    await manual.flushAll();
    expect(emitted).toHaveLength(1);
    const hostId = mirror.getId(host);
    expect(hostId).toBeGreaterThan(0);

    // detach from the live DOM (JS refs below keep it alive on purpose) and
    // park the removal mid-collect
    host.remove();
    buffer.processMutations([childListMutation(doc.body, [], [host])]);
    expect((buffer as unknown as { session: unknown }).session).not.toBeNull();

    const r = buffer.drainSync(10_000);
    expect(r.dropped).toBe(0);
    await manual.flushAll();
    // cleaned via mapRemoves live-walk; probes are idNodeMap (has/getNode) —
    // nodeMetaMap survives removals by upstream design
    expect(mirror.has(hostId)).toBe(false);
    expect(mirror.getNode(hostId)).toBeNull();
    expect(emitted).toHaveLength(2);
    const p = emitted[1] as { removes: { id: number }[] };
    expect(p.removes).toHaveLength(1);
    expect(p.removes[0].id).toBe(hostId);
    void child;
  });
});

// ---------------------------------------------------------------------------
// T14 — move + removal live-walk under max slicing
// ---------------------------------------------------------------------------

describe('T14 move & live-walk removal', () => {
  it('node move across parents: sliced payload equals sync payload', async () => {
    // seed batch puts a/b (and c, as b's child) into the mirror so the move
    // leg exercises the live movedSet/movedMap path in both runs
    const buildSeed = (doc: Document) => {
      const a = doc.createElement('div');
      const b = doc.createElement('div');
      const c = doc.createElement('div');
      b.appendChild(c);
      doc.body.append(a, b);
      return [childListMutation(doc.body, [a, b])];
    };
    const buildMove = (doc: Document) => {
      const a = doc.body.lastElementChild!.previousElementSibling!;
      const b = doc.body.lastElementChild!;
      const c = b.firstElementChild!;
      // move c under a
      a.appendChild(c);
      // batch = flat record array (an extra nesting level would feed an
      // array into processMutation as a "record")
      return [childListMutation(b, [], [c]), childListMutation(a, [c])];
    };

    const docA = setupDoc();
    const sync = await runScript(
      docA,
      [buildSeed(docA.doc), buildMove(docA.doc)],
      { asyncMutationProcessing: false },
    );
    // non-empty guard: the move must actually emit an add
    expect(sync.length).toBeGreaterThan(0);
    const docB = setupDoc();
    const manual = createManualYield();
    const sliced = await runScript(
      docB,
      [buildSeed(docB.doc), buildMove(docB.doc)],
      {
        asyncMutationProcessing: { enabled: true, budgetMs: 0 },
        manual,
      },
    );
    expect(canonicalize(sliced)).toEqual(canonicalize(sync));
  });

  it('deep subtree removal: live-walk runs inside seg 0 budget; mirror cleaned, single remove entry', async () => {
    const { doc, mirror } = setupDoc();
    const emitted: unknown[] = [];
    const manual = createManualYield();
    const buffer = createBuffer(
      doc,
      mirror,
      (p) => emitted.push(p),
      { enabled: true, budgetMs: 0 },
      manual.yieldFn,
    );
    // first, add + flush a deep subtree so it lands in the mirror
    const root = doc.createElement('div');
    let cur = root;
    for (let i = 0; i < 40; i++) {
      const next = doc.createElement('div');
      cur.appendChild(next);
      cur = next;
    }
    doc.body.appendChild(root);
    buffer.processMutations([childListMutation(doc.body, [root])]);
    await manual.flushAll();
    expect(emitted).toHaveLength(1);
    const rootId = mirror.getId(root);
    expect(rootId).toBeGreaterThan(0);

    // now remove it while parked mid-flight
    root.remove();
    buffer.processMutations([childListMutation(doc.body, [], [root])]);
    await manual.flushAll();
    expect(emitted).toHaveLength(2);
    const p = emitted[1] as { removes: { id: number }[] };
    expect(p.removes).toHaveLength(1); // subtree elided via removesSubTreeCache
    expect(p.removes[0].id).toBe(rootId);
    // idNodeMap probes (nodeMetaMap survives removals by upstream design)
    expect(mirror.has(rootId)).toBe(false);
    expect(mirror.getNode(rootId)).toBeNull();
  });
});

// ---------------------------------------------------------------------------
// P27-fix — cross-batch pending nextSibling (-1)  (bond-sat bug, 2026-12-10)
//
// Repro of the virtual-scroll bug: while a sliced session is in flight, the
// host inserts new DOM siblings inside a yield window (Vue flushJobs); their
// records queue whole into pendingBatches, so when the in-flight session
// packs, a just-added node's live nextSibling is connected but has no mirror
// id (-1). Upstream 2.4.0 semantics: console.warn with the raw DOM node +
// drop the node (`s.n = null`) — and because the dropped node never enters
// the mirror, every earlier sibling of the same inserted run cascades into
// -1 and drops too (each emitting another warn).
//
// Pre-fix, the sliced leg of the golden test below failed with exactly:
//   warn×2 "Couldn't record new node. Couldn't find mirror id for
//   nextSibling: <div data-run="x">…" — adds=['x'] (n1/n2 dropped)
// The fix walks past unrecorded siblings like IGNORED_NODE ones; walking off
// the chain end yields nextId=null → append-at-end, and the node enters the
// mirror so the cascade self-heals (n2 registers, n1 anchors to n2, X
// appends → replay order converges with the sync path).
// ---------------------------------------------------------------------------

describe('P27-fix cross-batch pending nextSibling (-1)', () => {
  function buildRun(ctx: RunContext) {
    const { doc, slots } = ctx;
    const slot = slots[0];
    const n1 = doc.createElement('div');
    const n2 = doc.createElement('div');
    n1.setAttribute('data-run', 'n1');
    n2.setAttribute('data-run', 'n2');
    slot.appendChild(n1);
    slot.appendChild(n2);
    const x = doc.createElement('div');
    x.setAttribute('data-run', 'x');
    return { n1, n2, x, slot };
  }

  function addTags(payloads: unknown[]): string[] {
    return payloads.flatMap((p) =>
      (p as { adds: { node: { attributes?: Record<string, string> } }[] })
        .adds.map((a) => a.node.attributes?.['data-run'] ?? '?'),
    );
  }

  it('sync control leg: X arriving after batch A packed never hits -1', async () => {
    const ctx = setupDoc(1);
    const emitted: unknown[] = [];
    const warnSpy = vi.spyOn(console, 'warn');
    const buffer = createBuffer(ctx.doc, ctx.mirror, (p) => emitted.push(p));
    const { n1, n2, x, slot } = buildRun(ctx);

    buffer.processMutations([childListMutation(slot, [n1, n2])]);
    slot.appendChild(x); // host inserts after batch A fully packed
    buffer.processMutations([childListMutation(slot, [x])]);

    expect(warnSpy).not.toHaveBeenCalled();
    expect(addTags(emitted)).toEqual(['n2', 'n1', 'x']); // jump+left-walk order
    expect(ctx.mirror.getId(n1)).toBeGreaterThan(0);
    expect(ctx.mirror.getId(n2)).toBeGreaterThan(0);
  });

  it('sliced leg: pending X is absorbed — nodes kept, no warn, golden-equals sync', async () => {
    // sync baseline: identical DOM script, no slicing
    const ctxS = setupDoc(1);
    const syncEmitted: unknown[] = [];
    const syncBuffer = createBuffer(ctxS.doc, ctxS.mirror, (p) =>
      syncEmitted.push(p),
    );
    const s = buildRun(ctxS);
    syncBuffer.processMutations([childListMutation(s.slot, [s.n1, s.n2])]);
    s.slot.appendChild(s.x);
    syncBuffer.processMutations([childListMutation(s.slot, [s.x])]);

    // sliced leg: X lands in the DOM + pendingBatches while session A flies
    const ctx = setupDoc(1);
    const emitted: unknown[] = [];
    const warnSpy = vi.spyOn(console, 'warn');
    const manual = createManualYield();
    const buffer = createBuffer(
      ctx.doc,
      ctx.mirror,
      (p) => emitted.push(p),
      { enabled: true, budgetMs: 0 },
      manual.yieldFn,
    );
    const { n1, n2, x, slot } = buildRun(ctx);

    buffer.processMutations([childListMutation(slot, [n1, n2])]); // parked
    slot.appendChild(x); // host-side insert inside the yield window
    buffer.processMutations([childListMutation(slot, [x])]); // → pendingBatches
    await manual.flushAll();

    // THE FIX: no warn, nothing dropped, mirror intact, order converges.
    // (Pre-fix this leg warned twice and dropped n1/n2 entirely.)
    expect(warnSpy).not.toHaveBeenCalled();
    expect(ctx.mirror.getId(n1)).toBeGreaterThan(0);
    expect(ctx.mirror.getId(n2)).toBeGreaterThan(0);
    expect(ctx.mirror.getId(x)).toBeGreaterThan(0);
    expect(addTags(emitted)).toEqual(['n2', 'n1', 'x']);
    expect(canonicalize(emitted)).toEqual(canonicalize(syncEmitted));
  });
});
