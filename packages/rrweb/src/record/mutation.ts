import {
  serializeNodeWithId,
  transformAttribute,
  IGNORED_NODE,
  ignoreAttribute,
  isShadowRoot,
  needMaskingText,
  maskInputValue,
  isNativeShadowDom,
  getInputType,
  toLowerCase,
} from 'rrweb-snapshot';
import type { observerParam, MutationBufferParam } from '../types';
import type {
  mutationRecord,
  textCursor,
  attributeCursor,
  removedNodeMutation,
  addedNodeMutation,
} from '@rrweb/types';
import {
  isBlocked,
  isAncestorRemoved,
  isIgnored,
  isSerialized,
  hasShadowRoot,
  isSerializedIframe,
  isSerializedStylesheet,
  inDom,
  getShadowHost,
  closestElementOfNode,
} from '../utils';
import dom from '@rrweb/utils';
import {
  monotonicNow,
  tickBudgetForLevel,
  createYieldToMain,
  type SliceDiagnostics,
  type SlicePhaseStat,
  type SliceDrainResult,
  resolveAsyncMutationOptions,
  type ResolvedSliceOptions,
} from './mutation-scheduler';
import { dispatchErrorToHandler } from './error-handler';

const moveKey = (id: number, parentId: number) => `${id}@${parentId}`;

/**
 * [p27-fix] nextSibling -1 walk absorption (bond-sat virtual-scroll bug,
 * 2026-12-10). Under async slicing a sibling can be live in the DOM but not
 * yet recorded: its batch is queued whole into pendingBatches (intake
 * suspension), so when the in-flight session packs, a just-added node's
 * `nextSibling` resolves to mirror.getId(...) === -1. Upstream 2.4.0 handled
 * that with console.warn + `n = null` (drop) — but the dropped node never
 * enters the mirror, so every earlier sibling of the same inserted run
 * cascades into -1 and drops too (one yield-window hit wipes a whole run).
 * We instead walk past unrecorded siblings exactly like IGNORED_NODE ones:
 * anchor to the next recorded sibling, or append at chain end
 * (nextId=null → replay appendChild; later add events re-anchor transient
 * order). The node itself is serialized and enters the mirror, healing the
 * cascade.
 */
const NEXT_SIBLING_WALK_LIMIT = 256;
const NEXT_SIBLING_FALLBACK_PREFIX =
  "[p27] couldn't anchor new node to a recorded nextSibling (walk guard tripped), using append-at-end fallback;";
let nextSiblingFallbackCount = 0;
let nextSiblingFallbackLastLogAt = 0;
function nextSiblingFallbackDebug(n: Node | null): void {
  nextSiblingFallbackCount++;
  const now = monotonicNow();
  if (now - nextSiblingFallbackLastLogAt < 5000) return;
  nextSiblingFallbackLastLogAt = now;
  const summary = n
    ? `${n.nodeName}(nodeType=${n.nodeType},isConnected=${n.isConnected})`
    : 'null';
  // Compact string summary only — never the raw DOM node: host log pipes
  // serialize console args to disk (IPC cost + accidental node retention).
  console.debug(
    NEXT_SIBLING_FALLBACK_PREFIX,
    `#${nextSiblingFallbackCount}`,
    summary,
  );
}

/**
 * [p27-c1] Per-emit payload, aligned with the shape consumed by
 * `observerParam['mutationCb']`.
 */
type EmitPayload = Parameters<observerParam['mutationCb']>[0];

type TextOut = EmitPayload['texts'][number];
type AttributeOut = EmitPayload['attributes'][number];

/**
 * [p27-c2] Result of one `advance()` call.
 * `done=true` → `payload` is ready for the atomic finalize segment.
 */
interface AdvanceResult {
  done: boolean;
  payload: EmitPayload | null;
}

const NOT_DONE: AdvanceResult = { done: false, payload: null };

/**
 * [p27-c2] Slice-session state — the unit of work a tick chain consumes.
 *
 * Phase "collect": drain `batches` through `processMutation` record by
 * record (budget-checked). Phase "pack": five resumable segments
 * (mapRemoves → movedSet → addedSet → texts → attributes). Only the
 * terminal segment (payload assembly + nine-field reset + mutationCb) is
 * atomic, executed by `finalizeSession`.
 *
 * Invariants (v3 §4):
 *  ① while a session is in flight, incoming MO batches are queued whole
 *    (intake suspension) — collected state is stable between ticks;
 *  ② every tick re-checks frozen/locked/stopped/finalizing/draining, and
 *    finalize's tail (`resumePipeline`) is the only place a new session
 *    may start from the queue;
 *  ③ texts must drain fully before attributes (genTextAreaValueMutation
 *    reverse-writes `this.attributes`);
 *  ④ collected state is cleared only in the atomic finalize, and only when
 *    the payload is non-empty (empty-payload early-return keeps collected
 *    state — G6's premise);
 *  ⑤ `resumePipeline` has NO hasCollected branch (G6/D18 — an empty
 *    session would loop synchronously forever).
 */
interface SliceSession {
  startedAt: number;
  phase: 'collect' | 'pack';
  batches: mutationRecord[][];
  batchIdx: number;
  recordIdx: number;
  /** pack segment cursor: 0=mapRemoves 1=movedSet 2=addedSet 3=texts 4=attributes 5=ready */
  step: 0 | 1 | 2 | 3 | 4 | 5;
  /** cursor for movedSet snapshot / texts / attributes segments */
  packIdx: number;
  /** stable snapshot of movedSet for resumable merging (movedSet is frozen during pack) */
  movedQueue: Node[] | null;
  /** addedSet main-loop cursor & reused computations (former emit locals, C1) */
  adds: addedNodeMutation[];
  addedIds: Set<number>;
  n: Node | null;
  parentNode: Node | null;
  parentId: number;
  nextSibling: Node | null;
  ancestorBad: boolean;
  missingParents: Set<Node>;
  iter: Iterator<Node> | null;
  curr: IteratorResult<Node> | null;
  /** folded per-item outputs of the texts/attributes segments */
  textsOut: TextOut[];
  attrsOut: AttributeOut[];
}

/**
 * controls behaviour of a MutationObserver
 */
export default class MutationBuffer {
  private frozen = false;
  private locked = false;

  private texts: textCursor[] = [];
  private attributes: attributeCursor[] = [];
  private attributeMap = new WeakMap<Node, attributeCursor>();
  private removes: removedNodeMutation[] = [];
  private mapRemoves: Node[] = [];

  private movedMap: Record<string, true> = {};

  /**
   * the browser MutationObserver emits multiple mutations after
   * a delay for performance reasons, making tracing added nodes hard
   * in our `processMutations` callback function.
   * For example, if we append an element el_1 into body, and then append
   * another element el_2 into el_1, these two mutations may be passed to the
   * callback function together when the two operations were done.
   * Generally we need to trace child nodes of newly added nodes, but in this
   * case if we count el_2 as el_1's child node in the first mutation record,
   * then we will count el_2 again in the second mutation record which was
   * duplicated.
   * To avoid of duplicate counting added nodes, we use a Set to store
   * added nodes and its child nodes during iterate mutation records. Then
   * collect added nodes from the Set which have no duplicate copy. But
   * this also causes newly added nodes will not be serialized with id ASAP,
   * which means all the id related calculation should be lazy too.
   */
  private addedSet = new Set<Node>();
  private movedSet = new Set<Node>();
  private droppedSet = new Set<Node>();
  private removesSubTreeCache = new Set<Node>();

  private mutationCb: observerParam['mutationCb'];
  private blockClass: observerParam['blockClass'];
  private blockSelector: observerParam['blockSelector'];
  private maskTextClass: observerParam['maskTextClass'];
  private maskTextSelector: observerParam['maskTextSelector'];
  private inlineStylesheet: observerParam['inlineStylesheet'];
  private maskInputOptions: observerParam['maskInputOptions'];
  private maskTextFn: observerParam['maskTextFn'];
  private maskInputFn: observerParam['maskInputFn'];
  private keepIframeSrcFn: observerParam['keepIframeSrcFn'];
  private recordCanvas: observerParam['recordCanvas'];
  private inlineImages: observerParam['inlineImages'];
  private slimDOMOptions: observerParam['slimDOMOptions'];
  private dataURLOptions: observerParam['dataURLOptions'];
  private doc: observerParam['doc'];
  private mirror: observerParam['mirror'];

  // managers: convenience references to per-recording singletons
  private iframeManager: observerParam['iframeManager'];
  private stylesheetManager: observerParam['stylesheetManager'];
  private shadowDomManager: observerParam['shadowDomManager'];
  private processedNodeManager: observerParam['processedNodeManager'];

  // ------------------------------------------------------------------
  // [p27-c2] slicing pipeline state (opt-in via `asyncMutationProcessing`)
  // ------------------------------------------------------------------
  private sliceOpts: ResolvedSliceOptions;
  private pendingBatches: { mutations: mutationRecord[]; enqueuedAt: number }[] =
    [];
  /** slice session in flight (also set briefly by the synchronous path) */
  private session: SliceSession | null = null;
  private finalizing = false;
  private draining = false;
  private stopped = false;
  private tickScheduled = false;
  private yieldToMain!: () => PromiseLike<void>;
  private diag!: SliceDiagnostics;

  public init(options: MutationBufferParam) {
    (
      [
        'mutationCb',
        'blockClass',
        'blockSelector',
        'maskTextClass',
        'maskTextSelector',
        'inlineStylesheet',
        'maskInputOptions',
        'maskTextFn',
        'maskInputFn',
        'keepIframeSrcFn',
        'recordCanvas',
        'inlineImages',
        'slimDOMOptions',
        'dataURLOptions',
        'doc',
        'mirror',
        'iframeManager',
        'stylesheetManager',
        'shadowDomManager',
        'processedNodeManager',
      ] as const
    ).forEach((key) => {
      // just a type trick, the runtime result is correct
      this[key] = options[key] as never;
    });
    // [p27-c2/f4] resolved separately (not stored on `this`): absent key →
    // disabled → original path verbatim
    this.sliceOpts = resolveAsyncMutationOptions(
      (options as MutationBufferParam).asyncMutationProcessing,
    );
    const { yieldToMain, primitive } = createYieldToMain(
      this.sliceOpts.yieldMode,
      this.sliceOpts.yieldFn,
    );
    this.yieldToMain = yieldToMain;
    this.diag = {
      dropped: 0,
      droppedBatches: 0,
      pendingSlices: 0,
      escalateHistogram: [0, 0, 0, 0],
      levelHistogram: [0, 0, 0, 0],
      phaseHistogram: [],
      tickCount: 0,
      maxTickMs: 0,
      yieldPrimitive: primitive,
      errors: 0,
    };
  }

  public freeze() {
    this.frozen = true;
  }

  public unfreeze() {
    this.frozen = false;
    this.emit(); // routes to the pipeline when slicing is enabled
  }

  public isFrozen() {
    return this.frozen;
  }

  public lock() {
    this.locked = true;
  }

  public unlock() {
    this.locked = false;
    this.emit(); // routes to the pipeline when slicing is enabled
  }

  /**
   * [p27-c2/f1] Queue driver. With slicing disabled this is the original
   * path verbatim (collect synchronously, flush synchronously). With
   * slicing enabled: an in-flight session suspends intake (whole batches
   * are queued, invariant ①); otherwise the session starts and the first
   * tick runs synchronously (quick path — small batches never yield).
   */
  public processMutations = (mutations: mutationRecord[]) => {
    if (this.stopped) return;
    if (this.sliceOpts.enabled) {
      if (this.session) {
        this.pendingBatches.push({
          mutations,
          enqueuedAt: monotonicNow(),
        });
        this.updateEscalation(true);
        return;
      }
      this.beginSession([mutations]);
      this.runSliceTick(); // first tick synchronous
      return;
    }
    mutations.forEach(this.processMutation); // adds mutations to the buffer
    this.emit(); // clears buffer if not locked/frozen
  };

  /**
   * [p27-c1] Synchronous flush entry. When slicing is enabled this routes
   * to the pipeline (a session, if any, continues; otherwise nothing to
   * flush — leftovers from an empty-payload session wait for the next real
   * batch, invariant ⑤). When disabled: begin → advance(∞) → finalize,
   * behavior identical to the former monolithic `emit`.
   */
  public emit = () => {
    if (this.stopped) return;
    if (this.frozen || this.locked) {
      return;
    }
    if (this.sliceOpts.enabled) {
      this.resumePipeline();
      return;
    }
    this.flushSyncInternal();
  };

  /**
   * [p27-c2] begin → advance(∞) → finalize in one go, bypassing the
   * frozen/locked gate (callers gate themselves). Used by the disabled
   * path (`emit`) and by `drainSync`'s pending-batch flush.
   */
  private flushSyncInternal(): void {
    const s = this.beginSession([]);
    const r = this.advance(s, Number.POSITIVE_INFINITY);
    if (r.done) this.finalizeSession(r.payload!);
  }

  private beginSession(batches: mutationRecord[][]): SliceSession {
    // delay any modification of the mirror until this function
    // so that the mirror for takeFullSnapshot doesn't get mutated while it's event is being processed
    const s: SliceSession = {
      startedAt: monotonicNow(),
      phase: batches.length ? 'collect' : 'pack',
      batches,
      batchIdx: 0,
      recordIdx: 0,
      step: 0,
      packIdx: 0,
      movedQueue: null,
      adds: [],
      addedIds: new Set<number>(),
      n: null,
      parentNode: null,
      parentId: -1,
      nextSibling: null,
      ancestorBad: false,
      missingParents: new Set<Node>(),
      iter: null,
      curr: null,
      textsOut: [],
      attrsOut: [],
    };
    this.session = s;
    return s;
  }

  /**
   * [p27-c2] Consume the session up to `deadline` (monotonic ms).
   * Returns `done=true` with the assembled payload when the pack phase
   * reached the terminal segment. Every segment checks the deadline
   * between work items and returns `NOT_DONE` for the next tick to resume.
   */
  private advance(s: SliceSession, deadline: number): AdvanceResult {
    // ---- Phase 1: collect (records → buffer fields, budget per record) ----
    if (s.phase === 'collect') {
      const t0 = monotonicNow();
      let consumed = 0;
      while (s.batchIdx < s.batches.length) {
        const batch = s.batches[s.batchIdx];
        while (s.recordIdx < batch.length) {
          this.processMutation(batch[s.recordIdx++]);
          consumed++;
          if (monotonicNow() >= deadline) {
            this.notePhase('collect', consumed, t0);
            return NOT_DONE;
          }
        }
        s.batchIdx++;
        s.recordIdx = 0;
      }
      if (consumed) this.notePhase('collect', consumed, t0);
      s.phase = 'pack';
    }

    // ---- Phase 2: pack — five resumable segments ----

    // seg 0: mapRemoves drain (mirror live-walk per node; D24: single-record
    // cost measured ≤10ms — no per-record sub-budget by default)
    {
      const t0 = monotonicNow();
      let consumed = 0;
      while (this.mapRemoves.length) {
        this.mirror.removeNodeFromMap(this.mapRemoves.shift()!);
        consumed++;
        if (monotonicNow() >= deadline) {
          this.notePhase('mapRemoves', consumed, t0);
          return NOT_DONE;
        }
      }
      if (consumed) this.notePhase('mapRemoves', consumed, t0);
    }

    // seg 1: movedSet → addedSet merge (set ops; 附录C瑕疵② — serialization
    // does NOT happen here, it happens in the addedSet loop below)
    if (s.step === 0) {
      s.step = 1;
      s.packIdx = 0;
      s.movedQueue = Array.from(this.movedSet); // movedSet is stable during pack
    }
    if (s.step === 1 && s.movedQueue) {
      const t0 = monotonicNow();
      let consumed = 0;
      while (s.packIdx < s.movedQueue.length) {
        const moved = s.movedQueue[s.packIdx++];
        const parentNode = dom.parentNode(moved);
        if (
          this.removesSubTreeCache.has(parentNode as Node) &&
          !this.movedSet.has(parentNode as Node)
        ) {
          continue;
        }
        this.addedSet.add(moved);
        consumed++;
        if (monotonicNow() >= deadline) {
          this.notePhase('movedSet', consumed, t0);
          return NOT_DONE;
        }
      }
      if (consumed) this.notePhase('movedSet', consumed, t0);
      s.movedQueue = null;
      s.step = 2;
      s.iter = this.addedSet.values();
      s.curr = s.iter!.next();
    }

    // seg 2: addedSet main loop (inline serialization — 2.4.0 algorithm,
    // body carried over verbatim from C1; resumable via session cursor)
    if (s.step === 2) {
      const adds = s.adds;
      const addedIds = s.addedIds;
      const t0 = monotonicNow();
      let consumed = 0;
      while (this.addedSet.size) {
        // liveness: consume at least one node per tick before honoring the
        // deadline — a stale deadline (budget 0 / late resume) must never
        // starve progress into an infinite tick chain
        if (consumed > 0 && monotonicNow() >= deadline) {
          this.notePhase('addedSet', consumed, t0);
          return NOT_DONE;
        }
        if (s.n !== null && this.addedSet.has(dom.previousSibling(s.n) as Node)) {
          // reuse parentNode, parentId, ancestorBad
          s.nextSibling = s.n; // s.n is a good next sibling
          s.n = dom.previousSibling(s.n) as Node;
        } else {
          let curr = s.curr as IteratorResult<Node>;
          if (!this.addedSet.has(curr.value as Node)) {
            // having the `iter` here rather than picking directly from this.addedSet
            // ensures we don't get caught re-traversing 'tombstones' in the Set
            // (we reuse curr in multiple iterations until it's ancestors and nextSiblings are serialized)
            curr = s.iter!.next();
            s.curr = curr;
          }
          s.n = curr.value as Node;

          // eslint-disable-next-line no-constant-condition
          while (true) {
            s.parentNode = dom.parentNode(s.n as Node);
            if (this.addedSet.has(s.parentNode as Node)) {
              // start at top of added tree so as not to serialize children before their parents (parentId requirement)
              s.n = s.parentNode as Node;
              continue;
            }
            break;
          }

          if (s.missingParents.has(s.parentNode as Node)) {
            s.parentNode = null;
          } else if (s.parentNode) {
            // we have a new parentNode for a 'row' of DOM children
            // perf: we reuse these calculations across all child nodes

            if (!inDom(s.parentNode)) {
              s.ancestorBad = true;
            } else {
              s.ancestorBad =
                isSelfOrAncestorInSet(this.droppedSet, s.parentNode) ||
                this.removesSubTreeCache.has(s.parentNode);

              if (s.ancestorBad && isSelfOrAncestorInSet(this.movedSet, s.n as Node)) {
                // not bad, just moved
                s.ancestorBad = false;
              }
            }

            if (this.addedSet.has(dom.lastChild(s.parentNode) as Node)) {
              // jump instead of crawling nextSibling to nextSibling
              s.n = dom.lastChild(s.parentNode) as Node;
              s.nextSibling = null;
            } else {
              // eslint-disable-next-line no-constant-condition
              while (true) {
                s.nextSibling = dom.nextSibling(s.n as Node);
                if (this.addedSet.has(s.nextSibling as Node)) {
                  // keep going as we can't serialize a node before it's next sibling (nextId requirement)
                  s.n = s.nextSibling as Node;
                  continue;
                }
                break;
              }
            }

            s.parentId = isShadowRoot(s.parentNode)
              ? this.mirror.getId(getShadowHost(s.n as Node))
              : this.mirror.getId(s.parentNode);

            // If the node is the direct child of a shadow root, we treat the shadow host as its parent node.
            if (
              s.parentId === -1 &&
              s.parentNode.nodeType === Node.DOCUMENT_FRAGMENT_NODE
            ) {
              const shadowHost = dom.host(s.parentNode as ShadowRoot);
              s.parentId = this.mirror.getId(shadowHost);
            }
          }
        }

        this.addedSet.delete(s.n as Node); // don't re-iterate

        if (!s.parentNode || s.parentId === -1) {
          s.missingParents.add(s.n as Node); // ensure any added child nodes can also early-out
          continue;
        } else if (s.ancestorBad) {
          // it's possible we could unify missingParents and this.droppedSet
          // but would need to check the subtleties
          this.droppedSet.add(s.n as Node);
          continue;
        }

        let cssCaptured = false;
        if ((s.n as Node).nodeType === Node.TEXT_NODE) {
          const parentTag = (s.parentNode as Element).tagName;
          if (parentTag === 'TEXTAREA') {
            // genTextAreaValueMutation already called via parent
            continue;
          } else if (parentTag === 'STYLE' && addedIds.has(s.parentId)) {
            // css content will be recorded via parent's _cssText attribute when
            // mutation adds entire <style> element
            cssCaptured = true;
          }
        }

        let nextId = s.nextSibling ? this.mirror.getId(s.nextSibling) : null;
        // [p27-fix] -1 = sibling live in the DOM but unrecorded (typically a
        // pending batch under async slicing). Walk past it like IGNORED_NODE
        // instead of dropping the node — see nextSiblingFallbackDebug above.
        let nextSiblingWalkSteps = 0;
        while (
          (nextId === IGNORED_NODE || nextId === -1) &&
          s.nextSibling &&
          ++nextSiblingWalkSteps <= NEXT_SIBLING_WALK_LIMIT
        ) {
          s.nextSibling = s.nextSibling && dom.nextSibling(s.nextSibling);
          nextId = s.nextSibling && this.mirror.getId(s.nextSibling);
        }
        if (nextId === -1) {
          // [p27-fix] only reachable when the walk guard tripped (pathological
          // sibling chain). Fall back to append-at-end instead of dropping:
          // keep the node in the stream AND the mirror.
          nextSiblingFallbackDebug(s.nextSibling);
          s.nextSibling = null;
          nextId = null;
        }
        const sn = serializeNodeWithId(s.n as Node, {
          doc: this.doc,
          mirror: this.mirror,
          blockClass: this.blockClass,
          blockSelector: this.blockSelector,
          maskTextClass: this.maskTextClass,
          maskTextSelector: this.maskTextSelector,
          skipChild: true,
          newlyAddedElement: true,
          inlineStylesheet: this.inlineStylesheet,
          maskInputOptions: this.maskInputOptions,
          maskTextFn: this.maskTextFn,
          maskInputFn: this.maskInputFn,
          slimDOMOptions: this.slimDOMOptions,
          dataURLOptions: this.dataURLOptions,
          recordCanvas: this.recordCanvas,
          inlineImages: this.inlineImages,
          onSerialize: (currentN) => {
            if (isSerializedIframe(currentN, this.mirror)) {
              this.iframeManager.addIframe(currentN as HTMLIFrameElement);
            }
            if (isSerializedStylesheet(currentN, this.mirror)) {
              this.stylesheetManager.trackLinkElement(
                currentN as HTMLLinkElement,
              );
            }
            if (hasShadowRoot(s.n as Node)) {
              // eslint-disable-next-line @typescript-eslint/no-non-null-assertion
              this.shadowDomManager.addShadowRoot(
                dom.shadowRoot(s.n as Node)!,
                this.doc,
              );
            }
          },
          onIframeLoad: (iframe, childSn) => {
            this.iframeManager.attachIframe(iframe, childSn);
            this.shadowDomManager.observeAttachShadow(iframe);
          },
          onStylesheetLoad: (link, childSn) => {
            this.stylesheetManager.attachLinkElement(link, childSn);
          },
          cssCaptured,
        });
        if (sn) {
          adds.push({
            parentId: s.parentId,
            nextId,
            node: sn,
          });
          addedIds.add(sn.id);
        }
        consumed++;
      }
      if (consumed) this.notePhase('addedSet', consumed, t0);
      s.step = 3;
      s.packIdx = 0;
    }

    // seg 3: texts fold (map + filters per item). TEXTAREA reverse-writes
    // `this.attributes` (side-effect chain — must complete before seg 4,
    // invariant ③). `this.texts` does not grow during pack.
    if (s.step === 3) {
      const t0 = monotonicNow();
      let consumed = 0;
      while (s.packIdx < this.texts.length) {
        const text = this.texts[s.packIdx];
        const n = text.node;
        const parent = dom.parentNode(n);
        if (parent && (parent as Element).tagName === 'TEXTAREA') {
          // the node is being ignored as it isn't in the mirror, so shift mutation to attributes on parent textarea
          this.genTextAreaValueMutation(parent as HTMLTextAreaElement);
        }
        const id = this.mirror.getId(n);
        // no need to include on added elements (serialized up to date) and
        // an id not in the mirror map means the target node has been removed
        if (!s.addedIds.has(id) && this.mirror.has(id)) {
          s.textsOut.push({ id, value: text.value });
        }
        s.packIdx++;
        consumed++;
        if (monotonicNow() >= deadline) {
          this.notePhase('texts', consumed, t0);
          return NOT_DONE;
        }
      }
      if (consumed) this.notePhase('texts', consumed, t0);
      s.step = 4;
      s.packIdx = 0;
    }

    // seg 4: attributes fold (map + filters per item; styleDiff double
    // JSON.stringify lives here — the segment T11 measures)
    if (s.step === 4) {
      const t0 = monotonicNow();
      let consumed = 0;
      while (s.packIdx < this.attributes.length) {
        const attribute = this.attributes[s.packIdx];
        const { attributes } = attribute;
        if (typeof attributes.style === 'string') {
          const diffAsStr = JSON.stringify(attribute.styleDiff);
          const unchangedAsStr = JSON.stringify(attribute._unchangedStyles);
          // check if the style diff is actually shorter than the regular string based mutation
          // (which was the whole point of #464 'compact style mutation').
          if (diffAsStr.length < attributes.style.length) {
            // also: CSSOM fails badly when var() is present on shorthand properties, so only proceed with
            // the compact style mutation if these have all been accounted for
            if (
              (diffAsStr + unchangedAsStr).split('var(').length ===
              attributes.style.split('var(').length
            ) {
              attributes.style = attribute.styleDiff;
            }
          }
        }
        const id = this.mirror.getId(attribute.node);
        if (!s.addedIds.has(id) && this.mirror.has(id)) {
          s.attrsOut.push({ id, attributes });
        }
        s.packIdx++;
        consumed++;
        if (monotonicNow() >= deadline) {
          this.notePhase('attributes', consumed, t0);
          return NOT_DONE;
        }
      }
      if (consumed) this.notePhase('attributes', consumed, t0);
      s.step = 5;
    }

    // seg 5: terminal — payload assembly happens in finalizeSession (atomic)
    return {
      done: true,
      payload: {
        texts: s.textsOut,
        attributes: s.attrsOut,
        removes: this.removes,
        adds: s.adds,
      },
    };
  }

  /**
   * [p27-c2] Atomic terminal segment: empty-payload early return (keeps
   * collected state — G6 premise), nine-field reset, mutationCb. The
   * `finalizing` guard (D13) blocks re-entry from the resume chain.
   */
  private finalizeSession(payload: EmitPayload): void {
    if (!this.session) {
      return;
    }
    if (this.finalizing) {
      return;
    }
    this.finalizing = true;
    try {
      // payload may be empty if the mutations happened in some blocked elements
      if (
        !payload.texts.length &&
        !payload.attributes.length &&
        !payload.removes.length &&
        !payload.adds.length
      ) {
        this.session = null;
        return;
      }

      // reset
      this.texts = [];
      this.attributes = [];
      this.attributeMap = new WeakMap<Node, attributeCursor>();
      this.removes = [];
      this.addedSet = new Set<Node>();
      this.movedSet = new Set<Node>();
      this.droppedSet = new Set<Node>();
      this.removesSubTreeCache = new Set<Node>();
      this.movedMap = {};

      try {
        this.mutationCb(payload);
      } finally {
        // clear the session even when the user emit throws: the payload was
        // already reset-and-dispatched, a surviving session would re-run seg5
        // and re-emit it (with `removes` already reset to []) on the next
        // tick — an unbounded retry loop. Upstream's sync path throws once
        // into the MutationObserver callback; the async path must not loop.
        this.session = null;
      }
    } finally {
      this.finalizing = false;
      // tail: the only entry that starts a session from the queue. Runs on
      // BOTH paths (empty-payload early return included) — skipping it on
      // the empty path would strand queued batches forever.
      this.resumePipeline();
    }
  }

  // ------------------------------------------------------------------
  // [p27-c2] tick chain
  // ------------------------------------------------------------------

  private runSliceTick = (): void => {
    const s = this.session;
    if (!s) return;
    if (this.stopped) return; // stop() → drainSync takes over
    if (this.finalizing || this.draining) return;
    if (this.frozen || this.locked) return; // suspended; unfreeze/unlock restarts via emit → resumePipeline
    const lv = this.updateEscalation(false); // recompute before the deadline (v3 impl 瑕疵①)
    this.diag.levelHistogram[lv]++;
    const budget = tickBudgetForLevel(
      lv,
      this.sliceOpts.budgetMs,
      this.sliceOpts.maxTickMs,
    );
    const deadline = monotonicNow() + budget;
    const t0 = monotonicNow();
    let r: AdvanceResult;
    try {
      r = this.advance(s, deadline);
    } catch (err) {
      this.handleSliceError(err);
      return;
    } finally {
      const dt = monotonicNow() - t0;
      this.diag.tickCount++;
      if (dt > this.diag.maxTickMs) this.diag.maxTickMs = dt;
    }
    if (r.done) {
      try {
        this.finalizeSession(r.payload!);
      } catch (err) {
        // mutationCb threw mid-finalize. The session was already cleared
        // inside finalizeSession (no retry), but resumePipeline may have
        // opened the next one — dispatch the error without touching the
        // pipeline state (async ticks cannot rethrow into the MO callback).
        this.diag.errors++;
        const handled = dispatchErrorToHandler(err);
        if (!handled) {
          console.error(
            '[p27-slice] mutationCb failed while finalizing a sliced payload.',
            err,
          );
        }
      }
    } else {
      this.scheduleTick();
    }
  };

  /**
   * Schedule the next tick through the yield primitive. Every batch
   * boundary goes through a yield — micro-batches can never chain
   * synchronously without bound.
   */
  private scheduleTick(): void {
    if (this.tickScheduled) return;
    if (this.finalizing || this.draining || this.stopped) return;
    let yielded: PromiseLike<void>;
    try {
      this.tickScheduled = true;
      yielded = this.yieldToMain();
    } catch (err) {
      // a synchronously-throwing yield primitive (host/test override) must
      // not leave tickScheduled wedged true — that would permanently kill
      // the chain and queue every later batch without bound
      this.tickScheduled = false;
      this.handleSliceError(err);
      return;
    }
    void Promise.resolve(yielded).then(
      () => {
        this.tickScheduled = false;
        this.runSliceTick();
      },
      (err) => {
        this.tickScheduled = false;
        this.handleSliceError(err);
      },
    );
  }

  /**
   * [p27-c2] Pipeline tail. Guards: finalizing/draining/stopped (no
   * re-entry), disabled (original path has no pipeline).
   *
   * G6/D18: deliberately NO hasCollected branch — "collected state non-empty
   * but queue empty" is collapse-race residue; opening an empty session
   * there produced an empty payload, which early-returns without clearing
   * collected state, which re-opened an empty session — synchronous
   * infinite recursion → recording black screen. Leftovers are carried out
   * by the next real batch's session (collected state accumulates across
   * batches by original semantics — no leak).
   */
  private resumePipeline = (): void => {
    if (this.finalizing || this.draining || this.stopped) return;
    if (!this.sliceOpts.enabled) return;
    if (this.session) {
      // suspended session (freeze/lock raced a tick): restart the chain
      this.scheduleTick();
      return;
    }
    if (this.pendingBatches.length) {
      this.beginSession([this.pendingBatches.shift()!.mutations]);
      this.scheduleTick(); // async — batch boundaries always yield
      return;
    }
    // queue empty → nothing to do
  };

  /**
   * [p27-c2] Slice-tick error policy: abort the session, keep collected
   * state (next real batch carries it out — D18 semantics), count and
   * forward to the record-level errorHandler (async ticks bypass
   * callbackWrapper, so dispatch explicitly). Unlike the sync path we
   * cannot rethrow into the MutationObserver callback — a console.error
   * stands in for `throw` when no handler is registered.
   */
  private handleSliceError(err: unknown): void {
    this.diag.errors++;
    this.session = null;
    const handled = dispatchErrorToHandler(err);
    if (!handled) {
      console.error(
        '[p27-slice] MutationBuffer tick failed; session aborted, collected state preserved.',
        err,
      );
    }
  }

  /**
   * [p27-c2/g8] Escalation level from queue depth and head-of-queue age,
   * whichever crosses its threshold first (level = max of the two).
   * `recordHistogram=true` on enqueue (the audit point); plain recompute on
   * every tick before the deadline is taken (queue drain naturally falls
   * back to L0).
   */
  private updateEscalation(recordHistogram: boolean): number {
    let depth = 0;
    for (const b of this.pendingBatches) depth += b.mutations.length;
    const now = monotonicNow();
    const delay = this.pendingBatches.length
      ? now - this.pendingBatches[0].enqueuedAt
      : 0;
    let lv = 0;
    if (
      depth > this.sliceOpts.maxPendingRecords ||
      delay > this.sliceOpts.maxQueueDelayMs
    ) {
      lv = 3;
    } else if (
      depth > this.sliceOpts.maxPendingRecords / 2 ||
      delay > (this.sliceOpts.maxQueueDelayMs * 2) / 3
    ) {
      lv = 2;
    } else if (
      depth > this.sliceOpts.maxPendingRecords / 4 ||
      delay > this.sliceOpts.maxQueueDelayMs / 3
    ) {
      lv = 1;
    }
    if (recordHistogram) this.diag.escalateHistogram[lv]++;
    return lv;
  }

  /** [p27-c3] per-segment timing accumulation (H6 per-phase histogram) */
  private notePhase(
    phase: SlicePhaseStat['phase'],
    consumed: number,
    t0: number,
  ): void {
    if (!consumed) return;
    let st = this.diag.phaseHistogram.find((p) => p.phase === phase);
    if (!st) {
      st = { phase, ticks: 0, consumed: 0, totalMs: 0, maxMs: 0 };
      this.diag.phaseHistogram.push(st);
    }
    const dt = monotonicNow() - t0;
    st.ticks++;
    st.consumed += consumed;
    st.totalMs += dt;
    if (dt > st.maxMs) st.maxMs = dt;
  }

  // ------------------------------------------------------------------
  // [p27-c2/f10] drainSync — stop-time bounded synchronous flush (G1)
  // ------------------------------------------------------------------

  /**
   * Bounded synchronous completion at record-stop time. Semantics (D19):
   *  - in-flight session: advanced under the budget; if the budget runs
   *    out, the remainder is completed inline WITHOUT a deadline
    *  (declared unbounded; measured scale of the pack tail is ≤10ms per
   *    1.36MB batch) — texts→attributes order is preserved by segment
   *    order, no entry is dropped;
   *  - pending batches: flushed on the original synchronous path within
   *    the budget; whatever does not fit is counted and dropped;
   *  - deliberately bypasses frozen/locked: stop unconditionally flushes
   *    (an improvement over the original frozen-state silent drop).
   */
  public drainSync(budgetMs?: number): SliceDrainResult {
    const result: SliceDrainResult = {
      dropped: 0,
      droppedBatches: 0,
      pendingSlices: 0,
      forcedComplete: false,
      overrunMs: 0,
    };
    if (this.draining) return result; // re-entry no-op
    if (this.finalizing) {
      // re-entered from inside a mutationCb (host calling stop() within its
      // own emit callback): the in-flight finalize owns the session and a
      // nested loop would busy-spin on the finalizing guard. Deferred —
      // known corner; sdk stop chains never call stop() from mutationCb.
      console.warn(
        '[p27-slice] drainSync skipped: a finalize is in flight (stop during emit callback).',
      );
      return result;
    }
    this.draining = true;
    try {
      const budget = budgetMs ?? this.sliceOpts.drainBudgetMs;
      const deadline = monotonicNow() + budget;
      while (this.session && monotonicNow() < deadline) {
        const tickDeadline = Math.min(
          deadline,
          monotonicNow() + this.sliceOpts.maxTickMs,
        );
        const r = this.advance(this.session, tickDeadline);
        if (r.done) this.finalizeSession(r.payload!);
      }
      if (this.session) {
        // count everything force-completed past the deadline: un-collected
        // records (collect phase) AND pack-phase items folded inline — the
        // D19 declared-unbounded path
        const s = this.session;
        const collectLeft = s.batches
          .slice(s.batchIdx)
          .reduce(
            (n, b, i) => n + (i === 0 ? b.length - s.recordIdx : b.length),
            0,
          );
        const movedLeft =
          s.step < 1
            ? this.movedSet.size
            : s.step === 1 && s.movedQueue
            ? Math.max(0, s.movedQueue.length - s.packIdx)
            : 0;
        const packLeft =
          this.mapRemoves.length +
          movedLeft +
          (s.step <= 2 ? this.addedSet.size : 0) +
          (s.step < 3
            ? this.texts.length
            : s.step === 3
            ? Math.max(0, this.texts.length - s.packIdx)
            : 0) +
          (s.step < 4
            ? this.attributes.length
            : s.step === 4
            ? Math.max(0, this.attributes.length - s.packIdx)
            : 0);
        result.pendingSlices = collectLeft + packLeft;
        const deadlineAt = monotonicNow();
        const r = this.advance(this.session, Number.POSITIVE_INFINITY);
        this.finalizeSession(r.payload!);
        result.forcedComplete = true;
        result.overrunMs = monotonicNow() - deadlineAt;
      }
      while (this.pendingBatches.length && monotonicNow() < deadline) {
        const b = this.pendingBatches.shift()!.mutations;
        b.forEach(this.processMutation);
        this.flushSyncInternal(); // original path, bypasses frozen/locked (D19)
      }
      result.droppedBatches = this.pendingBatches.length;
      result.dropped = this.pendingBatches.reduce(
        (n, b) => n + b.mutations.length,
        0,
      );
      this.diag.dropped += result.dropped;
      this.diag.droppedBatches += result.droppedBatches;
      this.diag.pendingSlices += result.pendingSlices;
      this.pendingBatches = [];
      return result;
    } finally {
      this.draining = false;
    }
  }

  /**
   * [p27-c2] takeFullSnapshot guard: synchronously complete an in-flight
   * session (emitting its payload) before the snapshot's lock window, so
   * the full snapshot serializes a settled mirror. Without this, a session
   * parked mid-pack would let the snapshot assign mirror ids to nodes the
   * session was about to serialize → duplicate add events downstream.
   * Frozen/locked buffers are skipped: that combination keeps the original
   * upstream behavior (mutations withheld until unfreeze, applying against
   * the rebuilt mirror).
   */
  public prepareForFullSnapshot(): void {
    if (this.stopped || this.draining || this.finalizing) return;
    if (!this.sliceOpts.enabled) return; // sync path — no session can be in flight
    if (this.frozen || this.locked) return;
    if (!this.session) return;
    const r = this.advance(this.session, Number.POSITIVE_INFINITY);
    if (r.done) this.finalizeSession(r.payload!);
  }

  /** [p27-c2/f6] stop-time: kill the tick chain and drop future intake. */
  public markStopped(): void {
    this.stopped = true;
  }

  /** [p27-c3] diagnostics snapshot for telemetry (sdk S3 forwards these). */
  public getSliceDiagnostics(): Readonly<SliceDiagnostics> {
    return this.diag;
  }

  public isSliceEnabled(): boolean {
    return this.sliceOpts.enabled;
  }

  private genTextAreaValueMutation = (textarea: HTMLTextAreaElement) => {
    let item = this.attributeMap.get(textarea);
    if (!item) {
      item = {
        node: textarea,
        attributes: {},
        styleDiff: {},
        _unchangedStyles: {},
      };
      this.attributes.push(item);
      this.attributeMap.set(textarea, item);
    }
    const value = Array.from(
      dom.childNodes(textarea),
      (cn) => dom.textContent(cn) || '',
    ).join('');
    item.attributes.value = maskInputValue({
      element: textarea,
      maskInputOptions: this.maskInputOptions,
      tagName: textarea.tagName,
      type: getInputType(textarea),
      value,
      maskInputFn: this.maskInputFn,
    });
  };

  private processMutation = (m: mutationRecord) => {
    if (isIgnored(m.target, this.mirror, this.slimDOMOptions)) {
      return;
    }
    switch (m.type) {
      case 'characterData': {
        const value = dom.textContent(m.target);

        if (
          !isBlocked(m.target, this.blockClass, this.blockSelector, false) &&
          value !== m.oldValue
        ) {
          this.texts.push({
            value:
              needMaskingText(
                m.target,
                this.maskTextClass,
                this.maskTextSelector,
                true, // checkAncestors
              ) && value
                ? this.maskTextFn
                  ? this.maskTextFn(value, closestElementOfNode(m.target))
                  : value.replace(/[\S]/g, '*')
                : value,
            node: m.target,
          });
        }
        break;
      }
      case 'attributes': {
        const target = m.target as HTMLElement;
        const tagNameLower = toLowerCase(target.tagName);
        let attributeName = m.attributeName as string;
        let value = (m.target as HTMLElement).getAttribute(attributeName);

        if (attributeName === 'value') {
          const type = getInputType(target);

          value = maskInputValue({
            element: target,
            maskInputOptions: this.maskInputOptions,
            tagName: target.tagName,
            type,
            value,
            maskInputFn: this.maskInputFn,
          });
        }
        if (
          isBlocked(m.target, this.blockClass, this.blockSelector, false) ||
          value === m.oldValue
        ) {
          return;
        }

        let item = this.attributeMap.get(m.target);
        if (
          tagNameLower === 'iframe' &&
          attributeName === 'src' &&
          !this.keepIframeSrcFn(value as string)
        ) {
          if (!(target as HTMLIFrameElement).contentDocument) {
            // we can't record it directly as we can't see into it
            // preserve the src attribute so a decision can be taken at replay time
            attributeName = 'rr_src';
          } else {
            return;
          }
        }
        if (!item) {
          item = {
            node: m.target,
            attributes: {},
            styleDiff: {},
            _unchangedStyles: {},
          };
          this.attributes.push(item);
          this.attributeMap.set(m.target, item);
        }

        // Keep this property on inputs that used to be password inputs
        // This is used to ensure we do not unmask value when using e.g. a "Show password" type button
        if (
          attributeName === 'type' &&
          tagNameLower === 'input' &&
          (m.oldValue || '').toLowerCase() === 'password'
        ) {
          target.setAttribute('data-rr-is-password', 'true');
        }

        if (!ignoreAttribute(tagNameLower, attributeName, value)) {
          // overwrite attribute if the mutations was triggered in same time
          item.attributes[attributeName] = transformAttribute(
            this.doc,
            tagNameLower,
            toLowerCase(attributeName),
            value,
          );
          if (attributeName === 'style') {
            const old = this.doc.createElement('span');
            if (m.oldValue) {
              old.style.cssText = m.oldValue;
            }
            for (const pname of Array.from(target.style)) {
              const newValue = target.style.getPropertyValue(pname);
              const newPriority = target.style.getPropertyPriority(pname);
              if (
                newValue !== old.style.getPropertyValue(pname) ||
                newPriority !== old.style.getPropertyPriority(pname)
              ) {
                if (newPriority === '') {
                  item.styleDiff[pname] = newValue;
                } else {
                  item.styleDiff[pname] = [newValue, newPriority];
                }
              } else {
                // for checking
                item._unchangedStyles[pname] = [newValue, newPriority];
              }
            }
            for (const pname of Array.from(old.style)) {
              if (target.style.getPropertyValue(pname) === '') {
                // "if not set, returns the empty string"
                item.styleDiff[pname] = false; // delete
              }
            }
          } else if (attributeName === 'open' && target.tagName === 'DIALOG') {
            if (target.matches('dialog:modal')) {
              item.attributes['rr_open_mode'] = 'modal';
            } else {
              item.attributes['rr_open_mode'] = 'non-modal';
            }
          }
        }
        break;
      }
      case 'childList': {
        /**
         * Parent is blocked, ignore all child mutations
         */
        if (isBlocked(m.target, this.blockClass, this.blockSelector, true))
          return;

        if ((m.target as Element).tagName === 'TEXTAREA') {
          // children would be ignored in genAdds as they aren't in the mirror
          this.genTextAreaValueMutation(m.target as HTMLTextAreaElement);
          return; // any removedNodes won't have been in mirror either
        }

        m.addedNodes.forEach((n) => this.genAdds(n, m.target));
        m.removedNodes.forEach((n) => {
          if (!inDom(n)) {
            this.shadowDomManager.removeShadowRootsIn(n);
          }
          const nodeId = this.mirror.getId(n);
          const parentId = isShadowRoot(m.target)
            ? this.mirror.getId(dom.host(m.target))
            : this.mirror.getId(m.target);
          if (
            isBlocked(m.target, this.blockClass, this.blockSelector, false) ||
            isIgnored(n, this.mirror, this.slimDOMOptions) ||
            !isSerialized(n, this.mirror)
          ) {
            return;
          }
          // removed node has not been serialized yet, just remove it from the Set
          if (this.addedSet.has(n)) {
            deepDelete(this.addedSet, n);
            this.droppedSet.add(n);
          } else if (this.addedSet.has(m.target) && nodeId === -1) {
            /**
             * If target was newly added and removed child node was
             * not serialized, it means the child node has been removed
             * before callback fired, so we can ignore it because
             * newly added node will be serialized without child nodes.
             * TODO: verify this
             */
          } else if (isAncestorRemoved(m.target, this.mirror)) {
            /**
             * If parent id was not in the mirror map any more, it
             * means the parent node has already been removed. So
             * the node is also removed which we do not need to track
             * and replay.
             */
          } else if (
            this.movedSet.has(n) &&
            this.movedMap[moveKey(nodeId, parentId)]
          ) {
            deepDelete(this.movedSet, n);
          } else {
            this.removes.push({
              parentId,
              id: nodeId,
              isShadow:
                isShadowRoot(m.target) && isNativeShadowDom(m.target)
                  ? true
                  : undefined,
            });
            processRemoves(n, this.removesSubTreeCache);
          }
          this.mapRemoves.push(n);
        });
        break;
      }
      default:
        break;
    }
  };

  /**
   * Make sure you check if `n`'s parent is blocked before calling this function
   * */
  private genAdds = (n: Node, target?: Node) => {
    // this node was already recorded in other buffer, ignore it
    if (this.processedNodeManager.inOtherBuffer(n, this)) return;

    // if n is added to set, there is no need to travel it and its' children again
    if (this.addedSet.has(n) || this.movedSet.has(n)) return;

    if (this.mirror.hasNode(n)) {
      if (isIgnored(n, this.mirror, this.slimDOMOptions)) {
        return;
      }
      this.movedSet.add(n);
      let targetId: number | null = null;
      if (target && this.mirror.hasNode(target)) {
        targetId = this.mirror.getId(target);
      }
      if (targetId && targetId !== -1) {
        this.movedMap[moveKey(this.mirror.getId(n), targetId)] = true;
      }
    } else {
      this.addedSet.add(n);
      this.droppedSet.delete(n);
    }

    // if this node is blocked `serializeNode` will turn it into a placeholder element
    // but we have to remove it's children otherwise they will be added as placeholders too
    if (!isBlocked(n, this.blockClass, this.blockSelector, false)) {
      dom.childNodes(n).forEach((childN) => this.genAdds(childN));
      if (hasShadowRoot(n)) {
        // eslint-disable-next-line @typescript-eslint/no-non-null-assertion
        dom.childNodes(dom.shadowRoot(n)!).forEach((childN) => {
          this.processedNodeManager.add(childN, this);
          this.genAdds(childN, n);
        });
      }
    }
  };
}

/**
 * Some utils to handle the mutation observer DOM records.
 * It should be more clear to extend the native data structure
 * like Set and Map, but currently Typescript does not support
 * that.
 */
function deepDelete(addsSet: Set<Node>, n: Node) {
  addsSet.delete(n);
  dom.childNodes(n).forEach((childN) => deepDelete(addsSet, childN));
}

function processRemoves(n: Node, cache: Set<Node>) {
  const queue = [n];

  while (queue.length) {
    // eslint-disable-next-line no-non-null-assertion
    const next = queue.pop()!;
    if (cache.has(next)) continue;
    cache.add(next);
    dom.childNodes(next).forEach((n) => queue.push(n));
  }

  return;
}

function isSelfOrAncestorInSet(set: Set<Node>, n: Node): boolean {
  if (set.size === 0) return false;
  return _isSelfOrAncestorInSet(set, n);
}

function _isSelfOrAncestorInSet(set: Set<Node>, n: Node): boolean {
  if (set.has(n)) {
    return true;
  }
  const parent = dom.parentNode(n);
  if (!parent) {
    return false;
  }
  return _isSelfOrAncestorInSet(set, parent);
}
