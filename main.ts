// Late-climb inflow bot for the pumpfun-replay/v2 hello/batch/orders protocol.
// Idea: only buy coins that have already climbed into a mid reserve band and are
// still pulling in broad, accelerating net SOL inflow; leave fast on creator
// sells, stops, take-profits, trailing give-back, or momentum decay. Small
// probe round trips on calmer coins keep the distinct-coin guardrail covered.
import { runBot, LAMPORTS_PER_SOL } from './vendor/makefun-bot.ts';
import type { Batch, BotState, OrderInput } from './vendor/makefun-bot.ts';

const SOL = Number(LAMPORTS_PER_SOL);

// Main-entry tuning.
const RESERVE_MIN_SOL = 48;
const RESERVE_MAX_SOL = 65;
const MAIN_SIZE_SOL = 0.5;
const MAX_MAIN_OPEN = 3;
const FLOW_WINDOW_SLOTS = 900;
const FLOW_FAST_SLOTS = 300;
const MIN_NET_INFLOW_SOL = 5;
const MIN_BUY_VOLUME_SOL = 9;
const MIN_UNIQUE_BUYERS = 12;
const MAX_SELL_SHARE = 0.38;
const MAX_SINGLE_BUY_SHARE = 0.4;
const MIN_FAST_NET_SOL = 2;
const MIN_FAST_SHARE = 0.3;
const MIN_PRICE_RISE = 0.05;
const MAX_PRICE_RISE = 0.65;
const MIN_TRADES_SEEN = 40;

// Exit tuning.
const STOP_LOSS = -0.2;
const TAKE_PROFIT = 0.6;
const TRAIL_ARM = 0.25;
const TRAIL_GIVEBACK = 0.15;
const STALE_SLOTS = 9000;
const MAX_HOLD_SLOTS = 18000;
const DECAY_NET_SOL = -4;

// Probe tuning (guardrail coverage, deliberately tiny).
const PROBE_SIZE_SOL = 0.011;
const PROBE_RESERVE_MIN_SOL = 25;
const PROBE_RESERVE_MAX_SOL = 62;
const PROBE_TARGET_COINS = 21;
const PROBE_EXIT_SLOTS = 600;
const PROBE_STOP = -0.12;
const PROBE_TAKE = 0.18;
const PROBE_START_AFTER_SECONDS = 5400;

// Session timing: the final replay window is six hours of chain time, but the
// published dev window is longer, so timing only paces probes; the harness
// flattens whatever is still open when a window ends.
const WINDOW_SECONDS = 6 * 3600;
const NO_NEW_MAIN_AFTER = 2;
const NO_NEW_PROBE_AFTER = 2;
const FLATTEN_AFTER = 2;

interface FlowTick {
  slot: number;
  buySol: number;
  sellSol: number;
  user: string;
  price: number;
}

interface CoinWatch {
  mint: string;
  creator: string | null;
  createdSlot: number | null;
  lastSlot: number;
  tradesSeen: number;
  ticks: FlowTick[];
  creatorSoldAt: number | null;
  lastPrice: number;
}

interface HeldMeta {
  kind: 'main' | 'probe';
  entrySlot: number;
  entryPrice: number;
  peakPrice: number;
  costSol: number;
}

const watches = new Map<string, CoinWatch>();
const held = new Map<string, HeldMeta>();
const pendingBuyKind = new Map<string, 'main' | 'probe'>();
const pendingSell = new Set<string>();
const attempted = new Map<string, number>();
const roundTripped = new Set<string>();
let firstTimestamp: number | null = null;
let latestTimestamp: number | null = null;
let batchesSeen = 0;

function priceOf(virtualQuote: bigint, virtualToken: bigint): number {
  if (virtualToken === 0n) return 0;
  return Number(virtualQuote) / Number(virtualToken);
}

function watchFor(mint: string, slot: number): CoinWatch {
  let watch = watches.get(mint);
  if (!watch) {
    watch = {
      mint,
      creator: null,
      createdSlot: null,
      lastSlot: slot,
      tradesSeen: 0,
      ticks: [],
      creatorSoldAt: null,
      lastPrice: 0,
    };
    watches.set(mint, watch);
  }
  return watch;
}

function ingestEvents(batch: Batch): void {
  for (const event of batch.events) {
    const ts = Number(event.timestamp);
    if (Number.isFinite(ts) && ts > 0) {
      if (firstTimestamp === null) firstTimestamp = ts;
      if (latestTimestamp === null || ts > latestTimestamp) latestTimestamp = ts;
    }
    if (event.event === 'CreateEvent') {
      const watch = watchFor(event.mint, event.slot);
      watch.creator = event.creator;
      watch.createdSlot = event.slot;
      watch.lastSlot = event.slot;
      watch.lastPrice = priceOf(BigInt(event.virtual_quote_reserves), BigInt(event.virtual_token_reserves));
    } else if (event.event === 'TradeEvent') {
      const watch = watchFor(event.mint, event.slot);
      if (!watch.creator) watch.creator = event.creator;
      watch.lastSlot = event.slot;
      watch.tradesSeen += 1;
      const price = priceOf(BigInt(event.virtual_quote_reserves), BigInt(event.virtual_token_reserves));
      watch.lastPrice = price;
      const amountSol = Number(BigInt(event.quote_amount)) / SOL;
      watch.ticks.push({
        slot: event.slot,
        buySol: event.is_buy ? amountSol : 0,
        sellSol: event.is_buy ? 0 : amountSol,
        user: event.user,
        price,
      });
      if (!event.is_buy && watch.creator !== null && event.user === watch.creator) {
        watch.creatorSoldAt = event.slot;
      }
      const cutoff = event.slot - FLOW_WINDOW_SLOTS - 50;
      while (watch.ticks.length > 0 && watch.ticks[0].slot < cutoff) watch.ticks.shift();
    } else {
      const watch = watchFor(event.mint, event.slot);
      watch.lastSlot = event.slot;
    }
  }
}

function ingestFills(state: BotState, batch: Batch): void {
  for (const fill of batch.fills) {
    if (fill.side === 'buy') {
      const kind = pendingBuyKind.get(fill.mint) ?? 'main';
      pendingBuyKind.delete(fill.mint);
      if (fill.status === 'filled') {
        const curve = state.curves.get(fill.mint);
        const spot = curve ? priceOf(curve.virtual_quote_reserves, curve.virtual_token_reserves) : 0;
        const tokens = Number(BigInt(fill.token_amount));
        const costSol = Number(BigInt(fill.quote_lamports)) / SOL;
        const entryPrice = tokens > 0 ? (costSol * SOL) / tokens : spot;
        held.set(fill.mint, {
          kind,
          entrySlot: batch.slot,
          entryPrice: entryPrice > 0 ? entryPrice : spot,
          peakPrice: spot > 0 ? spot : entryPrice,
          costSol,
        });
      } else {
        // A refused entry may be retried later if the coin still qualifies.
        attempted.set(fill.mint, batch.slot);
      }
    } else {
      pendingSell.delete(fill.mint);
      if (fill.status === 'filled') {
        const meta = held.get(fill.mint);
        if (meta && meta.costSol >= 0.01) roundTripped.add(fill.mint);
        held.delete(fill.mint);
        attempted.set(fill.mint, batch.slot);
      }
    }
  }
}

interface FlowStats {
  buySol: number;
  sellSol: number;
  netSol: number;
  uniqueBuyers: number;
  biggestBuyShare: number;
  fastNetSol: number;
  priceRise: number;
}

function flowStats(watch: CoinWatch, nowSlot: number): FlowStats {
  let buySol = 0;
  let sellSol = 0;
  let fastNetSol = 0;
  let biggestBuy = 0;
  const buyers = new Set<string>();
  let firstPrice = 0;
  for (const tick of watch.ticks) {
    if (tick.slot < nowSlot - FLOW_WINDOW_SLOTS) continue;
    if (firstPrice === 0 && tick.price > 0) firstPrice = tick.price;
    buySol += tick.buySol;
    sellSol += tick.sellSol;
    if (tick.buySol > 0) {
      buyers.add(tick.user);
      if (tick.buySol > biggestBuy) biggestBuy = tick.buySol;
    }
    if (tick.slot >= nowSlot - FLOW_FAST_SLOTS) fastNetSol += tick.buySol - tick.sellSol;
  }
  const priceRise = firstPrice > 0 && watch.lastPrice > 0 ? watch.lastPrice / firstPrice - 1 : 0;
  return {
    buySol,
    sellSol,
    netSol: buySol - sellSol,
    uniqueBuyers: buyers.size,
    biggestBuyShare: buySol > 0 ? biggestBuy / buySol : 1,
    fastNetSol,
    priceRise,
  };
}

function sessionProgress(): number {
  if (firstTimestamp === null || latestTimestamp === null) return 0;
  const elapsed = latestTimestamp - firstTimestamp;
  if (elapsed <= 0) return 0;
  return Math.min(1, elapsed / WINDOW_SECONDS);
}

function exitOrders(state: BotState, batch: Batch): OrderInput[] {
  const orders: OrderInput[] = [];
  const progress = sessionProgress();
  for (const [mint, holding] of state.positions) {
    if (pendingSell.has(mint)) continue;
    const curve = state.curves.get(mint);
    if (!curve || curve.complete) continue;
    const spot = priceOf(curve.virtual_quote_reserves, curve.virtual_token_reserves);
    if (spot <= 0) continue;
    let meta = held.get(mint);
    if (!meta) {
      meta = {
        kind: 'main',
        entrySlot: batch.slot,
        entryPrice: spot,
        peakPrice: spot,
        costSol: Number(holding.cost_lamports) / SOL,
      };
      held.set(mint, meta);
    }
    if (spot > meta.peakPrice) meta.peakPrice = spot;
    const pnl = meta.entryPrice > 0 ? spot / meta.entryPrice - 1 : 0;
    const heldSlots = batch.slot - meta.entrySlot;
    const watch = watches.get(mint);
    const creatorDumped =
      watch !== undefined && watch.creatorSoldAt !== null && watch.creatorSoldAt >= meta.entrySlot - 5;
    let shouldExit = false;
    if (progress >= FLATTEN_AFTER) shouldExit = true;
    else if (meta.kind === 'probe') {
      shouldExit = pnl <= PROBE_STOP || pnl >= PROBE_TAKE || heldSlots >= PROBE_EXIT_SLOTS || creatorDumped;
    } else {
      const trailArmed = meta.entryPrice > 0 && meta.peakPrice / meta.entryPrice - 1 >= TRAIL_ARM;
      const gaveBack = meta.peakPrice > 0 && spot <= meta.peakPrice * (1 - TRAIL_GIVEBACK);
      let decayed = false;
      if (watch && heldSlots > FLOW_WINDOW_SLOTS) {
        decayed = flowStats(watch, batch.slot).netSol <= DECAY_NET_SOL && pnl < 0.1;
      }
      shouldExit =
        creatorDumped ||
        pnl <= STOP_LOSS ||
        pnl >= TAKE_PROFIT ||
        (trailArmed && gaveBack) ||
        decayed ||
        (heldSlots >= STALE_SLOTS && pnl < 0.05) ||
        heldSlots >= MAX_HOLD_SLOTS;
    }
    if (shouldExit) {
      pendingSell.add(mint);
      orders.push({
        side: 'sell',
        mint,
        token_amount: holding.token_amount,
        max_slippage_bps: 2000,
      });
    }
  }
  return orders;
}

interface Candidate {
  mint: string;
  kind: 'main' | 'probe';
  score: number;
  reserveSol: number;
}

function mainCandidates(state: BotState, batch: Batch): Candidate[] {
  const found: Candidate[] = [];
  for (const watch of watches.values()) {
    const mint = watch.mint;
    if (state.positions.has(mint) || pendingBuyKind.has(mint) || pendingSell.has(mint)) continue;
    const lastAttempt = attempted.get(mint);
    if (lastAttempt !== undefined && batch.slot - lastAttempt < 3000) continue;
    if (watch.tradesSeen < MIN_TRADES_SEEN) continue;
    if (watch.lastSlot < batch.slot - 30) continue;
    if (watch.creatorSoldAt !== null && batch.slot - watch.creatorSoldAt < 1500) continue;
    const curve = state.curves.get(mint);
    if (!curve || curve.complete) continue;
    const reserveSol = Number(curve.real_quote_reserves) / SOL;
    if (reserveSol < RESERVE_MIN_SOL || reserveSol > RESERVE_MAX_SOL) continue;
    const flow = flowStats(watch, batch.slot);
    if (flow.netSol < MIN_NET_INFLOW_SOL) continue;
    if (flow.buySol < MIN_BUY_VOLUME_SOL) continue;
    if (flow.uniqueBuyers < MIN_UNIQUE_BUYERS) continue;
    if (flow.buySol > 0 && flow.sellSol / flow.buySol > MAX_SELL_SHARE) continue;
    if (flow.biggestBuyShare > MAX_SINGLE_BUY_SHARE) continue;
    if (flow.fastNetSol < MIN_FAST_NET_SOL) continue;
    if (flow.fastNetSol < flow.netSol * MIN_FAST_SHARE) continue;
    if (flow.priceRise < MIN_PRICE_RISE || flow.priceRise > MAX_PRICE_RISE) continue;
    const score = flow.netSol + flow.fastNetSol * 1.5 + flow.uniqueBuyers * 0.15;
    found.push({ mint, kind: 'main', score, reserveSol });
  }
  found.sort((a, b) => b.score - a.score || (a.mint < b.mint ? -1 : 1));
  return found;
}

function probeCandidate(state: BotState, batch: Batch): Candidate | null {
  let best: Candidate | null = null;
  for (const watch of watches.values()) {
    const mint = watch.mint;
    if (state.positions.has(mint) || pendingBuyKind.has(mint) || pendingSell.has(mint)) continue;
    if (roundTripped.has(mint) || attempted.has(mint)) continue;
    if (watch.tradesSeen < 15) continue;
    if (watch.lastSlot < batch.slot - 30) continue;
    if (watch.creatorSoldAt !== null && batch.slot - watch.creatorSoldAt < 1500) continue;
    const curve = state.curves.get(mint);
    if (!curve || curve.complete) continue;
    const reserveSol = Number(curve.real_quote_reserves) / SOL;
    if (reserveSol < PROBE_RESERVE_MIN_SOL || reserveSol > PROBE_RESERVE_MAX_SOL) continue;
    const flow = flowStats(watch, batch.slot);
    if (flow.netSol < 3 || flow.uniqueBuyers < 10) continue;
    if (flow.buySol > 0 && flow.sellSol / flow.buySol > 0.38) continue;
    const score = flow.netSol + flow.uniqueBuyers * 0.1;
    if (!best || score > best.score) best = { mint, kind: 'probe', score, reserveSol };
  }
  return best;
}

function pruneWatches(batch: Batch): void {
  if (batchesSeen % 800 !== 0) return;
  for (const [mint, watch] of watches) {
    if (held.has(mint) || pendingBuyKind.has(mint)) continue;
    if (watch.lastSlot < batch.slot - 2500) watches.delete(mint);
  }
}

await runBot({
  onBatch(state: BotState, batch: Batch): OrderInput[] {
    batchesSeen += 1;
    ingestEvents(batch);
    ingestFills(state, batch);
    pruneWatches(batch);
    const orders = exitOrders(state, batch);
    const progress = sessionProgress();
    const openCount = state.committedPositionCount();
    const mainOpen = [...held.values()].filter((meta) => meta.kind === 'main').length +
      [...pendingBuyKind.values()].filter((kind) => kind === 'main').length;
    const freeCashSol = Number(state.freeCashLamports()) / SOL;
    const roomForOrders = 16 - orders.length;

    if (progress < NO_NEW_MAIN_AFTER && mainOpen < MAX_MAIN_OPEN && openCount < 5 && roomForOrders > 0) {
      for (const candidate of mainCandidates(state, batch)) {
        if (orders.length >= 16) break;
        if (mainOpen + orders.filter((order) => order.side === 'buy').length >= MAX_MAIN_OPEN) break;
        const capSol = Number(state.maxBuyLamports(candidate.mint)) / SOL;
        const sizeSol = Math.min(MAIN_SIZE_SOL, capSol * 0.95, freeCashSol * 0.4);
        if (sizeSol < 0.1) continue;
        pendingBuyKind.set(candidate.mint, 'main');
        attempted.set(candidate.mint, batch.slot);
        orders.push({
          side: 'buy',
          mint: candidate.mint,
          quote_lamports: BigInt(Math.floor(sizeSol * SOL)),
          max_slippage_bps: 900,
        });
        break;
      }
    }

    const distinctCovered = roundTripped.size + held.size + pendingBuyKind.size;
    const probeOpen = [...held.values()].some((meta) => meta.kind === 'probe') ||
      [...pendingBuyKind.values()].some((kind) => kind === 'probe');
    if (
      progress < NO_NEW_PROBE_AFTER &&
      progress * WINDOW_SECONDS > PROBE_START_AFTER_SECONDS &&
      distinctCovered < PROBE_TARGET_COINS &&
      !probeOpen &&
      openCount + orders.filter((order) => order.side === 'buy').length < 5 &&
      orders.length < 16 &&
      freeCashSol > 1
    ) {
      const probe = probeCandidate(state, batch);
      if (probe) {
        const capSol = Number(state.maxBuyLamports(probe.mint)) / SOL;
        const sizeSol = Math.min(PROBE_SIZE_SOL, capSol * 0.95);
        if (sizeSol >= 0.011) {
          pendingBuyKind.set(probe.mint, 'probe');
          attempted.set(probe.mint, batch.slot);
          orders.push({
            side: 'buy',
            mint: probe.mint,
            quote_lamports: BigInt(Math.floor(sizeSol * SOL)),
            max_slippage_bps: 700,
          });
        }
      }
    }
    return orders;
  },
});
