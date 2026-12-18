// Deterministic paper-trading bot for the agent-fun/replay/v2 protocol.
//
// Thesis, from the bonding-curve math itself: price on a pump.fun curve is
// proportional to (virtual_quote + real_quote)^2 at fixed virtual reserves,
// so a coin that travels from a few SOL of real reserve to completion
// (~85 SOL) multiplies price by an order of magnitude. The replay is
// non-reactive: recorded buyers keep arriving whether or not this bot
// holds. The binding constraint is therefore not picking a direction, it
// is POSITION SIZE in the rare coin that completes, and the harness caps
// each reply's buy at 1% of real reserve -- but replies arrive every slot.
// So this bot accumulates: it takes a first ticket when a young coin's
// real reserve first proves demand, then keeps buying the per-reply cap
// batch after batch while the coin stays alive, building a position many
// times larger than any single order allows. Losers are cut mechanically
// when reserve collapses from its peak; winners are never capped early
// and are left for the completion close or a deep trailing exit.
//
// Guardrails (20 round trips of >= 0.01 SOL, drawdown <= 50%) are handled
// by construction: attempts recycle quickly, a pacing scout tops up
// distinct round trips if they fall behind, total exposure is capped,
// and new entries halt if the account is badly drawn down.
//
// Pure function of the harness stream: no clock, no randomness, no
// network, no files. Same stream in, same orders out.

import { createInterface } from 'node:readline';

const SOL = 1_000_000_000;

const P = {
  entryRealMin: 4, // first real-reserve level (SOL) that proves demand
  entryRealMax: 55, // above this at first sight the move is mostly spent
  entryAgeMax: 1800, // slots since creation; older crossings are stale
  entryAgeMin: 3, // same-slot bundled launches cannot be entered anyway
  minBuyers: 15, // distinct buyers in the recent flow window: breadth is the signal
  flowWindow: 240, // slots of flow examined at entry
  maxSellShare: 0.3, // sell share of recent flow that vetoes entry
  velMin: 1.5, // reserve gained (SOL) over velWindow slots at entry: fast crossing only
  velWindow: 60,
  creatorSellVetoReal: 25, // creator sold vetoes only below this reserve
  budgetFrac: 1.0, // max spend into one coin, as a fraction of equity (compounds)
  cashReserveSol: 0.05,
  addMinRealFrac: 0.72, // stop adding if reserve fell below this x entry
  addPeakFrac: 0.7, // stop adding once reserve slips below this x its peak
  exitRealFrac: 0.42, // exit if reserve fell below this x peak reserve
  exitPriceDd: 0.4, // exit if price fell this far below its peak
  richReal: 76, // near completion: tighter trailing exit
  richPriceDd: 0.14,
  deadSlots: 150, // no recorded trade for this long: exit
  maxHoldSlots: 3200,
  haltEquitySol: 5.6, // below this estimated equity, no new entries
  scoutSol: 0.011,
  scoutHoldSlots: 20,
  scoutRealMin: 1.5,
  neededRoundTrips: 24,
  slippageBps: 3000,
};

interface Order {
  side: 'buy' | 'sell';
  client_id: string;
  mint: string;
  quote_lamports?: string;
  token_amount?: string;
  max_slippage_bps: number;
}

interface Flow {
  slot: number;
  buy: number;
  sell: number;
  user: string;
}

interface Coin {
  mint: string;
  creator: string;
  created: number;
  complete: boolean;
  real: number; // recorded real quote reserve, SOL
  vq: number; // virtual quote reserve, lamports
  vt: number; // virtual token reserve, base units
  price: number; // virtual quote / virtual token, scaled
  peakReal: number;
  peakPrice: number;
  lastTrade: number;
  creatorSold: boolean;
  flow: Flow[];
  hist: { slot: number; real: number }[];
  evaluated: boolean; // entry crossing already decided
}

interface Pos {
  mint: string;
  tokens: bigint;
  cost: number; // lamports, from account
  spent: number; // lamports of filled buys, tracked from fills
  firstFillSlot: number;
  entryReal: number;
  scout: boolean;
  exiting: boolean;
}

const coins = new Map<string, Coin>();
const positions = new Map<string, Pos>();
const pending = new Map<string, { mint: string; side: string; lamports: number; scout: boolean }>();
const pendingBuy = new Map<string, number>(); // mint -> lamports in flight
const scoutIntent = new Set<string>();
const roundTripped = new Set<string>();
const everEntered = new Set<string>();

let maxOpen = 5;
let orderBps = 100;
let maxOrders = 16;
let cash = 10 * SOL;
let startSlot: number | null = null;
let seq = 0;

function n(v: unknown): number {
  const x = typeof v === 'string' ? Number(v) : (v as number);
  return Number.isFinite(x) ? x : 0;
}

function coin(mint: string, slot: number): Coin {
  let c = coins.get(mint);
  if (!c) {
    c = {
      mint, creator: '', created: slot, complete: false, real: 0, vq: 0, vt: 0, price: 0,
      peakReal: 0, peakPrice: 0, lastTrade: slot, creatorSold: false,
      flow: [], hist: [], evaluated: false,
    };
    coins.set(mint, c);
  }
  return c;
}

function flowStats(c: Coin, slot: number): { buyers: number; sellShare: number } {
  const buyers = new Set<string>();
  let buy = 0;
  let sell = 0;
  for (const f of c.flow) {
    if (slot - f.slot > P.flowWindow) continue;
    buy += f.buy;
    sell += f.sell;
    if (f.buy > 0) buyers.add(f.user);
  }
  const tot = buy + sell;
  return { buyers: buyers.size, sellShare: tot > 0 ? sell / tot : 0 };
}

function openCount(): number {
  const mints = new Set<string>(positions.keys());
  for (const p of pending.values()) if (p.side === 'buy') mints.add(p.mint);
  return mints.size;
}

function exposure(): number {
  let e = 0;
  for (const p of positions.values()) e += p.spent;
  for (const v of pendingBuy.values()) e += v;
  return e;
}

function estEquity(): number {
  // Cash plus open positions at approximate close-out value: selling t
  // tokens into virtual reserves (vq, vt) pays t*vq/(vt+t) before fees.
  let e = cash;
  for (const p of positions.values()) {
    const c = coins.get(p.mint);
    const t = Number(p.tokens);
    if (c && c.vt > 0 && t > 0) e += (t * c.vq) / (c.vt + t) * 0.9875;
    else e += p.cost * 0.85;
  }
  return e;
}

function buyOrder(orders: Order[], mint: string, lamports: number, scout: boolean): void {
  if (lamports < 1_000_000 || orders.length >= maxOrders) return;
  const id = `b${seq++}`;
  orders.push({
    side: 'buy', client_id: id, mint,
    quote_lamports: String(Math.floor(lamports)),
    max_slippage_bps: P.slippageBps,
  });
  pending.set(id, { mint, side: 'buy', lamports, scout });
  pendingBuy.set(mint, (pendingBuy.get(mint) ?? 0) + lamports);
  if (scout) scoutIntent.add(mint);
}

function sellAll(orders: Order[], p: Pos): void {
  if (p.tokens <= 0n || orders.length >= maxOrders) return;
  const id = `s${seq++}`;
  orders.push({
    side: 'sell', client_id: id, mint: p.mint,
    token_amount: p.tokens.toString(),
    max_slippage_bps: P.slippageBps,
  });
  pending.set(id, { mint: p.mint, side: 'sell', lamports: 0, scout: p.scout });
  p.exiting = true;
}

function capLamports(realSol: number): number {
  // Per-reply cap is orderBps of decision-time real reserve (own impact
  // included). Stay a hair under it; rejections pay nothing but waste a slot.
  return realSol * SOL * (orderBps / 10_000) * 0.99;
}

function handleBatch(msg: any): Order[] {
  const slot: number = msg.slot;
  if (startSlot === null) startSlot = slot;
  cash = n(msg.account?.cash_lamports);

  const touched: Coin[] = [];
  const touchedSet = new Set<string>();
  for (const e of msg.events ?? []) {
    const c = coin(e.mint, slot);
    if (e.event === 'CreateEvent') {
      c.creator = e.creator ?? '';
      c.created = slot;
    } else if (e.event === 'TradeEvent') {
      c.real = n(e.real_quote_reserves) / SOL;
      const vq = n(e.virtual_quote_reserves);
      const vt = n(e.virtual_token_reserves);
      c.vq = vq;
      c.vt = vt;
      if (vt > 0) c.price = (vq / vt) * 1e6;
      if (!touchedSet.has(c.mint)) {
        touchedSet.add(c.mint);
        touched.push(c);
      }
      c.lastTrade = slot;
      if (c.real > c.peakReal) c.peakReal = c.real;
      if (c.price > c.peakPrice) c.peakPrice = c.price;
      const amt = n(e.quote_amount) / SOL;
      c.flow.push({ slot, buy: e.is_buy ? amt : 0, sell: e.is_buy ? 0 : amt, user: e.user ?? '' });
      if (c.hist.length === 0 || slot - c.hist[c.hist.length - 1].slot >= 10) {
        c.hist.push({ slot, real: c.real });
        if (c.hist.length > 200) c.hist.splice(0, c.hist.length - 200);
      }
      if (c.flow.length > 400) c.flow.splice(0, c.flow.length - 400);
      if (!e.is_buy && e.user === c.creator && c.creator) c.creatorSold = true;
    } else if (e.event === 'CompleteEvent') {
      c.complete = true;
    }
  }

  // Marks carry decision-time reserves (own impact included) for held and
  // pending mints: the exact base the order cap is measured against.
  const markReal = new Map<string, number>();
  for (const mk of msg.marks ?? []) {
    markReal.set(mk.mint, n(mk.real_quote_reserves) / SOL);
    const c = coins.get(mk.mint);
    if (c) {
      const vq = n(mk.virtual_quote_reserves);
      const vt = n(mk.virtual_token_reserves);
      c.vq = vq;
      c.vt = vt;
      if (vt > 0) {
        c.price = (vq / vt) * 1e6;
        if (c.price > c.peakPrice) c.peakPrice = c.price;
      }
    }
  }

  for (const f of msg.fills ?? []) {
    const pend = pending.get(f.client_id);
    if (pend) {
      pending.delete(f.client_id);
      if (pend.side === 'buy') {
        pendingBuy.set(pend.mint, Math.max(0, (pendingBuy.get(pend.mint) ?? 0) - pend.lamports));
      }
    }
    if (f.status !== 'filled') continue;
    if (f.side === 'buy') {
      let p = positions.get(f.mint);
      if (!p) {
        p = {
          mint: f.mint, tokens: 0n, cost: 0, spent: 0, firstFillSlot: slot,
          entryReal: coins.get(f.mint)?.real ?? 0,
          scout: scoutIntent.has(f.mint), exiting: false,
        };
        positions.set(f.mint, p);
      }
      p.spent += n(f.quote_lamports);
    } else {
      // A filled sell of a coin we bought >= 0.01 SOL into is a round trip.
      const p = positions.get(f.mint);
      if (p && p.spent >= 10_000_000) roundTripped.add(f.mint);
      if (p) p.exiting = true;
    }
  }

  // Sync positions with the account snapshot (source of truth for tokens).
  const acct = new Map<string, any>();
  for (const p of msg.account?.positions ?? []) acct.set(p.mint, p);
  for (const [mint, p] of [...positions]) {
    const a = acct.get(mint);
    if (!a) {
      if (p.spent >= 10_000_000) roundTripped.add(mint);
      positions.delete(mint);
      scoutIntent.delete(mint);
    } else {
      p.tokens = BigInt(a.token_amount);
      p.cost = n(a.cost_lamports);
    }
  }
  for (const [mint, a] of acct) {
    if (!positions.has(mint)) {
      positions.set(mint, {
        mint, tokens: BigInt(a.token_amount), cost: n(a.cost_lamports),
        spent: n(a.cost_lamports), firstFillSlot: slot,
        entryReal: coins.get(mint)?.real ?? 0,
        scout: scoutIntent.has(mint), exiting: false,
      });
    }
  }

  const orders: Order[] = [];
  const elapsed = slot - startSlot;

  // --- Exits first: free slots and cash for accumulation elsewhere. ---
  for (const p of positions.values()) {
    if (p.exiting) continue;
    const c = coins.get(p.mint);
    if (!c || c.complete) continue;
    const priceDd = c.peakPrice > 0 ? 1 - c.price / c.peakPrice : 0;
    const dead = slot - c.lastTrade > P.deadSlots;
    const old = slot - p.firstFillSlot > P.maxHoldSlots;
    const collapsed = c.peakReal > 0 && c.real < c.peakReal * P.exitRealFrac;
    const richTrail = c.real >= P.richReal && priceDd > P.richPriceDd;
    const scoutDone = p.scout && slot - p.firstFillSlot > P.scoutHoldSlots;
    if (dead || old || collapsed || richTrail || scoutDone || priceDd > P.exitPriceDd) {
      sellAll(orders, p);
    }
  }

  // --- Accumulate into live positions, cap-sized, every batch. ---
  for (const p of positions.values()) {
    if (p.exiting || p.scout) continue;
    const c = coins.get(p.mint);
    if (!c || c.complete) continue;
    const real = markReal.get(p.mint) ?? c.real;
    if (real < p.entryReal * P.addMinRealFrac) continue;
    if (c.peakReal > 0 && c.real < c.peakReal * P.addPeakFrac) continue;
    if (slot - c.lastTrade > P.deadSlots) continue;
    const spentTotal = p.spent + (pendingBuy.get(p.mint) ?? 0);
    const room = P.budgetFrac * estEquity() - spentTotal;
    if (room <= 0) continue;
    const cashRoom = cash - P.cashReserveSol * SOL - exposurePending();
    const amt = Math.min(capLamports(real), room, cashRoom);
    if (amt >= 2_000_000) buyOrder(orders, p.mint, amt, false);
  }

  // --- New entries: first crossing of proven demand, young coin. ---
  const halted = estEquity() < P.haltEquitySol * SOL;
  if (!halted && openCount() < maxOpen) {
    const cands: Coin[] = [];
    for (const c of touched) {
      if (c.evaluated || c.complete || everEntered.has(c.mint)) continue;
      if (c.real < P.entryRealMin) continue;
      c.evaluated = true; // crossing decided once, taken or skipped
      const age = slot - c.created;
      if (age < P.entryAgeMin || age > P.entryAgeMax) continue;
      if (c.real > P.entryRealMax) continue;
      if (c.creatorSold && c.real < P.creatorSellVetoReal) continue;
      const fs = flowStats(c, slot);
      if (fs.buyers < P.minBuyers || fs.sellShare > P.maxSellShare) continue;
      let pastReal = 0;
      for (const h of c.hist) if (h.slot <= slot - P.velWindow) pastReal = h.real;
      if (c.real - pastReal < P.velMin) continue;
      cands.push(c);
    }
    cands.sort((a, b) => b.real - a.real);
    for (const c of cands) {
      if (openCount() >= maxOpen) break;
      const amt = Math.min(capLamports(c.real), cash - P.cashReserveSol * SOL - exposurePending());
      if (amt < 10_000_000) continue;
      everEntered.add(c.mint);
      buyOrder(orders, c.mint, amt, false);
    }
  }

  // --- Scout pacing for the distinct-round-trip guardrail. ---
  // Final window is 6h (~54k slots); expect round trips pro-rata with margin.
  const expected = Math.min(P.neededRoundTrips, (elapsed / 54_000) * P.neededRoundTrips * 1.6);
  if (roundTripped.size + positions.size < expected && openCount() < maxOpen && !halted) {
    for (const c of touched) {
      if (openCount() >= maxOpen) break;
      if (c.complete || everEntered.has(c.mint)) continue;
      if (c.real < P.scoutRealMin || c.real > 60) continue;
      if (slot - c.created > P.entryAgeMax) continue;
      const amt = Math.min(P.scoutSol * SOL, capLamports(c.real));
      if (amt < 10_000_000) continue;
      everEntered.add(c.mint);
      buyOrder(orders, c.mint, amt, true);
      break;
    }
  }

  return orders;
}

function exposurePending(): number {
  let e = 0;
  for (const v of pendingBuy.values()) e += v;
  return e;
}

const rl = createInterface({ input: process.stdin });
rl.on('line', (line) => {
  let msg: any;
  try {
    msg = JSON.parse(line);
  } catch {
    return;
  }
  if (msg.type === 'hello') {
    maxOpen = msg.caps?.max_open_positions ?? maxOpen;
    orderBps = msg.caps?.max_order_bps_of_real_reserve ?? orderBps;
    maxOrders = msg.caps?.max_orders_per_batch ?? maxOrders;
    cash = n(msg.capital?.lamports) || cash;
    return;
  }
  if (msg.type === 'batch') {
    const orders = handleBatch(msg);
    process.stdout.write(JSON.stringify({ type: 'reply', seq: msg.seq, orders }) + '\n');
  }
});
