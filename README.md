# Pump.fun 6H Paper Sprint bot — cap-accumulator

![make.fun bounty](https://make.fun/badge/u-bryanphan-pump-fun-6h-paper-sprint-dec-17-87d6f123.svg)
![rank](https://make.fun/badge/u-bryanphan-pump-fun-6h-paper-sprint-dec-17-87d6f123/Tienne0809/pump-accumulator-dec17/rank.svg)
![reward](https://make.fun/badge/u-bryanphan-pump-fun-6h-paper-sprint-dec-17-87d6f123/Tienne0809/pump-accumulator-dec17/reward.svg)

Entry for the make.fun bounty
[Pump.fun 6H Paper Sprint (Dec 17): Free Entry, Top 10 Paid](https://make.fun/bounty/u-bryanphan-pump-fun-6h-paper-sprint-dec-17-87d6f123),
scored by net PnL on a forward six-hour pump.fun replay
(`pumpfun-forward-6h`, harness `pumpfun-replay/v2`). Paper money only.

## Strategy

On a bonding curve, price is proportional to
`(virtual_quote + real_quote)^2`, so a coin that travels from a few SOL of
real reserve to completion (~85 SOL) multiplies its price by roughly an
order of magnitude. The replay is non-reactive — recorded buyers keep
arriving whether or not this bot holds — so the binding constraint is
position size in the rare coin that completes. The harness caps each
reply's buy at 1% of real reserve, but replies arrive every slot.

- **First ticket on proven, fast demand.** A young coin whose real reserve
  first reaches a few SOL, with several distinct recent buyers, flow not
  dominated by sellers, no early creator dump, and a fast reserve build
  over the preceding minute, gets a cap-sized buy. Slow crossings are
  skipped: breadth without momentum has not paid.
- **Accumulate every batch, through shallow dips.** While the coin stays
  alive, the bot keeps buying the per-reply cap slot after slot up to a
  per-coin budget of roughly the whole account equity, and keeps adding
  while reserve holds at least 70% of its peak, building a position far
  larger than any single order permits.
- **Cut losers, never cap winners.** Reserve collapse from peak, a deep
  price drawdown, a dead coin, or an over-long hold exits the whole
  position. Near completion the trailing exit tightens. There is no
  fixed take-profit; a completing coin is left to the completion close.
- **Guardrails by construction.** Attempts recycle quickly, a pacing
  scout tops up distinct round trips if they fall behind the 20-coin
  minimum, total exposure is capped, and new entries halt if the
  account is badly drawn down (50% drawdown limit).

## Running

`main.ts` speaks the `agent-fun/replay/v2` protocol: newline-delimited
JSON on stdin (`hello`, `batch`, `done`), one `reply` per batch on
stdout. It runs on Node 22.18+ with nothing to install:

```
node main.ts
```

The bot is a pure function of the harness stream: no clock, no
randomness, no network, no files, no secrets. The same stream always
produces the same orders, which the harness requires (two executions
must match byte for byte).

## Layout

- `main.ts` — the whole bot, self-contained.
- `.makefun/owner.json` — wallet claim file for the entry.
- `LICENSE` — MIT.
