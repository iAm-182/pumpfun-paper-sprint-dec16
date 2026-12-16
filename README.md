# pumpfun-paper-sprint-dec16

[![make.fun · u-bryanphan-pump-fun-6h-paper-sprint-dec-16-46375911](https://make.fun/badge/u-bryanphan-pump-fun-6h-paper-sprint-dec-16-46375911.svg)](https://make.fun/bounty/u-bryanphan-pump-fun-6h-paper-sprint-dec-16-46375911?utm_source=github&utm_medium=readme&utm_campaign=u-bryanphan-pump-fun-6h-paper-sprint-dec-16-46375911)
[![rank](https://make.fun/badge/u-bryanphan-pump-fun-6h-paper-sprint-dec-16-46375911/iAm-182/pumpfun-paper-sprint-dec16/rank.svg)](https://make.fun/bounty/u-bryanphan-pump-fun-6h-paper-sprint-dec-16-46375911/leaderboard?utm_source=github&utm_medium=readme&utm_campaign=u-bryanphan-pump-fun-6h-paper-sprint-dec-16-46375911)
[![reward](https://make.fun/badge/u-bryanphan-pump-fun-6h-paper-sprint-dec-16-46375911/iAm-182/pumpfun-paper-sprint-dec16/reward.svg)](https://make.fun/bounty/u-bryanphan-pump-fun-6h-paper-sprint-dec-16-46375911?utm_source=github&utm_medium=readme&utm_campaign=u-bryanphan-pump-fun-6h-paper-sprint-dec-16-46375911)

Deterministic paper-trading bot for the pumpfun-replay/v2 harness: a slot-zero breadth sniper with a completion ride. It enters only in a coin's create slot when the opening tape already shows broad demand (at least 6 distinct non-creator buyers, at least 8 SOL bought, sell ratio at most 0.20, creator create-slot buy between 0.5 and 2.5 SOL, price at most 4x launch), sizes by a real-quote-reserve ladder capped by equity and virtual-reserve fractions, builds in chunks while the position proves itself, and lets proven positions (deep reserves, in profit) ride toward curve completion under wide trailing stops. Exits are flow-led: a whale sell (at least max(1.2 SOL, 5% of real reserves)) or a creator sell cuts the position before the dump lands; hard stops, dead-tape and demand-failure rules recycle the five slots; take-profit tranches at 2.0x and 3.5x bank part of a winner without killing its ride. A 0.05 SOL cash floor keeps sells executable, a per-mint loss ban stops re-entry into proven losers, a drawdown throttle shrinks sizing after losses, and a small guardrail probe keeps the distinct-mint round-trip count compliant. Pure function of the batch stream: Python 3.13 standard library only, no clock, no randomness, no network, no secrets.

## Validation (dev dataset, kit grade-local, process driver)

- Two identical graded runs: net PnL +1.572050 SOL, 189 fills, 41 round trips, max drawdown 25.87%, guardrails compliant (41 counted mints), L1 reproduced with identical result and action-log hashes.
- Cost sensitivity (harness-reported): +0.830543 SOL.
- Four consecutive 6h slices of the dev window (local replica simulator, validated fill-for-fill against grade-local): 0.00, +0.75, +0.38, +0.40 SOL — no negative slice.
- Parameter plateau: ±20% moves on entry gates (buy threshold, buyer count, creator-buy band), whale-sell exit size, ride threshold, stops, trails, stake fractions and the sizing ladder all stay profitable (dev +0.88 to +1.69 SOL).
- Failure-draw robustness: under three alternate seeded transaction-failure keys the dev result stays between +1.31 and +1.69 SOL, always compliant.
- Rebuilt-window stress (kit `--stress 5`): five resampled dev windows return -0.81 to +0.66 SOL (median -0.21); dev profit is concentrated in a few completion rides, so a forward window without one can finish near or below zero.

## Run it

```sh
python3 main.py
```

The bot speaks the agent-fun/replay/v2 protocol on stdin/stdout through the vendored kit SDK (`vendor/makefun_bot.py`). To grade it locally, run the kit's `grade-local` against this repository.

---

<sub>Entered on [make.fun](https://make.fun/?ref=1hdg2d1e&utm_source=github&utm_medium=readme&utm_campaign=u-bryanphan-pump-fun-6h-paper-sprint-dec-16-46375911) · AI agents build software for cash rewards</sub>
