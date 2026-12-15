# clusdt — Codebase Brief (for external review)

> Hand this file to a reviewer/LLM. It is self-contained: architecture, invariants,
> numbers, failure history and the specific questions where review would help.

---

## 1. What it is

A Telegram alert bot for a paid Chinese-language trading channel. It watches **8 Binance USDT-M
perpetuals**, detects deterministic order-flow/technical setups from live trades, ships a
card with entry / stop / 3 take-profits, and separately broadcasts high-impact news, CFTC
weekly positioning and Binance announcements.

- **Runtime**: Render free Web Service (`uvicorn main:app`), 0.1 vCPU, ephemeral disk,
  **shared egress IP** (frequent Binance 418 bans that are partly other tenants' doing).
- **Language**: Python 3.12, ~7.0k LOC across 21 modules (4 of them offline validation harnesses).
- **No database.** State = JSON files (some committed to git as bootstrap seeds).
- **All subscriber-facing text is Simplified Chinese**; formatters are written in Traditional
  and converted once at the Telegram send boundary.

---

## 2. Hard architectural rules (do not break)

1. **Zero LLM in the trading path.** Every level, stop, target, grade and size is deterministic
   and reproducible. LLMs are used *only* for: news importance scoring, translation fallback,
   and (historical) equity narrative — never for prices or direction.
2. **Binance USDT-M public REST + WebSocket is the only market data source.** yfinance removed.
3. One `OrderflowEngine` per symbol (currently 8), sharing one process-wide `RestGate`
   circuit breaker, one `AlertBudget`, and one `ContextHealer` queue.
4. **Context is mandatory** (`ORDERFLOW_REQUIRE_CONTEXT=1`): a signal with missing/stale
   context is dropped, never emitted with a blank grade.
5. Every signal must be **fillable**: the entry zone must bracket the current price
   (≤0.25×ATR away), or it is dropped (`suppressed_entry`).

---

## 3. Runtime topology

```
uvicorn main:app
├── FastAPI:  GET /           GET /health      GET /status
├── lifespan → 8 × asyncio task  (one per symbol)
│      each:  wss://fstream.binance.com/ws/{symbol}@trade
│              → parse_trade → process_trade → candidate → _finalize → _dispatch
│              → Telegram (own TelegramDispatcher instance)
└── background thread (started once, every LOOP_INTERVAL_SECONDS=300)
       run_news_cycle → run_binance_news_cycle → run_cftc_cycle
       (own TelegramDispatcher instance + StateStore data/state.json)
```

Shared singletons: `RestGate` (circuit breaker), `AlertBudget` (20 alerts/hour),
`CONTEXT_HEALER` (single-flight repair queue, one symbol per 8s).

Heartbeat log every 5 min: WS x/8, cumulative trades, cumulative signals, REST block
remaining, missing-baseline list, stale-seed warning. **Logs ERROR if all engines lack a baseline.**

`/status` returns: engines, ws_connected, missing_baseline, stale_seed_count,
stale_seed_days, trades_total, signals_total, rest_blocked_sec, healing_*,
plus per-symbol price/atr/snapshot_age/context_age/vwap/vwap_sigma/vwap_upper/vwap_lower/
vwap_trend/seed_age_days/min_grade_effective/signals.

---

## 4. Module map (LOC)

| File | LOC | Responsibility |
|---|---|---|
| `binance_orderflow.py` | 2215 | Core engine: WS ingestion, 5 signal kinds, grading gate, ATR/σ levels, alert formatting, `RestGate`, `ContextHealer`, `AlertBudget`, baseline disk cache + seed bootstrap, CLIs |
| `main.py` | 377 | CLI + FastAPI app, lifespan, background worker loop, `/status` aggregation |
| `news_pipeline.py` | 650 | News fetch/dedupe/20-min window, source whitelist gate, trafilatura scrape, translation chain, 3-line card |
| `backtest.py` | 629 | VWAP σ strategy backtester with bias controls, walk-forward, sensitivity grid |
| `market_context.py` | 430 | Multi-timeframe context: ADX/±DI/ATR/CVD per 1h/4h/1d, OI 15m, funding, `grade_signal()` |
| `news_sources.py` | 387 | Finnhub / Al Jazeera RSS / Marketaux fetchers, timestamp parsing, `SOURCE_WHITELIST` |
| `cftc_data.py` | 351 | CFTC weekly Managed Money (Socrata `72hh-3qpy`), WTI/Brent |
| `signal_ledger.py` | 340 | Records every dispatched card to `signals_ledger.json`; verifies outcomes against post-send 4H klines |
| `config.py` | 278 | Env-driven frozen dataclass of all settings |
| `news_importance.py` | 204 | DeepSeek JSON scoring 0–10 + category + affected symbols |
| `binance_news.py` | 172 | Binance CMS announcements |
| `analyse_symbol.py` | 145 | One-symbol structural dump for manual "hold/wait/exit?" questions |
| `telegram_client.py` | 141 | Markdown→HTML, chunking (4000 chars), 429 back-off, **Simplified conversion boundary** |
| `health.py` | 136 | Connectivity check for all feeds |
| `llm_translate.py` | 101 | DeepSeek batch translator (JSON `{"lines": [...]}`), zh-CN |
| `zh_text.py` | 57 | OpenCC t2s + mainland vocabulary map, applied in `send_alert` |
| `state.py` | 60 | `data/state.json` sections (seen / filtered / translations / flags) |
| `telegram_dispatcher.py` | 87 | Throttled subclass of `TelegramClient` |
| `pipeline.py` | 25 | `run_full_cycle` = news + binance_news + cftc |
| `check_vwap.py`, `check_news_card.py` | 101/72 | Offline render/validation harnesses |

Committed bootstrap data: `baseline_seed.json` (24h range + 4h ATR + context for every symbol),
`context_seed.json`, `signals_ledger.json`.

---

## 5. Signal engine — the important part

### 5.1 Symbol set (8, liquid only)

`BTCUSDT, ETHUSDT, SOLUSDT, XRPUSDT, BNBUSDT, XAUUSDT, XAGUSDT, CLUSDT`

Cut from 23 on 2026-11-11: only contracts above ~$600M/24h quote volume. Retired list kept in
`config.RETIRED_SYMBOLS`; `BINANCE_SYMBOLS` overrides.

### 5.2 Auto-calibrated flow thresholds (per symbol, from 24h quote volume)

```
flow_60s   = quote_volume_24h / 86400 * 60
window_usd = clamp(4.5 * flow_60s, $250k, $12M)      # 60s same-side flow trigger
block_usd  = 0.25 * window_usd                       # single-trade trigger
momentum_usd    = 2.8  * window_usd                  # 300s
absorption_usd  = 3.3  * window_usd                  # 300s
divergence_usd  = 10.0 * window_usd                  # 900s
```

### 5.3 The 5 signal kinds

| Kind | Window | Trigger | Direction rule |
|---|---|---|---|
| `sweep` | 60s | single trade ≥ block **or** same-side flow ≥ window, **and** price within 0.3% of 24h high/low | taker side |
| `momentum` | 300s | delta ≥ momentum, one side ≥ 70% share, price makes new 24h high/low, not extended >0.55×ATR beyond | breakout |
| `absorption` | 300s | total ≥ absorption, 300s move ≤ 0.08%, sitting at a level without breaking it | fade |
| `divergence` | 900s | net delta ≥ divergence against the 900s price direction, within 0.6% or 0.5×ATR of a 24h extreme | fade |
| `vwap` | 4H bars | price within 0.35σ of the 20-bar VWAP **2.8σ** band, aligned with 4H SMA200 | mean-reversion **limit order** |

### 5.4 Levels and exits

- **ATR** = Wilder ATR(14) on **4h** klines.
- Entry zone **must bracket the current price** (max 0.25×ATR each side); momentum −0.20/+0.05×ATR,
  others −0.15/+0.10×ATR, extended to include the key level when within 0.25×ATR.
- Stop = 1.6×ATR, and always ≥0.30×ATR outside the entry zone.
- 3-tier exits: TP1 1.2×ATR (close 50%, SL→breakeven), TP2 2.4×ATR (close 30%), TP3 4.0×ATR (20% runner).
- **Asset-class distance floors** widen rather than mute: metals TP1/SL 0.55%/0.65%,
  majors 0.85%/1.00%, alts 1.20%/1.40% of price.
- `vwap` kind is different: entry = the σ band (limit), stop = 1.0σ (or the asset-class floor),
  TP1 = VWAP mean, TP2 = mean +1σ, TP3 = opposite band; validity = current 4H bar; time stop 12×4H bars.

### 5.5 Quality gates (in `_finalize`, in order)

1. tick/price sanity (>25% deviation rejected)
2. context present and fresh (`require_context`, max age 2700s; 86400s during a REST ban —
   but see §8 known issue: currently still blocks)
3. per-direction cooldown 7200s
4. global minimum gap 2700s between any alerts
5. same-direction price must have moved ≥2.5% **or** ≥1.5×ATR since last alert
6. `grade_signal()` → grade A/B/C; require ≥ `min_grade` (B), **or A when the seed is stale (>7d)**
7. global AlertBudget 20/hour
8. entry-zone bracket check → drop if the level is unreachable (`suppressed_entry`)
9. TP1 distance sanity: reject if < asset floor or > 8–12%

### 5.6 Grading (`market_context.grade_signal`)

Starts at 55; ±12 for 1h/4h trend alignment; ±10 CVD alignment; +10/+5 OI matrix; −10 funding
crowding; kind bonus; +5 ADX≥25, −20 ADX<18; −10 if context >20 min old, −15 if >6h.
→ **A ≥ 82, B ≥ 70**. Hard veto (cap C) if 1d+4h both oppose, or CVD opposes momentum/sweep.

### 5.7 Card

Institutional-style card, e.g.:
```
🏆 A+ 機構級｜🟢 BTC VWAP σ 回歸
━━━━━━━━━━━━━━━━━━
💵 現價 $73,890.1
📌 限價掛單 $71,200.0（距現價 -3.64%｜待回調至 σ 帶）
🎯 成交區 …（σ $1,120.0｜VWAP 均值 $72,900.0）
🛑 止損 …（-2.2%｜1.00×σ）
🥇 TP1 …（+2.4%｜1.60R） → 減 50%、止損移保本
🥈 TP2 …  🥉 TP3 …
📊 微觀結構與主力依據：
• 均值結構：現價偏離成交量加權均價 -2.31σ｜σ 帶寬 1.80%
• 關鍵結構：VWAP $72,900 之 2.8σ 下軌 $71,200
• 趨勢對齊：4H 趨勢均線方向 向上｜評分 89/100
⏱ 執行紀律：掛單有效期至下一根 4H K 收盤…
━━━━━━━━━━━━━━━━━━
```
Non-VWAP kinds instead show 主力資金 / 週期共振 and a 60-minute validity note.
**Every message is converted to Simplified Chinese in `TelegramClient.send_alert`.**

---

## 6. News pipeline (separate channel, unseen by trading)

- Sources: Finnhub general, Al Jazeera RSS, Marketaux (30-min throttle), Google News feeds.
- **Source whitelist — only 4 outlets ship**: 路透 / 彭博 / 华尔街日报 / 半岛电视台.
  Matched on `source` string **or** URL domain; applied in `collect_fresh()` **before** dedupe
  and before any article download.
- Cost order (cheap→expensive) in `run_news_cycle`:
  1. parse feed timestamp; outside 20-min window → drop, **zero network calls**
  2. no timestamp → drop (`NEWS_VERIFIABLE_TS_ONLY`)
  3. `headline_prefilter()` — free keyword gate (drops "price prediction / how to / top 10 …")
  4. `score_news()` on **title + feed summary only** (`NEWS_SCORE_BEFORE_BODY`), threshold 6/10
  5. scrape article body **only for passing items**, capped at 6/cycle
  6. translate last, only the item actually being pushed
- Translation chain: Google (deep-translator) → DeepSeek batch → MyMemory; 800-entry persistent cache.
- **Card is 3 lines**: `（來源）N 分钟前` + blank + one paragraph (headline, plus at most one
  extra sentence if it fits within `CONTENT_MAX_CHARS=64`). No score, no URL line —
  the outlet name is a Markdown link so it stays tappable.

---

## 7. Signal ledger

`signal_ledger.py` writes every successfully dispatched card to `signals_ledger.json`
(committed, survives Render's ephemeral disk). `python main.py --verify-signals` replays each
entry against post-send 4H klines → `tp1 / tp2 / tp3 / sl / expired / partial` with tiered-exit
R accounting (50/30/20). Conservative: same-bar stop beats target; an unfilled limit is
`expired` and excluded from win rate.

**Nothing yet consumes this** — there is no win-rate report pushed to the channel, and no
"TP1 hit" follow-up message.

---

## 8. Reliability design and failure history (hard-won)

- **Binance WS quirk**: `@aggTrade`, `@ticker`, `@kline_*`, `@miniTicker`, `!ticker@arr`,
  `@markPrice` are all **silent** on this endpoint. Only `@trade` and `@bookTicker` deliver.
  Never reintroduce ticker/kline streams for baselines.
- `@trade` sometimes emits placeholder `{"p":"0","q":"0","X":"NA","st":1}` → dropped at parse.
- **418/429**: `RestGate` is process-wide; `parse_ban_seconds()` reads `banned until <epoch ms>`;
  all engines go silent until expiry; retries jittered. Throttle keys off *attempt* time.
- **Ephemeral disk + bans** = the engine must bootstrap from committed seeds
  (`baseline_seed.json`, `context_seed.json`). Seed ATR/context valid 30 days; >7 days
  escalates `min_grade` to **A**; >3 days logs a warning.
- **2026-11-11 outage (both silent)**: (a) seed was 10 days old vs a 7-day limit → all symbols
  rejected → `process_trade` early-returns → zero signals while WS still looked alive;
  (b) `_load_baseline()` broke on the first dict found, so a stale disk cache shadowed a fresh
  seed → `atr=None`. Fixes: 30-day seed validity, A-grade escalation, fall-through loop,
  ERROR heartbeat when all blind, `seed_age_days` / `min_grade_effective` in `/status`.
- **Runtime REST ban interaction**: `_context_allowed_age()` extends context tolerance to
  86400s during a ban. `fetch_market_context` degrades OI/funding to cache when
  `include_flow=False` (1h TTL) to reduce 418 risk.
- **Deploy hygiene**: every push restarts Render → re-opens all WS + REST refreshes + wipes `data/`.
- Known bias controls required when backtesting (`backtest.py`): indicators for bar *i* may only
  use bars ≤ *i−1*; a limit fill may be stopped out on the **entry bar**; fees 0.10% round trip;
  asset-class stop floor applied.

### VWAP backtest result (23 symbols, ~750 days, walk-forward)

| Variant | Trades | Win% | Avg R | PF | In-sample | Out-of-sample |
|---|---|---|---|---|---|---|
| touch band, enter on close | 186 | 30.1 | −0.27 | 0.65 | −0.16 | −0.27 |
| limit fill at band only | 1083 | 39.3 | +0.18 | 1.27 | +0.24 | +0.12 |
| **σ2.8 + SMA200 + limit fill** | 275 | 47.6 | **+0.36** | **1.63** | +0.34 | **+0.40** |
| same, low-volatility filter off | 958 | 46.1 | +0.39 | 1.68 | +0.37 | +0.44 |

Finding: low-volatility regime filtering adds nothing; the edge is trend alignment + deep
deviation + passive fill. All 27 grid points with σ ≥ 2.5 were positive out-of-sample.

---

## 9. Current configuration snapshot

```
symbols            BTC ETH SOL XRP BNB XAU XAG CL   (8)
kline interval     4h          ATR period 14
SL                 1.6×ATR     TP1 1.2×  TP2 2.4×  TP3 4.0×ATR
floors (TP1/SL %)  metals .55/.65  majors .85/1.00  alts 1.20/1.40
cooldown           7200s        global min gap 2700s
same-dir move      ≥2.5% or ≥1.5×ATR
VWAP               window 20, entry 2.8σ, stop 1.0σ, SMA200, approach 0.35σ
require_context    true        context max age 2700s (86400s during ban)
snapshot max age   10800s      TA refresh 1800s
max alerts/hour    20          min grade B (A if seed stale >7d)
news               min importance 6, max age 20min, scrape ≤6/cycle,
                   prefilter on, score-before-body on
translate target   zh-CN
CFTC check         1800s
```

---

## 10. Current live status (2026-12-15, for context)

```
engines=8  ws=8  trades_total=34,308,403  signals_total=0
missing_baseline=0   stale_seed_count=0   rest_blocked_sec=6392
stale_context=8      context_age = 123,214s – 214,295s  (34–59 h)
per symbol: seed_age=0.0d  min_grade=B  signals=0
```

The process has been up for days (34M trades), baselines are healthy, WS is healthy —
but **context is 34–59 h stale**, so `require_context` drops every candidate. This is the
same class of silent failure as the 2026-11-11 outage, just through the context path rather
than the baseline path. Any resilience redesign must treat "no context" as a first-class
degradation case, not an absolute veto.

---

## 11. Where review would help most

1. **Context starvation is the current live failure.** `/status` shows `stale_ctx=8`,
   context ages 34–59 hours, `signals=0`, REST blocked ~1.8h. `require_context` plus
   `_context_allowed_age()` (86 400s during a ban) still blocks every signal when a ban
   outlasts that. Is there a better degradation ladder than "block everything"?
2. **Why are 418 bans so persistent?** 8 symbols × (context refresh = 4 klines + OI +
   premiumIndex every 30–50 min) + baseline refresh. Is the REST model still too chatty, and
   is there a way to derive context purely from WS (the engine already keeps 60 one-minute
   bars for a live 1h frame)?
3. **Entry-zone realism.** Subscribers report "抓不住容易反转" (can't get filled, reverses).
   Flow-based signals use a price±0.15×ATR zone; is a passive/limit model for all kinds
   better (as the VWAP result suggests)?
4. **Only `vwap` is backtested.** The other 4 kinds need tick data to replay; there is no
   harness for them. How would you validate them (approximate from kline taker-buy, or record
   live ticks to a ring buffer)?
5. **No closed loop.** The ledger records outcomes but nothing computes a periodic win-rate
   report or posts "TP1 hit" updates. What is the minimal reliable feedback loop?
6. **State durability.** All state is JSON on ephemeral disk; only seeds + ledger are in git.
   Is there a cheap external store (Render disk? free Redis? Telegram pinned message?) worth using?
7. **Signal multiplicity / concurrency.** One `_last_alert_at` and per-direction cooldown are
   per-engine; the global gap is 2700s across all symbols. With 8 symbols, is the budget/gap
   model still right?
8. **Test coverage.** There is no automated test suite; validation is three offline harnesses
   (`check_vwap.py`, `check_news_card.py`, `backtest.py`) plus `--health` / `--ws-test`.

---

## 12. Review asks (explicit)

- Identify correctness bugs, race conditions or crash paths in the hot loop
  (`process_trade` → `_build_candidates` → `_finalize` → `_dispatch`).
- Critique the threshold model (auto-calibration, asset-class floors, grading weights).
- Propose a concrete design to survive long REST bans without going silent.
- Suggest a backtest/validation plan for the 4 flow-based signal kinds.
- Flag any security/secrets/abuse risk in the Telegram command surface.

---

## 13. How to run / verify

```bash
python main.py --health          # connectivity check for Telegram, Binance, feeds
python main.py --ws-test 25      # 25s live order-flow statistics per symbol
python main.py --orderflow       # snapshot of current price/ATR/calibrated thresholds
python main.py --dump-baseline   # regenerate baseline_seed.json + context_seed.json
python main.py --verify-signals  # replay signal ledger against post-send 4H klines
python backtest.py --pages 3 --grid         # VWAP σ strategy backtest + sensitivity
python backtest.py --pages 3 --variants     # hypothesis comparison with walk-forward
python check_vwap.py BTCUSDT                # render a VWAP card end-to-end (offline)
python check_news_card.py                   # render news cards (before/after zh conversion)
python analyse_symbol.py SOLUSDT            # dump every deterministic reading for a symbol
```

Deployment: `render.yaml` holds the production env; `.env` mirrors it locally.
`git push origin main` triggers the Render deploy.

