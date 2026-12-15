"""幣安 USDT-M 合約即時訂單流引擎（多標的；100% 確定性、零 LLM）。

支援標的（BINANCE_SYMBOLS，逗號分隔）：
    CL 原油（CLUSDT）、BTC、ETH、SOL、XRP、LINK、ENA、XAU 黃金（TRADIFI）、XAG 白銀（TRADIFI）

每個標的獨立運行一個引擎（各自 WS 串流、滾動窗口、冷卻與自動校準門檻）；
所有標的共用一個「全頻道警報預算」（ORDERFLOW_MAX_ALERTS_PER_HOUR）。

唯一權威市場資料源：Binance 公共 REST + WebSocket
====================================================

訊號邏輯（完全規則化，無任何模型／情感／敘事判讀）：

1. 逐筆成交串流 ``<symbol>@trade``：事件含 ``m`` 欄位（買方是否為做市商）。
       ``m = False`` → 主動買（市價掃貨吃單）
       ``m = True``  → 主動賣（市價砸盤吃單）
   ※ 說明：fapi 的 ``@aggTrade`` 串流目前對所有代碼皆無推送（含 ETHUSDT 對照組），
     而 ``@trade`` 逐筆推送且自帶相同語意的 ``m`` 欄位，故採用 ``@trade`` 作為唯一來源，
     不使用任何延遲／第三方行情（已完全移除 yfinance 依賴）。

2. 觸發條件（任一成立即進入位置過濾）：
   a. 單筆吃單名義金額 >= ORDERFLOW_BLOCK_USD（預設 $500,000）
   b. ORDERFLOW_WINDOW_SEC（預設 15）秒滾動窗口內同方向累計 >= ORDERFLOW_WINDOW_USD（預設 $1,000,000）

3. 位置過濾（機構級關鍵位）：
   成交價必須距離 24h 高點或低點 <= ORDERFLOW_SR_PROXIMITY_PCT（預設 0.3%），
   否則視為「中段噪音」直接壓制。

4. 止損／目標：ATR(14)（預設 1h K 線，Wilder EMA 平滑）
      止損 = 進場價 ∓ ORDERFLOW_ATR_MULT × ATR（預設 1.5）
      TP1  = 進場價 ± ORDERFLOW_TP1_ATR_MULT × ATR（預設 2.0）
      TP2  = 進場價 ± ORDERFLOW_TP2_ATR_MULT × ATR（預設 4.0）
   若 TP1 距離 < ORDERFLOW_MIN_TP1_PCT（預設 0.8%）→ 目標太近，跟單者吃不到，直接壓制

5. 額外訊號（可用環境變數分別開關，增加訊號多樣性）：
   a. 動能突破 momentum：60 秒同向 delta >= ORDERFLOW_MOMENTUM_USD 且主動佔比 >= 70%，
      且價格創 24h 新高／新低
   b. 巨量吸收 absorption：60 秒雙向總量 >= ORDERFLOW_ABSORPTION_USD 但價格推不動
      （<= 0.08%）且貼著 24h 高／低（未突破）→ 低點賣壓被接走＝做多；高點買盤被吃掉＝做空
   c. 量價背離 divergence：5 分鐘 delta 與價格方向相反（價漲但淨主動賣 >= $3M＝派發；
      價跌但淨主動買 >= $3M＝吸籌）

工程設計：
- WebSocket 斷線自動重連（指數退避 5s → 10s → 20s → 40s → 60s 上限）
- 24h 高低點與 ATR 每 ORDERFLOW_TA_REFRESH_SEC（預設 300s）以 REST 背景刷新（to_thread）；
  失敗僅指數退避重試（418/429 熔斷），**絕不逐筆重試**；
  磁碟快取（data/baseline 與 baseline_seed.json）讓限流期間仍可運作；
  行情基準超過 ORDERFLOW_SNAPSHOT_MAX_AGE_SEC（預設 10800s）才完全停發
- 每個方向獨立冷卻（預設 900s），外加全域最小警報間隔 ORDERFLOW_MIN_GAP_SEC（預設 1800s）
  與同方向最小價格推移 ORDERFLOW_MIN_MOVE_PCT（預設 0.8%）——三層防刷頻；
  評級預設 ORDERFLOW_MIN_GRADE=B（A/B 才發），技術面不可用時需流量 >= 動能門檻才發
- ``run_forever()`` 為 asyncio 任務，於 FastAPI lifespan 以 ``asyncio.create_task`` 常駐
"""

from __future__ import annotations

import asyncio
import contextlib
import json
import logging
import math
import random
import re
import threading
import time
from collections import deque
from dataclasses import dataclass, field, replace
from datetime import datetime, timezone
from pathlib import Path
from typing import Deque, Iterable

import requests
import websockets

from local_bars import LocalBarAggregator, adx_from_bars, atr_from_bars
from market_context import (
    GRADE_RANK,
    FrameContext,
    MarketContext,
    context_line,
    fetch_market_context,
    grade_signal,
    load_context_cache,
    save_context_cache,
    trend_zh,
)
from runtime import (
    CONTEXT_HEALER,
    AlertBudget,
    ContextHealer,
    RestGate,
    atomic_write_json,
    atomic_write_text,
    parse_ban_seconds,
)

log = logging.getLogger(__name__)

REST_BASE = "https://fapi.binance.com"
WS_COMBINED = "wss://fstream.binance.com/stream?streams={streams}"

# 各標的最新價（由 WS ticker 更新）：供其他模組（例如 CFTC 名義價值）零 I/O 讀取
LATEST_PRICES: dict[str, float] = {}

# 依序探測：CLUSDT 為 Binance 現行「原油 (CL)」永續合約代碼
CANDIDATE_SYMBOLS: tuple[str, ...] = ("CLUSDT", "OILUSDT")
FALLBACK_BASE_ASSETS: tuple[str, ...] = ("CL", "OIL", "WTI", "BRENT", "CRUDE")

# REST 基準在 418 封鎖時難以取得：ATR 與 24h 高低點一併落盤，重啟/封鎖仍可發訊號
BASELINE_DIR = Path(__file__).resolve().parent / "data" / "baseline"
BASELINE_MAX_AGE_SEC = 12 * 3600.0
SNAPSHOT_CACHE_MAX_AGE_SEC = 6 * 3600.0
# 倉庫種子檔沒有磁碟快取那麼新鮮（每次部署都會被清空），但沒有它就完全盲發。
# 2026-11-11 事故：種子 10 天未更新，超過 7 天上限 → 23 檔全部 missing_baseline
# → process_trade 直接 return → 連續多日零訊號（訂閱者以為「被關了」）。
# 現在改為 30 天硬上限 + 「超過 7 天只發 A 級」的漸進降級：寧可少發、不可全盲。
BASELINE_SEED_MAX_AGE_SEC = 30 * 86400.0
SNAPSHOT_SEED_MAX_AGE_SEC = 30 * 86400.0
SEED_STALE_DAYS = 7.0  # 超過此天數 → 訊號門檻提高到 A 級（82 分）
# 部署到新機器（/tmp 重設）時，若沒有任何快取就用倉庫內的種子檔（由 --dump-baseline 產生）
BASELINE_SEED_PATH = Path(__file__).resolve().parent / "baseline_seed.json"
CONTEXT_SEED_PATH = Path(__file__).resolve().parent / "context_seed.json"

DIRECTION_LABELS = {"long": "做多 🟢", "short": "做空 🔴"}

# 開頭號誌燈（紅綠燈語意）：做多 = 綠燈 🟢、做空 = 紅燈 🔴
DIRECTION_LIGHTS = {"long": "🟢", "short": "🔴"}

# 標的名稱（警報標題）與訊號類型後綴
SYMBOL_LABELS = {
    "BTCUSDT": "BTC",
    "ETHUSDT": "ETH",
    "SOLUSDT": "SOL",
    "XRPUSDT": "XRP",
    "LINKUSDT": "LINK",
    "ENAUSDT": "ENA",
    "BNBUSDT": "BNB",
    "XAUUSDT": "XAU 黃金",
    "XAGUSDT": "XAG 白銀",
    "PAXGUSDT": "PAXG 黃金",
    "XPTUSDT": "XPT 鉑金",
    "XPDUSDT": "XPD 鈀金",
    "COPPERUSDT": "銅",
    "BZUSDT": "Brent",
    "NATGASUSDT": "天然氣",
    "CLUSDT": "CL 原油",
    "COINUSDT": "COIN",
    "HOODUSDT": "HOOD",
    "SPCXUSDT": "SPCX",
    "CRCLUSDT": "CRCL",
    "MUUSDT": "MU",
    "SNDKUSDT": "SNDK",
    "SKHYNIXUSDT": "SK Hynix",
    "GOOGLUSDT": "GOOGL",
    "TSLAUSDT": "TSLA",
    "NVDAUSDT": "NVDA",
    "METAUSDT": "META",
    "AAPLUSDT": "AAPL",
    "MSFTUSDT": "MSFT",
    "AMZNUSDT": "AMZN",
    "MSTRUSDT": "MSTR",
    "PLTRUSDT": "PLTR",
}
KIND_LABELS = {
    "sweep": "異動",
    "momentum": "動能突破",
    "absorption": "巨量吸收",
    "divergence": "量價背離",
    "vwap": "VWAP σ 回歸",
}


def symbol_label(symbol: str) -> str:
    code = (symbol or "").upper()
    return SYMBOL_LABELS.get(code, code.replace("USDT", ""))

NATURE_SWEEP = "連續市價吃單 (主動做市主力)"
NATURE_DEFENSE = "關鍵位強勢防守"

LEVEL_TEXT = {
    ("high", "long"): "突破前高阻力位 ${price:,.2f}",
    ("high", "short"): "防禦前高阻力位 ${price:,.2f}",
    ("low", "long"): "測試前低支撐位 ${price:,.2f}",
    ("low", "short"): "跌破前低支撐位 ${price:,.2f}",
}


def _level_text(level_kind: str, direction: str, level_price: float, entry_price: float) -> str:
    """關鍵位置文字（依進場價相對關鍵位的實際位置選詞，避免語意矛盾）。

    - 高＋買：進場價 >= 高點 → 突破；在其下方 → 測試
    - 低＋賣：進場價 <= 低點 → 跌破；在其上方 → 測試
    """
    if level_kind == "high" and direction == "long":
        verb = "突破" if entry_price >= level_price else "測試"
        return f"{verb}前高阻力位 ${level_price:,.2f}"
    if level_kind == "low" and direction == "short":
        verb = "跌破" if entry_price <= level_price else "測試"
        return f"{verb}前低支撐位 ${level_price:,.2f}"
    return LEVEL_TEXT[(level_kind, direction)].format(price=level_price)

TRIGGER_LABELS = {
    "single_block": "單筆巨量吃單",
    "window_flow": "15 秒內同向連續吃單",
    "momentum": "60 秒動能突破",
    "absorption": "60 秒巨量吸收",
    "divergence": "5 分鐘量價背離",
}


# --------------------------------------------------------------------- #
# 資料結構
# --------------------------------------------------------------------- #
@dataclass(slots=True, frozen=True)
class TradeEvent:
    """單筆逐筆成交（taker 視角）。"""

    trade_time_ms: int
    price: float
    qty: float
    taker_buy: bool

    @property
    def notional(self) -> float:
        return self.price * self.qty


@dataclass(slots=True)
class MarketSnapshot:
    symbol: str
    last_price: float
    high_24h: float
    low_24h: float
    quote_volume_24h: float
    trade_count_24h: int
    fetched_at: datetime = field(default_factory=lambda: datetime.now(timezone.utc))


@dataclass(slots=True, frozen=True)
class OrderflowSignal:
    symbol: str
    direction: str  # "long" / "short"
    entry_price: float
    stop_loss: float
    atr: float
    atr_mult: float
    nature: str
    notional: float
    qty: float
    trigger: str  # "single_block" / "window_flow"
    level_kind: str  # "high" / "low"
    level_price: float
    level_text: str
    trade_time: datetime
    kind: str = "sweep"
    grade: str = "B"
    score: int = 0
    entry_low: float = 0.0
    entry_high: float = 0.0
    tp1: float = 0.0
    tp2: float = 0.0
    tp3: float = 0.0
    flow_share: float = 0.0
    flow_window: str = ""
    context_text: str = ""
    context_frames: dict = field(default_factory=dict)
    cvd_aligned: bool = True
    entry_mode: str = "market"  # market（現價可進）/ limit（σ 帶掛單）
    vwap: float = 0.0
    vwap_sigma: float = 0.0
    spot_price: float = 0.0
    degraded: bool = False  # Tier 1: REST/OI/費率不可用（已中性計分）


@dataclass(slots=True, frozen=True)
class SignalCandidate:
    """偵測器產出的候選訊號（尚未通過冷卻／間隔過濾）。"""

    kind: str
    direction: str
    nature: str
    notional: float
    qty: float
    trigger: str
    level_kind: str
    level_price: float
    level_text: str
    flow_share: float = 0.0
    flow_window: str = ""
    entry_mode: str = "market"


class FlowWindow:
    """以成交時間剪枝的滾動窗口（名義金額與數量累計）。"""

    __slots__ = ("ms", "events", "buy", "sell", "buy_qty", "sell_qty")

    def __init__(self, ms: int) -> None:
        self.ms = ms
        self.events: Deque[TradeEvent] = deque()
        self.buy = 0.0
        self.sell = 0.0
        self.buy_qty = 0.0
        self.sell_qty = 0.0

    def add(self, event: TradeEvent) -> None:
        cutoff = event.trade_time_ms - self.ms
        while self.events and self.events[0].trade_time_ms < cutoff:
            old = self.events.popleft()
            if old.taker_buy:
                self.buy -= old.notional
                self.buy_qty -= old.qty
            else:
                self.sell -= old.notional
                self.sell_qty -= old.qty
        self.events.append(event)
        if event.taker_buy:
            self.buy += event.notional
            self.buy_qty += event.qty
        else:
            self.sell += event.notional
            self.sell_qty += event.qty

    @property
    def delta(self) -> float:
        return self.buy - self.sell

    @property
    def total(self) -> float:
        return self.buy + self.sell

    def first_price(self) -> float | None:
        return self.events[0].price if self.events else None


# --------------------------------------------------------------------- #
# REST 資料層（全部為阻塞式；呼叫端請以 asyncio.to_thread 執行）
# --------------------------------------------------------------------- #
def _request_json(
    session: requests.Session,
    path: str,
    params: dict | None = None,
    timeout: tuple[float, float] = (6.0, 20.0),
):
    response = session.get(f"{REST_BASE}{path}", params=params, timeout=timeout)
    if response.status_code != 200:
        raise RuntimeError(f"Binance HTTP {response.status_code}（{path}）：{response.text[:150]}")
    return response.json()


def fetch_snapshot(session: requests.Session, symbol: str) -> MarketSnapshot:
    """24h ticker：最新價與 24h 高低點（關鍵支撐／壓力來源）。"""
    payload = _request_json(session, "/fapi/v1/ticker/24hr", {"symbol": symbol})
    return MarketSnapshot(
        symbol=symbol,
        last_price=float(payload["lastPrice"]),
        high_24h=float(payload["highPrice"]),
        low_24h=float(payload["lowPrice"]),
        quote_volume_24h=float(payload.get("quoteVolume", 0.0)),
        trade_count_24h=int(payload.get("count", 0)),
    )


def fetch_klines(
    session: requests.Session,
    symbol: str,
    interval: str = "15m",
    limit: int = 64,
) -> list[list]:
    """K 線（新 → 舊排序反轉為舊 → 新，方便 ATR 計算）。"""
    rows = _request_json(
        session,
        "/fapi/v1/klines",
        {"symbol": symbol, "interval": interval, "limit": max(limit, 32)},
    )
    if not isinstance(rows, list) or not rows:
        raise RuntimeError(f"Binance {symbol} {interval} K 線無資料")
    return rows


def compute_atr(klines: Iterable[list], period: int = 14) -> float:
    """ATR(14)：Wilder 式 EMA(TR, period)。

    TR = max(high − low, |high − prev_close|, |low − prev_close|)
    種子 = 前 period 根 TR 的簡單平均；其後 atr += (tr − atr) / period
    """
    if period < 1:
        raise ValueError("ATR period 必須 >= 1")
    true_ranges: list[float] = []
    prev_close: float | None = None
    for row in klines:
        high = float(row[2])
        low = float(row[3])
        close = float(row[4])
        if prev_close is None:
            true_ranges.append(high - low)
        else:
            true_ranges.append(max(high - low, abs(high - prev_close), abs(low - prev_close)))
        prev_close = close
    if len(true_ranges) < period:
        raise RuntimeError(f"K 線數量不足（{len(true_ranges)} < ATR period {period}）")
    atr = sum(true_ranges[:period]) / period
    alpha = 1.0 / period
    for tr in true_ranges[period:]:
        atr += alpha * (tr - atr)
    return atr


def compute_vwap_bands(klines: Iterable[list], window: int = 20) -> tuple[float, float]:
    """滾動成交量加權均值與成交量加權標準差（4h 波段用）。

    只使用「已收盤」的 K 棒（丟棄最後一根仍在形成的），確保實盤與回測一致、
    不存在前視偏差。σ 採成交量加權變異數，非常態 SMA 標準差：
        VWAP = Σ(P·V) / ΣV ,  σ = sqrt( Σ(V·(P−VWAP)²) / ΣV )
    其中 P 為典型價 (H+L+C)/3。
    """
    rows = list(klines)
    if len(rows) > 1:
        rows = rows[:-1]  # 最後一根尚未收盤
    if len(rows) < window or window < 2:
        return 0.0, 0.0
    segment = rows[-window:]
    try:
        volumes = [float(row[5]) for row in segment]
        typical = [(float(row[2]) + float(row[3]) + float(row[4])) / 3.0 for row in segment]
    except (TypeError, ValueError, IndexError):
        return 0.0, 0.0
    total = sum(volumes)
    if total <= 0:
        return 0.0, 0.0
    vwap = sum(price * volume for price, volume in zip(typical, volumes)) / total
    variance = sum(volume * (price - vwap) ** 2 for price, volume in zip(typical, volumes)) / total
    return vwap, math.sqrt(max(variance, 0.0))


def compute_sma(klines: Iterable[list], period: int) -> float:
    """已收盤 K 棒的簡單移動平均（趨勢方向過濾用）。"""
    rows = list(klines)
    if len(rows) > 1:
        rows = rows[:-1]
    if period < 1 or len(rows) < period:
        return 0.0
    try:
        closes = [float(row[4]) for row in rows[-period:]]
    except (TypeError, ValueError, IndexError):
        return 0.0
    return sum(closes) / len(closes)


def fetch_atr(
    session: requests.Session,
    symbol: str,
    interval: str = "15m",
    period: int = 14,
) -> float:
    """以 15m K 線計算 ATR(14)（EMA 形式）。"""
    klines = fetch_klines(session, symbol, interval, limit=period + 48)
    return compute_atr(klines, period)


def resolve_symbol(session: requests.Session, preferred: str = "") -> str:
    """確定實際可用的 Binance 合約代碼（CLUSDT / OILUSDT / exchangeInfo 掃描）。

    已知代碼（非 CLUSDT/OILUSDT）直接採信，不再額外打 ticker——
    多標的啟動時少 23 次 REST 呼叫，避免瞬間權重超限。
    """
    code = (preferred or "").strip().upper()
    if code and code not in CANDIDATE_SYMBOLS:
        return code
    candidates: list[str] = []
    for item in (preferred, *CANDIDATE_SYMBOLS):
        code = (item or "").strip().upper()
        if code and code not in candidates:
            candidates.append(code)
    for code in candidates:
        try:
            fetch_snapshot(session, code)
            return code
        except Exception:  # noqa: BLE001 - 逐一探測
            continue
    # 最終手段：掃描 exchangeInfo 的 baseAsset
    payload = _request_json(session, "/fapi/v1/exchangeInfo")
    for item in payload.get("symbols", []):
        if item.get("status") != "TRADING":
            continue
        if str(item.get("quoteAsset", "")).upper() != "USDT":
            continue
        if str(item.get("baseAsset", "")).upper() in FALLBACK_BASE_ASSETS:
            return str(item["symbol"]).upper()
    raise RuntimeError("找不到可用的 Binance 原油合約代碼（CLUSDT/OILUSDT）")


# --------------------------------------------------------------------- #
# 訊息模板（固定格式、無 LLM）
# --------------------------------------------------------------------- #
def _fmt_price(value: float) -> str:
    """依價格量級選擇小數位（BTC 2 位、XRP 4 位、ENA 5 位）。"""
    if value >= 1000:
        return f"{value:,.2f}"
    if value >= 1:
        return f"{value:,.4f}"
    return f"{value:,.5f}"


GRADE_BADGES = ((88, "🏆 A+ 機構級"), (82, "⭐ A 級精選"), (70, "🔹 B 級標準"))


def _grade_badge(score: int) -> str:
    for threshold, label in GRADE_BADGES:
        if score >= threshold:
            return label
    return "🔹 C 級觀察"


def _cvd_aligned(context: MarketContext | None, direction: str) -> bool:
    """即時 1h CVD 是否與訊號方向一致（用於卡片「週期共振」一行）。"""
    if context is None:
        return True
    frame = context.frame("1h")
    if frame is None or frame.cvd_usd == 0:
        return True
    return frame.cvd_usd > 0 if direction == "long" else frame.cvd_usd < 0


def format_orderflow_alert(signal: OrderflowSignal) -> str:
    """機構交易台風格卡片（繁體中文、純文字，Telegram 端做 Markdown→HTML）。"""
    entry = signal.entry_price
    long_side = signal.direction == "long"

    def _pct(target: float) -> str:
        return f"{(target - entry) / entry * 100.0:+.2f}%"

    def _zone_pct(base: float, target: float) -> float:
        return (target - base) / base * 100.0

    risk = abs(entry - signal.stop_loss)
    reward1 = abs(signal.tp1 - entry)
    reward2 = abs(signal.tp2 - entry)
    reward3 = abs(signal.tp3 - entry)
    r1 = reward1 / risk if risk > 0 else 0.0
    r2 = reward2 / risk if risk > 0 else 0.0
    r3 = reward3 / risk if risk > 0 else 0.0
    flow_side = "買盤" if long_side else "賣盤"
    share_txt = f"（佔比 {signal.flow_share * 100:.0f}%）" if signal.flow_share > 0 else ""
    window = signal.flow_window or "近期"
    direction_zh = "多頭" if long_side else "空頭"
    structure = signal.level_text or signal.nature
    limit_mode = signal.entry_mode == "limit" and signal.spot_price > 0
    spot = signal.spot_price if limit_mode else entry
    lines = [
        f"{_grade_badge(signal.score)}｜{DIRECTION_LIGHTS[signal.direction]} "
        f"{symbol_label(signal.symbol)} {KIND_LABELS.get(signal.kind, KIND_LABELS['sweep'])}",
        "━━━━━━━━━━━━━━━━━━",
        f"💵 現價 ${_fmt_price(spot)}",
    ]
    if limit_mode:
        # 掛單型：價格還沒到，進場價是「未來的成交價」，不可寫成現價
        dist = (entry - spot) / spot * 100.0
        lines.append(
            f"📌 限價掛單 ${_fmt_price(entry)}（距現價 {dist:+.2f}%｜"
            f"{'待回調' if long_side else '待反彈'}至 σ 帶）"
        )
        lines.append(
            f"🎯 成交區 ${_fmt_price(signal.entry_low)} – ${_fmt_price(signal.entry_high)}"
            f"（σ ${_fmt_price(signal.vwap_sigma)}｜VWAP 均值 ${_fmt_price(signal.vwap)}）"
        )
    else:
        lines.append(
            f"🎯 進場 ${_fmt_price(signal.entry_low)} – ${_fmt_price(signal.entry_high)}"
            f"（距現價 {_zone_pct(entry, signal.entry_low):+.2f}% ~ {_zone_pct(entry, signal.entry_high):+.2f}%）"
        )
    # 止損的度量單位要說實話：VWAP 訊號用的是 σ，不是 ATR
    if limit_mode and signal.vwap_sigma > 0:
        stop_ratio = abs(entry - signal.stop_loss) / signal.vwap_sigma
        stop_units = f"{stop_ratio:.2f}×σ"
    else:
        stop_units = f"{signal.atr_mult:g}×ATR"
    lines += [
        f"🛑 止損 ${_fmt_price(signal.stop_loss)}（{_pct(signal.stop_loss)}｜{stop_units}）",
        f"🥇 TP1 ${_fmt_price(signal.tp1)}（{_pct(signal.tp1)}｜{r1:.2f}R）"
        f" → 減 50%、止損移保本",
        f"🥈 TP2 ${_fmt_price(signal.tp2)}（{_pct(signal.tp2)}｜{r2:.2f}R）→ 減 30%",
        f"🥉 TP3 ${_fmt_price(signal.tp3)}（{_pct(signal.tp3)}｜{r3:.2f}R）→ 留 20% 追趨勢",
        "📊 微觀結構與主力依據：",
    ]
    if limit_mode:
        # 均值回歸沒有「大單流向」可講，硬寫 $0.00M 反而傷信任
        deviation = (spot - signal.vwap) / signal.vwap_sigma if signal.vwap_sigma > 0 else 0.0
        lines.append(
            f"• 均值結構：現價偏離成交量加權均價 {deviation:+.2f}σ"
            f"｜σ 帶寬 {signal.vwap_sigma / signal.vwap * 100:.2f}%"
        )
        lines.append(f"• 關鍵結構：{structure}")
        lines.append(
            f"• 趨勢對齊：4H 趨勢均線方向 "
            f"{'向上（只接多單回調）' if long_side else '向下（只接空單反彈）'}"
            f"｜評分 {signal.score}/100"
        )
    else:
        lines.append(
            f"• 主力資金：{window}內主動{flow_side}淨流入 ${signal.notional / 1e6:,.2f}M{share_txt}"
        )
        lines.append(f"• 關鍵結構：{structure}")
        lines.append(
            f"• 週期共振：1D {trend_zh(signal.context_frames.get('1d'))} ▸ "
            f"4H {trend_zh(signal.context_frames.get('4h'))} ▸ "
            f"即時資金流{'同向' if signal.cvd_aligned else '反向'}（評分 {signal.score}/100）"
        )
    if limit_mode:
        lines.append(
            "⏱ 執行紀律：掛單有效期至下一根 4H K 收盤；期內未成交自動失效，"
            "成交後 12 根 4H 未達 TP1 即手動離場"
        )
    else:
        lines.append("⏱ 執行紀律：60 分鐘內未進場、或未成交前已觸及 TP1 則取消掛單")
    if getattr(signal, "degraded", False):
        lines.append("⚠️ 降級模式：OI／資金費率不可用（已中性計分，門檻提高至 A 級）")
    lines.append("━━━━━━━━━━━━━━━━━━")
    return "\n".join(lines)


# --------------------------------------------------------------------- #
# 訂單流引擎
# --------------------------------------------------------------------- #


class OrderflowEngine:
    """Binance 逐筆成交 → 大單／連續吃單偵測 → 固定模板警報（單一標的）。"""
    def __init__(
        self,
        cfg,
        dispatcher=None,
        *,
        symbol: str | None = None,
        dry_run: bool = False,
        budget: "AlertBudget | None" = None,
        gate: "RestGate | None" = None,
    ) -> None:
        self.symbol = (symbol or getattr(cfg, "binance_symbol", "") or CANDIDATE_SYMBOLS[0]).upper()
        self.block_usd = float(cfg.orderflow_block_usd)
        self.window_usd = float(cfg.orderflow_window_usd)
        self.window_ms = int(cfg.orderflow_window_sec) * 1000
        self.proximity_pct = float(cfg.orderflow_sr_proximity_pct)
        self.atr_period = int(cfg.orderflow_atr_period)
        self.atr_mult = float(cfg.orderflow_atr_mult)
        self.tp1_mult = float(getattr(cfg, "orderflow_tp1_atr_mult", 1.2))
        self.tp2_mult = float(getattr(cfg, "orderflow_tp2_atr_mult", 2.4))
        self.tp3_mult = float(getattr(cfg, "orderflow_tp3_atr_mult", 4.0))
        self.flow_meta_ttl = float(getattr(cfg, "orderflow_flow_meta_ttl_sec", 3600))
        self._next_flow_meta_at = 0.0
        # 資產類別最低 TP1 / SL 距離（%）：金屬 / 主流與股票 / 高波動山寨
        asset_class = self._asset_class()
        self.asset_class = asset_class
        if asset_class == "metals":
            self.min_tp1_pct = float(getattr(cfg, "orderflow_min_tp1_pct_metals", 0.55))
            self.min_sl_pct = float(getattr(cfg, "orderflow_min_sl_pct_metals", 0.65))
        elif asset_class == "alts":
            self.min_tp1_pct = float(getattr(cfg, "orderflow_min_tp1_pct_alts", 1.20))
            self.min_sl_pct = float(getattr(cfg, "orderflow_min_sl_pct_alts", 1.40))
        else:
            self.min_tp1_pct = float(getattr(cfg, "orderflow_min_tp1_pct_majors", 0.85))
            self.min_sl_pct = float(getattr(cfg, "orderflow_min_sl_pct_majors", 1.00))
        self.min_move_atr_mult = float(getattr(cfg, "orderflow_min_move_atr_mult", 1.5))
        self.breakout_cushion_atr = float(getattr(cfg, "orderflow_breakout_cushion_atr", 0.8))
        self.require_context = bool(getattr(cfg, "orderflow_require_context", True))
        self.context_max_age_sec = float(getattr(cfg, "orderflow_context_max_age_sec", 2700))
        self.base_asset = self.symbol[:-4] if self.symbol.endswith("USDT") else self.symbol
        self.kline_interval = cfg.orderflow_kline_interval
        self.cooldown_sec = float(cfg.orderflow_cooldown_sec)
        self.ta_refresh_sec = float(cfg.orderflow_ta_refresh_sec)
        self.min_gap_sec = float(cfg.orderflow_min_gap_sec)
        self.min_move_pct = float(cfg.orderflow_min_move_pct)
        self.enable_momentum = bool(cfg.orderflow_enable_momentum)
        self.momentum_usd = float(cfg.orderflow_momentum_usd)
        self.momentum_share = float(cfg.orderflow_momentum_share)
        self.enable_absorption = bool(cfg.orderflow_enable_absorption)
        self.absorption_usd = float(cfg.orderflow_absorption_usd)
        self.absorption_range_pct = float(cfg.orderflow_absorption_range_pct)
        self.enable_divergence = bool(cfg.orderflow_enable_divergence)
        self.divergence_usd = float(cfg.orderflow_divergence_usd)
        self.divergence_price_pct = float(cfg.orderflow_divergence_price_pct)
        # VWAP ± σ 均值回歸（回測結論：σ2.8 深度 + SMA200 順勢 + σ 帶掛單進場）
        self.enable_vwap = bool(getattr(cfg, "orderflow_enable_vwap", False))
        self.vwap_window = int(getattr(cfg, "orderflow_vwap_window", 20))
        self.vwap_sigma_entry = float(getattr(cfg, "orderflow_vwap_sigma_entry", 2.8))
        self.vwap_sigma_stop = float(getattr(cfg, "orderflow_vwap_sigma_stop", 1.0))
        self.vwap_trend_ma = int(getattr(cfg, "orderflow_vwap_trend_ma", 200))
        self.vwap_approach_sigma = float(getattr(cfg, "orderflow_vwap_approach_sigma", 0.35))
        self.vwap = 0.0
        self.vwap_sigma = 0.0
        self.vwap_trend = 0.0
        self.vwap_at: float = 0.0
        # 自動門檻校準（依 24h 成交額；每標的獨立）
        self.auto_calibrate = bool(cfg.orderflow_auto_calibrate)
        self.calibration_factor = float(cfg.orderflow_calibration_factor)
        self.min_window_usd = float(cfg.orderflow_min_window_usd)
        self.max_window_usd = float(cfg.orderflow_max_window_usd)
        self.budget = budget
        self.gate = gate or RestGate()
        self.context: MarketContext | None = None
        self.min_grade = str(cfg.orderflow_min_grade).upper()

        self.dispatcher = dispatcher
        self.dry_run = dry_run

        self.session = requests.Session()
        self.snapshot: MarketSnapshot | None = None
        self.atr: float | None = None
        self.snapshot_max_age_sec = float(cfg.orderflow_snapshot_max_age_sec)
        self._stopping = False
        self._refresh_lock = threading.Lock()
        self._next_refresh_at = 0.0  # 下一次一般刷新時間（單調鐘）
        self._refresh_fail_until = 0.0  # 418/429 封鎖期間（單調鐘；強制刷新也須等）
        self._refresh_failures = 0
        self._last_stale_warn = 0.0
        self._baseline_warned = False
        self._seed_age_days: float = 0.0  # >SEED_STALE_DAYS 時訊號只發 A 級
        self._next_context_at = 0.0
        # 健康監控（/status 與心跳日誌用）
        self._connected = False
        self._last_msg_at = 0.0
        self._connected_at = 0.0

        # 多尺度滾動窗口（4h swing：sweep 60s / 動能與吸收 5m / 背離 15m）
        self.win_sweep = FlowWindow(self.window_ms)
        self.win_momentum = FlowWindow(300_000)
        self.win_div = FlowWindow(900_000)
        self._cooldown_until: dict[str, float] = {"long": 0.0, "short": 0.0}
        self._last_alert_at = -1.0e9  # 全域最小間隔用：最後一次「已發送」時間
        self._last_alert_price: dict[str, float] = {}  # 各方向最後一筆已發送價位
        # WS 秒級成交流 → 60 根 1 分鐘 K（零 REST 的即時 1h CVD / 趨勢）
        self._minute_bars: Deque[dict] = deque(maxlen=61)

        # --- WS-native OHLCV/CVD aggregator (zero-REST core, Phase 1) ---
        # 1m/1h/4h/1d bars are rolled straight from @trade ticks and seeded from
        # `baseline_seed.json["bars"]`, so ATR/VWAP/SMA/ADX/CVD no longer depend
        # on REST klines.  A 72h 418 ban can no longer starve the engine.
        self.bars = LocalBarAggregator(self.symbol)
        self._local_bars_seeded = False
        self._flow_meta_at: float = 0.0        # epoch of last OK OI/funding fetch
        self._degradation_tier: int = 0
        self._last_admin_alert_at: float = 0.0
        self.rest_refresh_sec = float(getattr(cfg, "orderflow_rest_refresh_sec", 14400.0))

        self.stats: dict[str, float] = {
            "trades": 0,
            "single_blocks": 0,
            "window_triggers": 0,
            "signals": 0,
            "suppressed_sr": 0,
            "suppressed_cooldown": 0,
            "suppressed_gap": 0,
            "suppressed_move": 0,
            "suppressed_stale": 0,
            "signal_sweep": 0,
            "signal_momentum": 0,
            "signal_absorption": 0,
            "signal_divergence": 0,
            "suppressed_budget": 0,
            "suppressed_grade": 0,
            "suppressed_bad_tick": 0,
            "suppressed_tp": 0,
            "suppressed_sl": 0,
            "suppressed_context": 0,
            "suppressed_cushion": 0,
            "suppressed_entry": 0,
            "max_single_notional": 0.0,
            "max_buy_flow": 0.0,
            "max_sell_flow": 0.0,
        }

    # ------------------------------------------------------------------ #
    # 市場資料（阻塞；請以 to_thread 呼叫）
    # ------------------------------------------------------------------ #
    METAL_SYMBOLS = {"XAUUSDT", "XAGUSDT"}
    ALT_SYMBOLS = {"CLUSDT", "SOLUSDT", "XRPUSDT", "LINKUSDT", "ENAUSDT"}

    def _asset_class(self) -> str:
        if self.symbol in self.METAL_SYMBOLS:
            return "metals"
        if self.symbol in self.ALT_SYMBOLS:
            return "alts"
        return "majors"

    def _baseline_path(self) -> Path:
        return BASELINE_DIR / f"{self.symbol}.json"

    def _save_baseline(self) -> None:
        """把 ATR 與 24h 高低點寫盤，供重啟／REST 封鎖期間使用。"""
        if not self.atr or self.atr <= 0:
            return
        payload: dict = {
            "symbol": self.symbol,
            "kline_interval": self.kline_interval,
            "atr": self.atr,
            "saved_at": datetime.now(timezone.utc).isoformat(),
        }
        if self.snapshot is not None:
            payload["snapshot"] = {
                "last_price": self.snapshot.last_price,
                "high_24h": self.snapshot.high_24h,
                "low_24h": self.snapshot.low_24h,
                "quote_volume_24h": self.snapshot.quote_volume_24h,
                "trade_count_24h": self.snapshot.trade_count_24h,
                "fetched_at": self.snapshot.fetched_at.isoformat(),
            }
        try:
            BASELINE_DIR.mkdir(parents=True, exist_ok=True)
            bars_dump = self.bars.dump() if self._local_bars_seeded else None
            if bars_dump:
                payload["bars"] = bars_dump
            atomic_write_json(self._baseline_path(), payload)
        except Exception as exc:  # noqa: BLE001 - 快取失敗不影響主流程
            log.debug("%s 基準快取寫入失敗：%s", self.symbol, exc)

    def _load_baseline(self) -> None:
        """讀回 ATR 與 24h 高低點（先找本機快取，再找倉庫種子檔）。

        2026-11-11 事故（第二個獨立 bug）：
        舊版只要「找到一個 dict」就 break，就算那個來源全部欄位過期也照樣 break，
        於是「9 天前的磁碟快取」會擋住「剛剛生成的種子檔」，結果 ATR 與高低點
        都是 None → 完全不可能出訊號。現在改成：一個來源若沒有提供任何可用資料，
        就繼續往下找，而不是盲目接受第一個檔案。
        """
        now = datetime.now(timezone.utc)
        need_atr = not self.atr or self.atr <= 0
        need_snap = self.snapshot is None
        need_bars = not self._local_bars_seeded
        if not (need_atr or need_snap or need_bars):
            return
        for path, is_seed in ((self._baseline_path(), False), (BASELINE_SEED_PATH, True)):
            try:
                raw = json.loads(path.read_text(encoding="utf-8"))
            except (OSError, ValueError):
                continue
            payload = raw.get(self.symbol) if is_seed else raw
            if not isinstance(payload, dict):
                continue
            label = "種子檔" if is_seed else "磁碟"
            atr_limit = BASELINE_SEED_MAX_AGE_SEC if is_seed else BASELINE_MAX_AGE_SEC
            snap_limit = SNAPSHOT_SEED_MAX_AGE_SEC if is_seed else SNAPSHOT_CACHE_MAX_AGE_SEC
            applied = False

            # --- WS-native bar history (seed / disk cache) ---
            # 即使 ATR 与 snapshot 已过期，K 线历史仍然有价值：rolling 指标
            # （SMA200、VWAP σ、ADX）不需要“新”，只需要“真实”。
            if need_bars and isinstance(payload.get("bars"), dict):
                loaded = self.bars.load_seed(payload["bars"])
                if loaded:
                    self._local_bars_seeded = True
                    applied = True
                    log.info(
                        "%s 已載入 %s 根歷史 K 線（%s）→ 支援零 REST 指標",
                        self.symbol,
                        loaded,
                        label,
                    )
                    self._recompute_from_bars()

            if need_atr and not self.atr:
                try:
                    saved = datetime.fromisoformat(payload["saved_at"])
                    atr = float(payload["atr"])
                except (KeyError, TypeError, ValueError):
                    saved, atr = None, 0.0
                if saved is not None:
                    if saved.tzinfo is None:
                        saved = saved.replace(tzinfo=timezone.utc)
                    age = (now - saved).total_seconds()
                    if atr > 0 and age <= atr_limit:
                        self.atr = atr
                        if is_seed:
                            self._seed_age_days = age / 86400.0
                        log.info(
                            "%s 沿用%s ATR %.4f（%.1f 天前）",
                            self.symbol,
                            label,
                            atr,
                            age / 86400.0,
                        )
                        if is_seed and age > SEED_STALE_DAYS * 86400.0:
                            log.warning(
                                "%s 種子檔已 %.1f 天未更新；為避免發錯水平，此標的只發 A 級訊號。"
                                "請在有網路時執行 `python main.py --dump-baseline` 重新生成並提交",
                                self.symbol,
                                age / 86400.0,
                            )
                        elif is_seed and age > 3 * 86400.0:
                            log.warning(
                                "種子檔已 %.1f 天未更新，建議執行 `python main.py --dump-baseline` 重新生成",
                                age / 86400.0,
                            )
                        applied = True

            if need_snap and self.snapshot is None and isinstance(payload.get("snapshot"), dict):
                block = payload["snapshot"]
                try:
                    fetched = datetime.fromisoformat(block["fetched_at"])
                    if fetched.tzinfo is None:
                        fetched = fetched.replace(tzinfo=timezone.utc)
                    age = (now - fetched).total_seconds()
                    if age <= snap_limit:
                        self.snapshot = MarketSnapshot(
                            symbol=self.symbol,
                            last_price=float(block["last_price"]),
                            high_24h=float(block["high_24h"]),
                            low_24h=float(block["low_24h"]),
                            quote_volume_24h=float(block.get("quote_volume_24h") or 0.0),
                            trade_count_24h=int(block.get("trade_count_24h") or 0),
                            fetched_at=fetched,
                        )
                        self.apply_calibration(self.snapshot)
                        log.info(
                            "%s 沿用%s 24h 高低點 %.4f–%.4f（%.1f 小時前）",
                            self.symbol,
                            label,
                            self.snapshot.low_24h,
                            self.snapshot.high_24h,
                            age / 3600.0,
                        )
                        applied = True
                except (KeyError, TypeError, ValueError):
                    pass

            if applied:
                return
            # 這個來源完全無效（例如磁碟快取太舊）→ 繼續找種子檔

    def resolve(self) -> str:
        """確定並記住實際可用的合約代碼。"""
        self.symbol = resolve_symbol(self.session, self.symbol)
        return self.symbol

    def apply_calibration(self, snapshot: MarketSnapshot) -> None:
        """依 24h 成交額自動校準門檻（每 60 秒平均流量 × 係數，含地板／天花板）。

        各窗口門檻都轉成「同等統計強度」：
        - sweep 看 60s 窗口 → factor × 平均 60s 流量
        - momentum/absorption 看 5 分鐘 → 約 2.8× / 3.3× 該窗口
        - divergence 看 15 分鐘 → 約 10× 該窗口
        """
        if not self.auto_calibrate or snapshot.quote_volume_24h <= 0:
            return
        flow_60s = snapshot.quote_volume_24h / 86400.0 * 60.0
        window = self.calibration_factor * flow_60s
        window = min(self.max_window_usd, max(self.min_window_usd, window))
        changed = abs(window - self.window_usd) / max(self.window_usd, 1.0) > 0.20
        self.window_usd = window
        self.block_usd = window * 0.25
        self.momentum_usd = window * 2.8
        self.absorption_usd = window * 3.3
        self.divergence_usd = window * 10.0
        if changed:
            log.info(
                "門檻校準 %s：60s 窗口 $%s｜單筆 $%s｜動能5m $%s｜吸收5m $%s｜背離15m $%s",
                self.symbol,
                f"{self.window_usd:,.0f}",
                f"{self.block_usd:,.0f}",
                f"{self.momentum_usd:,.0f}",
                f"{self.absorption_usd:,.0f}",
                f"{self.divergence_usd:,.0f}",
            )

    def refresh_market_data(self, force: bool = False) -> None:
        """刷新 24h 高低點與 ATR（阻塞；請以 to_thread 呼叫）。

        防 418 封鎖設計（絕不在每筆成交上重試）：
        - 一般節流：距上次排程 < ORDERFLOW_TA_REFRESH_SEC 直接跳過
        - 失敗退避：指數退避（最高 3600s）；418/429 → 硬封鎖 3600s，
          連線重連的 force 刷新在此期間同樣跳過
        - 非阻塞鎖：同時間只允許一個刷新在執行
        """
        now = time.monotonic()
        if self.gate.blocked() or now < self._refresh_fail_until:
            # 418/429 封鎖期間：不發任何請求；只補上磁碟基準，並把下次嘗試排到封鎖結束
            self._load_baseline()
            self._restore_cached_context()
            self._next_refresh_at = now + max(60.0, self.gate.remaining())
            return
        if not force and now < self._next_refresh_at:
            return
        if not self._refresh_lock.acquire(blocking=False):
            return
        try:
            try:
                snapshot = fetch_snapshot(self.session, self.symbol)
                if self.bars.ready():
                    # K 線已由 WS bars 自給自足 → 不再打 klines REST（Phase 1）
                    rows: list[list] = []
                    atr = self.atr or 0.0
                else:
                    rows = fetch_klines(
                        self.session, self.symbol, self.kline_interval, self._kline_limit()
                    )
                    atr = compute_atr(rows, self.atr_period)
            except Exception as exc:  # noqa: BLE001 - 保留舊基準繼續運作
                self._refresh_failures += 1
                ban = parse_ban_seconds(exc, self.gate.default_ban_sec)
                if ban is not None:
                    self.gate.block_for(ban)
                    self._refresh_fail_until = time.monotonic() + ban
                    delay = ban
                    until_local = datetime.fromtimestamp(time.time() + ban).strftime("%H:%M")
                    log.warning(
                        "REST 被限流至約 %s；改用磁碟快取的 24h 高低點與 ATR 繼續運作（訊號不中斷）：%s",
                        until_local,
                        exc,
                    )
                else:
                    delay = min(self.ta_refresh_sec * (2 ** min(self._refresh_failures, 4)), 3600.0)
                    log.warning(
                        "行情基準刷新失敗（沿用舊值；%.0f 秒後再試，連續失敗 %d 次）：%s",
                        delay,
                        self._refresh_failures,
                        exc,
                    )
                self._next_refresh_at = time.monotonic() + delay
                self._load_baseline()
                self._restore_cached_context()
                return
            self.snapshot = snapshot
            self.atr = atr
            LATEST_PRICES[self.symbol] = snapshot.last_price
            self._update_vwap_bands(rows)
            self._save_baseline()
            self.apply_calibration(snapshot)
            self._refresh_context()
            self._refresh_failures = 0
            self._baseline_warned = False
            # zero-REST 模式：本地 bars 健康時，kline/snapshot 刷新降到 4h 一次
            interval = self.rest_refresh_sec if self.bars.ready() else self.ta_refresh_sec
            self._next_refresh_at = time.monotonic() + interval
            log.info(
                "行情基準已更新：%s 現價 $%.2f｜24h %.2f–%.2f｜ATR(%s,%d) $%.2f",
                self.symbol,
                snapshot.last_price,
                snapshot.low_24h,
                snapshot.high_24h,
                self.kline_interval,
                self.atr_period,
                atr,
            )
        finally:
            self._refresh_lock.release()

    def _effective_min_grade(self) -> str:
        """依降級層級調整訊號門檻。

        - Tier 0（健康）：組態預設（B）
        - Tier 1（REST 被封 / OI・費率過期）：OI/費率已中性化 → 升到 A 級補償
        - Tier 2（冷啟動，本地 K 線不足）：A 級，且只允許 VWAP 訊號
        - 種子過期（>SEED_STALE_DAYS）：A 級
        """
        if self._degradation_tier >= 1 or self.degradation_tier() >= 1 or self._seed_age_days > SEED_STALE_DAYS:
            return "A"
        return self.min_grade

    def _kline_limit(self) -> int:
        """K 線根數：ATR 需要 period+48；VWAP 策略還要 SMA200 與 20 根 σ 視窗。"""
        base = self.atr_period + 48
        if not self.enable_vwap:
            return base
        return max(base, self.vwap_trend_ma + self.vwap_window + 5)

    def _update_vwap_bands(self, rows: list[list]) -> None:
        """以最新 4h K 線重算 VWAP、σ 與趨勢均線（只用已收盤的 K 棒）。"""
        if not self.enable_vwap:
            return
        vwap, sigma = compute_vwap_bands(rows, self.vwap_window)
        trend = compute_sma(rows, self.vwap_trend_ma)
        if vwap <= 0 or sigma <= 0 or trend <= 0:
            return
        self.vwap, self.vwap_sigma, self.vwap_trend = vwap, sigma, trend
        self.vwap_at = time.time()
        log.info(
            "%s VWAP σ 帶：均值 $%s｜σ $%s（%.2f%%）｜上軌 $%s｜下軌 $%s｜SMA%d $%s（%s）",
            self.symbol,
            _fmt_price(vwap),
            _fmt_price(sigma),
            sigma / vwap * 100.0,
            _fmt_price(vwap + self.vwap_sigma_entry * sigma),
            _fmt_price(vwap - self.vwap_sigma_entry * sigma),
            self.vwap_trend_ma,
            _fmt_price(trend),
            "多頭" if (self.snapshot and self.snapshot.last_price > trend) else "空頭",
        )

    def _vwap_candidate(self, price: float) -> SignalCandidate | None:
        """VWAP ± σ 回歸候選：價格逼近 σ 帶、且方向與 4h SMA 趨勢一致。

        回測（23 檔標的、約 750 天、走查驗證）結論：
        - 只有「趨勢對齊 + 深度 σ 帶 + 掛單成交」具備邊際（樣本外 +0.4R、PF 1.6）
        - 「低波動」本身不是邊際來源，故不設波動度過濾
        - 等 K 棒收盤確認再進場會直接轉負，因此必須是掛單型訊號
        """
        if not self.enable_vwap or self.vwap <= 0 or self.vwap_sigma <= 0 or self.vwap_trend <= 0:
            return None
        sigma = self.vwap_sigma
        lower = self.vwap - self.vwap_sigma_entry * sigma
        upper = self.vwap + self.vwap_sigma_entry * sigma
        approach = self.vwap_approach_sigma * sigma
        long_ok = price > self.vwap_trend and lower <= price <= lower + approach
        short_ok = price < self.vwap_trend and upper - approach <= price <= upper
        if not (long_ok or short_ok):
            return None
        direction = "long" if long_ok else "short"
        band = lower if long_ok else upper
        distance_atr = abs(price - band) / self.atr if self.atr else 0.0
        return SignalCandidate(
            kind="vwap",
            direction=direction,
            nature="VWAP σ 帶回歸（順勢回調，掛單成交）",
            notional=self.win_momentum.total,
            qty=self.win_momentum.buy_qty + self.win_momentum.sell_qty,
            trigger="vwap",
            level_kind="low" if long_ok else "high",
            level_price=band,
            level_text=(
                f"VWAP ${_fmt_price(self.vwap)} 之 {self.vwap_sigma_entry:g}σ "
                f"{'下' if long_ok else '上'}軌 ${_fmt_price(band)}"
                f"（距現價 {distance_atr:.2f}×ATR）"
            ),
            flow_share=0.0,
            flow_window="4h VWAP σ",
            entry_mode="limit",
        )

    def _refresh_context(self, force: bool = False) -> None:
        """抓取 OI / 資金費率（可選加分項）。

        Phase 1：1h/4h/1d 的價格衍生幀已由本地 WS bars 計算，因此 REST 只在
        `flow_meta_ttl` 到期時抓一次 OI/費率（預設 2h，且由 main.py 錯峰）。
        REST 完全被封時這裡直接跳過，訊號照發（Tier 1）。
        """
        if self.gate.blocked():
            return
        now = time.monotonic()
        if not force and now < self._next_context_at:
            return
        include_flow = time.monotonic() >= self._next_flow_meta_at and not self.gate.blocked()
        if not include_flow and self.bars.ready():
            # bars 已經提供所有價格幀；OI/費率還沒到刷新時間 → 不需要打 REST
            self._next_context_at = time.monotonic() + 300.0
            return
        try:
            context = fetch_market_context(self.session, self.symbol, include_flow=include_flow)
            if include_flow:
                self._next_flow_meta_at = time.monotonic() + self.flow_meta_ttl
                self._flow_meta_at = time.time()
        except Exception as exc:  # noqa: BLE001 - 上下文失敗不阻塞交易
            ban = parse_ban_seconds(exc, self.gate.default_ban_sec)
            if ban is not None:
                self.gate.block_for(ban)
                self._next_context_at = time.monotonic() + ban + random.uniform(0.0, 20.0)
                log.warning("%s 上下文失敗：全體 REST 熔斷 %.0f 秒（不再重試）", self.symbol, ban)
            else:
                self._next_context_at = time.monotonic() + 60.0 + random.uniform(0.0, 30.0)
                log.warning("%s 市場上下文取得失敗（60 秒後重試）：%s", self.symbol, exc)
            self._restore_cached_context()
            return
        self.context = context
        self._next_context_at = time.monotonic() + self.ta_refresh_sec
        save_context_cache(context)

    def _seed_context(self) -> MarketContext | None:
        """從倉庫內的上下文種子（context_seed / baseline_seed）重建 4h/1d 宏觀。"""
        block: dict | None = None
        for path, is_map in ((CONTEXT_SEED_PATH, True), (BASELINE_SEED_PATH, True)):
            try:
                raw = json.loads(path.read_text(encoding="utf-8"))
            except (OSError, ValueError):
                continue
            candidate = raw.get(self.symbol) if is_map else raw
            if isinstance(candidate, dict) and isinstance(candidate.get("context"), dict):
                block = candidate["context"]
            elif isinstance(candidate, dict) and isinstance(candidate.get("frames"), dict):
                block = candidate
            if block:
                break
        if not block:
            return None
        try:
            fetched = datetime.fromisoformat(str(block["fetched_at"]))
            if fetched.tzinfo is None:
                fetched = fetched.replace(tzinfo=timezone.utc)
            frames = {
                interval: FrameContext(
                    interval=row["interval"],
                    adx=float(row["adx"]),
                    plus_di=float(row["plus_di"]),
                    minus_di=float(row["minus_di"]),
                    atr=float(row["atr"]),
                    cvd_usd=float(row["cvd_usd"]),
                    price_change_pct=float(row["price_change_pct"]),
                    trend=str(row["trend"]),
                )
                for interval, row in block["frames"].items()
            }
        except (KeyError, TypeError, ValueError):
            return None
        if not frames:
            return None
        return MarketContext(
            symbol=self.symbol,
            price=float(block.get("price") or 0.0),
            funding_rate=float(block.get("funding_rate") or 0.0),
            oi_now_usd=float(block.get("oi_now_usd") or 0.0),
            oi_change_15m_pct=float(block.get("oi_change_15m_pct") or 0.0),
            oi_change_1h_pct=float(block.get("oi_change_1h_pct") or 0.0),
            oi_matrix=str(block.get("oi_matrix") or "neutral"),
            oi_matrix_label=str(block.get("oi_matrix_label") or "持倉中性"),
            frames=frames,
            fetched_at=fetched,
        )

    def _restore_cached_context(self) -> None:
        """限流／重啟時沿用上次成功的上下文（磁碟快取 6h，或倉庫種子檔）。"""
        if self.context is not None:
            return
        cached = load_context_cache(self.symbol)
        if cached is None:
            cached = self._seed_context()
        if cached is None:
            return
        self.context = cached
        age_min = (datetime.now(timezone.utc) - cached.fetched_at).total_seconds() / 60.0
        log.info("%s 沿用磁碟快取上下文（%.0f 分鐘前，限流期間暫代）", self.symbol, age_min)

    # ------------------------------------------------------------------ #
    # WS 原生微觀結構（零 REST：60 根 1 分鐘 K → 即時 1h CVD / 趨勢）
    # ------------------------------------------------------------------ #
    # ------------------------------------------------------------------ #
    # WS-native bars → indicators (zero REST)
    # ------------------------------------------------------------------ #
    def _frames_from_bars(self) -> dict[str, FrameContext]:
        """1h/4h/1d FrameContext built purely from in-memory WS bars."""
        frames: dict[str, FrameContext] = {}
        for interval in ("1h", "4h", "1d"):
            bars = self.bars.closed(interval)
            if len(bars) < 30:
                continue
            adx, plus_di, minus_di = adx_from_bars(bars, 14)
            if adx <= 0:
                continue
            if adx >= 25 and plus_di > minus_di:
                trend = "up"
            elif adx >= 25 and minus_di > plus_di:
                trend = "down"
            else:
                trend = "range"
            ref = bars[-120] if len(bars) >= 120 else bars[0]
            move = (bars[-1].c - ref.c) / ref.c * 100.0 if ref.c else 0.0
            frames[interval] = FrameContext(
                interval=interval,
                adx=adx,
                plus_di=plus_di,
                minus_di=minus_di,
                atr=atr_from_bars(bars, 14),
                cvd_usd=self.bars.cvd(interval, 20),
                price_change_pct=move,
                trend=trend,
            )
        return frames

    def _recompute_from_bars(self) -> None:
        """Refresh ATR / VWAP σ / SMA200 / synthetic snapshot from WS bars.

        Called once whenever a bar closes — never per tick.
        """
        bars4h = self.bars.closed("4h")
        if len(bars4h) >= self.atr_period + 1:
            atr = atr_from_bars(bars4h, self.atr_period)
            if atr > 0:
                self.atr = atr
        if self.enable_vwap and len(bars4h) >= self.vwap_window:
            vwap, sigma = self.bars.vwap_bands("4h", self.vwap_window)
            trend = self.bars.sma("4h", self.vwap_trend_ma)
            if vwap > 0 and sigma > 0:
                self.vwap, self.vwap_sigma = vwap, sigma
                self.vwap_at = time.time()
            if trend > 0:
                self.vwap_trend = trend
        if self.snapshot is None:
            synth = self.bars.synth_snapshot(self.symbol)
            if synth:
                self.snapshot = MarketSnapshot(
                    symbol=self.symbol,
                    last_price=synth["last_price"],
                    high_24h=synth["high_24h"],
                    low_24h=synth["low_24h"],
                    quote_volume_24h=synth["quote_volume_24h"],
                    trade_count_24h=0,
                    fetched_at=datetime.now(timezone.utc),
                )
                self.apply_calibration(self.snapshot)
                self._baseline_warned = False
                log.info(
                    "%s 已用 WS K 線自建 24h 基準：%.4f–%.4f（零 REST）",
                    self.symbol,
                    self.snapshot.low_24h,
                    self.snapshot.high_24h,
                )

    def degradation_tier(self) -> int:
        """0 = healthy; 1 = REST banned / OI-funding stale; 2 = cold start (no local bars)."""
        bars_ready = self.bars.ready(min_4h=self.vwap_window + 5)
        if not bars_ready:
            return 2
        flow_fresh = (
            self._flow_meta_at > 0 and (time.time() - self._flow_meta_at) < 7200.0
        )
        if self.gate.blocked() or not flow_fresh:
            return 1
        return 0

    def _update_minute_bar(self, event: TradeEvent) -> None:
        minute = event.trade_time_ms // 60_000
        bar = self._minute_bars[-1] if self._minute_bars else None
        if bar is None or bar["minute"] != minute:
            bar = {
                "minute": minute,
                "open": event.price,
                "high": event.price,
                "low": event.price,
                "close": event.price,
                "buy": 0.0,
                "sell": 0.0,
            }
            self._minute_bars.append(bar)
        else:
            bar["high"] = max(bar["high"], event.price)
            bar["low"] = min(bar["low"], event.price)
            bar["close"] = event.price
        if event.taker_buy:
            bar["buy"] += event.notional
        else:
            bar["sell"] += event.notional

    def _live_1h_frame(self) -> FrameContext | None:
        """由 WS 分鐘 K 合成即時 1h 帧（CVD 與趨勢完全不需 REST）。"""
        bars = list(self._minute_bars)
        if len(bars) < 10:
            return None
        cvd = sum(bar["buy"] - bar["sell"] for bar in bars)
        first_open = bars[0]["open"]
        last_close = bars[-1]["close"]
        move = (last_close - first_open) / first_open * 100.0 if first_open else 0.0
        trend = "up" if move >= 0.15 else ("down" if move <= -0.15 else "range")
        true_ranges = []
        for index in range(1, len(bars)):
            prev_close = bars[index - 1]["close"]
            true_ranges.append(
                max(
                    bars[index]["high"] - bars[index]["low"],
                    abs(bars[index]["high"] - prev_close),
                    abs(bars[index]["low"] - prev_close),
                )
            )
        atr_live = sum(true_ranges) / len(true_ranges) if true_ranges else (self.atr or 0.0)
        return FrameContext(
            interval="1h(ws)",
            adx=22.0,  # 樣本太短不宣稱 ADX，取中性值避免誤加/扣分
            plus_di=25.0,
            minus_di=25.0,
            atr=atr_live,
            cvd_usd=cvd,
            price_change_pct=move,
            trend=trend,
        )

    def _context_allowed_age(self) -> float:
        """限流期間放寬宏觀（4h/1d）容忍度到 24 小時；否則 45 分鐘。"""
        if not self.require_context:
            return float("inf")
        if self.gate.blocked() or self.gate.recent_ban(7200.0):
            return max(self.context_max_age_sec, 86400.0)
        return self.context_max_age_sec

    def _effective_context(self) -> tuple[MarketContext | None, float | None]:
        """回傳（合成上下文, 宏觀資料年齡秒）。

        Phase 1：1h/4h/1d 帧优先来自 WS-native bars（永不过期）。
        REST 宏觀上下文只提供 OI/资金费率等「锦上添花」字段；若 REST 被封
        而本地 bars 已有足够历史，就用中性 OI/费率合成一份上下文 —— 这就是
        3 级降级阶梯的 Tier 1，解决 2026-12-15 的 34–59 小时「上下文饿死」。
        """
        live_frames = self._frames_from_bars()
        context = self.context
        if context is None:
            self._restore_cached_context()
            context = self.context
        if context is not None:
            age = (datetime.now(timezone.utc) - context.fetched_at).total_seconds()
            if live_frames:
                frames = dict(context.frames)
                frames.update(live_frames)
                context = replace(context, frames=frames)
                if set(live_frames) >= {"1h", "4h", "1d"}:
                    # 所有價格衍生幀都來自即時 WS bars → 上下文視為新鮮，
                    # 年齡只對 OI/資金費率有意義（那部分由 Tier 1 降級處理）。
                    age = 0.0
            return context, age
        if live_frames:
            # Tier 1 synthetic context: WS bars provide all price-derived frames;
            # OI / funding are neutralised (no REST dependency).
            synthetic = MarketContext(
                symbol=self.symbol,
                price=self.snapshot.last_price if self.snapshot is not None else 0.0,
                funding_rate=0.0,
                oi_now_usd=0.0,
                oi_change_15m_pct=0.0,
                oi_change_1h_pct=0.0,
                oi_matrix="neutral",
                oi_matrix_label="持倉中性（REST 不可用）",
                frames=live_frames,
                fetched_at=datetime.now(timezone.utc),
            )
            return synthetic, 0.0
        return None, None

    # ------------------------------------------------------------------ #
    # 純邏輯：逐筆成交 → 訊號判斷（可離線單元測試）
    # ------------------------------------------------------------------ #
    def process_trade(self, event: TradeEvent, now: float | None = None) -> OrderflowSignal | None:
        if event.price <= 0.0 or event.qty <= 0.0 or event.notional <= 0.0:
            self.stats["suppressed_bad_tick"] += 1
            return None
        LATEST_PRICES[self.symbol] = event.price
        self.stats["trades"] += 1
        self.stats["max_single_notional"] = max(self.stats["max_single_notional"], event.notional)

        # --- 本地滾動 24h 高低點（WS 即時更新；REST 限流時仍反映真實極值）---
        if self.snapshot is not None:
            if event.price > self.snapshot.high_24h:
                self.snapshot.high_24h = event.price
            if event.price < self.snapshot.low_24h:
                self.snapshot.low_24h = event.price
            self.snapshot.last_price = event.price

        # --- 多尺度滾動窗口維護 ---
        self.win_sweep.add(event)
        self.win_momentum.add(event)
        self.win_div.add(event)
        self._update_minute_bar(event)
        # WS-native bars: O(1) per tick; indicators recomputed only when a bar closes
        self.bars.on_trade(event.trade_time_ms, event.price, event.qty, event.taker_buy)
        if self.bars.take_dirty():
            self._recompute_from_bars()
        self.stats["max_buy_flow"] = max(self.stats["max_buy_flow"], self.win_sweep.buy)
        self.stats["max_sell_flow"] = max(self.stats["max_sell_flow"], self.win_sweep.sell)

        # --- 大單統計（供 --ws-test 觀察）---
        single_hit = event.notional >= self.block_usd
        if single_hit:
            self.stats["single_blocks"] += 1
        prev_flow = (self.win_sweep.buy - event.notional) if event.taker_buy else (self.win_sweep.sell - event.notional)
        window_flow = self.win_sweep.buy if event.taker_buy else self.win_sweep.sell
        if window_flow >= self.window_usd and prev_flow < self.window_usd:
            self.stats["window_triggers"] += 1

        if self.snapshot is None:
            # zero-REST 自救：用本地 1h bars 合成 24h 基準（不再因 REST 封鎖而永久停擺）
            self._recompute_from_bars()
        if self.snapshot is None or self.atr is None or self.atr <= 0:
            # 只提示一次，避免開盤瞬間每筆觸發都刷 WARNING
            if not self._baseline_warned:
                self._baseline_warned = True
                log.info("%s 行情基準載入中，暫停評估訊號（完成後自動恢復）", self.symbol)
            return None

        # --- 基準過期保證（沿用磁碟快取時會在 30 分鐘後提示）---
        # time.time() instead of datetime.now(): this runs on every tick.
        age = time.time() - self.snapshot.fetched_at.timestamp()
        if age > 1800 and time.time() - self._last_stale_warn >= 300:
            self._last_stale_warn = time.time()
            log.warning(
                "%s 行情基準已 %.0f 分鐘未更新（REST 限流中，沿用磁碟快取）",
                self.symbol,
                age / 60.0,
            )
        # 熔斷期間放寬基準容忍度（種子檔有效期），否則 7 天種子永遠進不了訊號流程
        max_age = self.snapshot_max_age_sec
        if self.gate.blocked() or self.gate.recent_ban(7200.0):
            max_age = max(max_age, SNAPSHOT_SEED_MAX_AGE_SEC)
        if age > max_age:
            self.stats["suppressed_stale"] += 1
            if time.time() - self._last_stale_warn >= 300:
                self._last_stale_warn = time.time()
                log.warning(
                    "行情基準已過期 %.0f 秒（> %d 秒），暫停發送新訊號",
                    age,
                    int(max_age),
                )
            return None

        clock = now if now is not None else time.monotonic()
        tier = self.degradation_tier()
        self._degradation_tier = tier
        if tier == 2:
            self._notify_cold_start()
        for candidate in self._build_candidates(event):
            # Tier 2 (cold start): 短窗口流動訊號沒有可靠的歷史位置，只允許 4H VWAP
            if tier == 2 and candidate.kind != "vwap":
                continue
            signal = self._finalize(candidate, event, clock)
            if signal is not None:
                return signal
        return None

    def _notify_cold_start(self) -> None:
        """Tier 2：本地 K 線歷史不足（冷啟動）。每 30 分鐘最多通知一次管理員。"""
        now = time.time()
        if now - self._last_admin_alert_at < 1800.0 or self.dispatcher is None:
            return
        self._last_admin_alert_at = now
        log.warning(
            "%s 冷啟動降級（Tier 2）：本地 K 線歷史不足，僅允許 VWAP 訊號；"
            "請執行 `python main.py --dump-baseline` 補充 bars 歷史",
            self.symbol,
        )
        text = (
            f"⚠️ 系統提示：{symbol_label(self.symbol)} 冷啟動降級（Tier 2）\n"
            "本地 K 線歷史不足，僅發 A 級 VWAP 訊號。\n"
            "建議執行 `python main.py --dump-baseline` 重新生成種子檔。"
        )
        try:
            self.dispatcher.send_alert(text, True)  # dry-run: 只寫 log，不推群
        except Exception:  # noqa: BLE001
            pass

    # ------------------------------------------------------------------ #
    # 訊號偵測（四類確定性訊號；每筆成交最多發一種）
    # ------------------------------------------------------------------ #
    def _build_candidates(self, event: TradeEvent) -> list[SignalCandidate]:
        price = event.price
        high = self.snapshot.high_24h
        low = self.snapshot.low_24h
        dist_high = abs(high - price) / high * 100.0 if high > 0 else float("inf")
        dist_low = abs(price - low) / low * 100.0 if low > 0 else float("inf")
        near_high = dist_high <= self.proximity_pct
        near_low = dist_low <= self.proximity_pct
        candidates: list[SignalCandidate] = []

        # 1) 巨量吸收：5 分鐘雙向總量巨大但價格推不動，且貼著關鍵位但「未」突破
        if self.enable_absorption and (near_high or near_low):
            first_300 = self.win_momentum.first_price()
            move_300 = abs(price - first_300) / first_300 * 100.0 if first_300 else float("inf")
            if self.win_momentum.total >= self.absorption_usd and move_300 <= self.absorption_range_pct:
                buy_dominant = self.win_momentum.buy >= self.win_momentum.sell
                direction = ""
                level_kind = ""
                if near_low and price > low and not buy_dominant:
                    direction, level_kind = "long", "low"  # 低點賣壓被接走
                elif near_high and price < high and buy_dominant:
                    direction, level_kind = "short", "high"  # 高點買盤被吃掉
                if direction:
                    level_price = low if level_kind == "low" else high
                    candidates.append(
                        SignalCandidate(
                            kind="absorption",
                            direction=direction,
                            nature="關鍵位巨量吸收（掃單被接走）",
                            notional=self.win_momentum.total,
                            qty=self.win_momentum.buy_qty + self.win_momentum.sell_qty,
                            trigger="absorption",
                            level_kind=level_kind,
                            level_price=level_price,
                            level_text=_level_text(level_kind, direction, level_price, price),
                            flow_share=(
                                max(self.win_momentum.buy, self.win_momentum.sell)
                                / self.win_momentum.total
                                if self.win_momentum.total > 0
                                else 0.0
                            ),
                            flow_window="過去 5 分鐘",
                        )
                    )

        # 2) 量價背離：15 分鐘累計 delta 與價格方向相反（僅限 24h 極值附近）
        if self.enable_divergence:
            first_900 = self.win_div.first_price()
            delta_900 = self.win_div.delta
            near_high_zone = dist_high <= 0.6 or (
                high > 0 and (high - price) <= 0.5 * (self.atr or 0.0)
            )
            near_low_zone = dist_low <= 0.6 or (
                low > 0 and (price - low) <= 0.5 * (self.atr or 0.0)
            )
            div_share = (
                max(self.win_div.buy, self.win_div.sell) / self.win_div.total
                if self.win_div.total > 0
                else 0.0
            )
            if first_900 and abs(delta_900) >= self.divergence_usd:
                move_900 = (price - first_900) / first_900 * 100.0
                if delta_900 <= -self.divergence_usd and move_900 >= self.divergence_price_pct:
                    if not near_high_zone:
                        self.stats["suppressed_sr"] += 1
                        log.debug("%s 背離做空但不在 24h 高點區，忽略", self.symbol)
                    else:
                        candidates.append(
                            SignalCandidate(
                                kind="divergence",
                                direction="short",
                                nature="量價背離（價漲量賣、疑似派發）",
                                notional=abs(delta_900),
                                qty=self.win_div.sell_qty,
                                trigger="divergence",
                                level_kind="high",
                                level_price=high,
                                level_text=f"24h 高位區 ${high:,.2f}（距 {dist_high:.2f}%）",
                                flow_share=div_share,
                                flow_window="過去 15 分鐘",
                            )
                        )
                elif delta_900 >= self.divergence_usd and move_900 <= -self.divergence_price_pct:
                    if not near_low_zone:
                        self.stats["suppressed_sr"] += 1
                        log.debug("%s 背離做多但不在 24h 低點區，忽略", self.symbol)
                    else:
                        candidates.append(
                            SignalCandidate(
                                kind="divergence",
                                direction="long",
                                nature="量價背離（價跌量買、疑似吸籌）",
                                notional=abs(delta_900),
                                qty=self.win_div.buy_qty,
                                trigger="divergence",
                                level_kind="low",
                                level_price=low,
                                level_text=f"24h 低位區 ${low:,.2f}（距 {dist_low:.2f}%）",
                                flow_share=div_share,
                                flow_window="過去 15 分鐘",
                            )
                        )

        # 3) 動能突破：5 分鐘主動方向高度集中且價格創 24h 新高／新低
        if self.enable_momentum and self.win_momentum.total > 0:
            delta_300 = self.win_momentum.delta
            buy_share = self.win_momentum.buy / self.win_momentum.total
            cushion = self.breakout_cushion_atr * (self.atr or 0.0)
            if delta_300 >= self.momentum_usd and buy_share >= self.momentum_share and price >= high:
                if high > 0 and (price - high) > cushion:
                    self.stats["suppressed_cushion"] += 1
                    log.debug("多頭突破已超漲 %.2f%%（> %.2f×ATR），不追高", (price - high) / high * 100.0, self.breakout_cushion_atr)
                else:
                    candidates.append(
                        SignalCandidate(
                            kind="momentum",
                            direction="long",
                            nature="動能突破（主動買壓制）",
                            notional=self.win_momentum.buy,
                            qty=self.win_momentum.buy_qty,
                            trigger="momentum",
                            level_kind="high",
                            level_price=high,
                            level_text=f"突破 24h 高點 ${high:,.2f}（新高效應）",
                            flow_share=buy_share,
                            flow_window="過去 5 分鐘",
                        )
                    )
            elif -delta_300 >= self.momentum_usd and (1.0 - buy_share) >= self.momentum_share and price <= low:
                if low > 0 and (low - price) > cushion:
                    self.stats["suppressed_cushion"] += 1
                    log.debug("空頭突破已超跌 %.2f%%（> %.2f×ATR），不追空", (low - price) / low * 100.0, self.breakout_cushion_atr)
                else:
                    candidates.append(
                        SignalCandidate(
                            kind="momentum",
                            direction="short",
                            nature="動能突破（主動賣壓制）",
                            notional=self.win_momentum.sell,
                            qty=self.win_momentum.sell_qty,
                            trigger="momentum",
                            level_kind="low",
                            level_price=low,
                            level_text=f"跌破 24h 低點 ${low:,.2f}（新低效應）",
                            flow_share=1.0 - buy_share,
                            flow_window="過去 5 分鐘",
                        )
                    )

        # 4) VWAP ± σ 回歸（掛單型；只在價格逼近 σ 帶且順著 4h SMA200 方向時觸發）
        vwap_candidate = self._vwap_candidate(price)
        if vwap_candidate is not None:
            candidates.append(vwap_candidate)

        # 5) 原有：60 秒單筆／同向累計吃單 + 關鍵位過濾
        single_hit = event.notional >= self.block_usd
        window_flow = self.win_sweep.buy if event.taker_buy else self.win_sweep.sell
        window_hit = window_flow >= self.window_usd
        if not (single_hit or window_hit):
            return candidates
        if not (near_high or near_low):
            self.stats["suppressed_sr"] += 1
            log.debug(
                "大單 %.0f 未接近關鍵位（距高點 %.2f%%、距低點 %.2f%%），壓制",
                event.notional,
                dist_high,
                dist_low,
            )
            return candidates
        if near_high and near_low:
            level_kind = "high" if dist_high <= dist_low else "low"
        else:
            level_kind = "high" if near_high else "low"
        level_price = high if level_kind == "high" else low
        direction = "long" if event.taker_buy else "short"
        nature = (
            NATURE_DEFENSE
            if (direction == "long" and level_kind == "low") or (direction == "short" and level_kind == "high")
            else NATURE_SWEEP
        )
        if window_hit:
            notional_out = window_flow
            qty_out = sum(t.qty for t in self.win_sweep.events if t.taker_buy == event.taker_buy)
        else:
            notional_out = event.notional
            qty_out = event.qty
        candidates.append(
            SignalCandidate(
                kind="sweep",
                direction=direction,
                nature=nature,
                notional=notional_out,
                qty=qty_out,
                trigger="window_flow" if window_hit else "single_block",
                level_kind=level_kind,
                level_price=level_price,
                level_text=_level_text(level_kind, direction, level_price, price),
                flow_share=(
                    window_flow / self.win_sweep.total if window_hit and self.win_sweep.total > 0 else 1.0
                ),
                flow_window="過去 60 秒",
            )
        )
        return candidates

    def _finalize(self, candidate: SignalCandidate, event: TradeEvent, clock: float) -> OrderflowSignal | None:
        """共用過濾（冷卻／全域間隔／同價推移）與訊號組裝。"""
        direction = candidate.direction
        price = event.price

        # --- 價格健全性（防止 0 價／離群價組出負數止盈）---
        if price <= 0.0 or not math.isfinite(price):
            self.stats["suppressed_bad_tick"] += 1
            log.debug("成交價異常（%r），丟棄", price)
            return None
        reference = self.snapshot.last_price if self.snapshot is not None else 0.0
        if reference > 0 and abs(price - reference) / reference > 0.25:
            self.stats["suppressed_bad_tick"] += 1
            log.warning("%s 成交價 $%.4f 偏離基準現價 $%.4f 超過 25%%，疑似異常行情，丟棄", self.symbol, price, reference)
            return None

        # --- 必須有可用技術面（絕不發「評級：—」）---
        context, context_age = self._effective_context()
        allowed_age = self._context_allowed_age()
        if self.require_context and (context is None or context_age is None or context_age > allowed_age):
            self.stats["suppressed_context"] += 1
            CONTEXT_HEALER.request(self)
            log.debug(
                "%s 技術面%s，壓制並排入修復佇列",
                self.symbol,
                "缺失" if context_age is None else f"已 {context_age / 60.0:.0f} 分鐘未更新",
            )
            return None
        self.context = context

        atr = self.atr or 0.0

        # --- 冷卻（每方向獨立）---
        if clock < self._cooldown_until[direction]:
            self.stats["suppressed_cooldown"] += 1
            log.debug("%s 方向冷卻中（剩餘 %.0f 秒），壓制", direction, self._cooldown_until[direction] - clock)
            return None

        # --- 全域最小間隔（任何方向；防連環刷頻）---
        if (clock - self._last_alert_at) < self.min_gap_sec:
            self.stats["suppressed_gap"] += 1
            log.debug(
                "距上次警報僅 %.0f 秒（< %d 秒全域間隔），壓制",
                clock - self._last_alert_at,
                int(self.min_gap_sec),
            )
            return None

        # --- 同方向需有足夠價格推移（避免同價位反覆觸發）---
        last_price = self._last_alert_price.get(direction)
        if last_price and atr > 0:
            moved_pct = abs(price - last_price) / last_price * 100.0
            moved_atr = abs(price - last_price) / atr
            if moved_pct < self.min_move_pct and moved_atr < self.min_move_atr_mult:
                self.stats["suppressed_move"] += 1
                log.debug(
                    "同方向自上次警報僅 %.2f%% / %.2f×ATR（需 %.2f%% 或 %.2f×ATR），壓制",
                    moved_pct,
                    moved_atr,
                    self.min_move_pct,
                    self.min_move_atr_mult,
                )
                return None

        # --- 多周期評級（ADX / CVD / OI / 資金費率；確定性）---
        score, grade, reasons = grade_signal(
            self.context,
            direction,
            candidate.kind,
            context_age=context_age,
            degraded=self._degradation_tier >= 1,
        )
        if GRADE_RANK.get(grade, 1) < GRADE_RANK.get(self._effective_min_grade(), 0):
            self.stats["suppressed_grade"] += 1
            log.debug("評級 %s（%d 分）低於門檻 %s，壓制", grade, score, self._effective_min_grade())
            return None
        # 技術面不可用時，量價背離沒有參考點（純靠 TA 反向）→ 不發；
        # 其餘訊號需流量 >= 動能門檻（約 2 倍窗口）才發，避免限流期間刷低質量單
        if grade == "—":
            if candidate.kind == "divergence":
                self.stats["suppressed_grade"] += 1
                log.debug("技術面不可用，壓制量價背離訊號")
                return None
            if candidate.notional < self.momentum_usd:
                self.stats["suppressed_grade"] += 1
                log.debug(
                    "技術面不可用且流量 $%.0f < 動能門檻 $%.0f，壓制",
                    candidate.notional,
                    self.momentum_usd,
                )
                return None

        # --- 全域警報預算（所有標的共用 1 小時上限）---
        if self.budget is not None and not self.budget.allow(clock):
            self.stats["suppressed_budget"] += 1
            log.debug("全域警報預算已滿（%d/小時），壓制", self.budget.max_per_hour)
            return None

        atr = self.atr
        if atr is None or atr <= 0:
            return None
        # VWAP σ 帶走獨立路徑：它是「限價掛單」而不是「現價可進」的訊號
        if candidate.kind == "vwap":
            return self._finalize_vwap(candidate, event, clock, grade, score, reasons, price)
        # --- 掛單區：必須包住現價（否則就是「看得到吃不到」的掛單）
        # 動能突破：等回踩 → 區間偏現價下方；均值回歸：以現價為中心、向關鍵位延伸
        max_offset = 0.25 * atr
        if candidate.kind == "momentum":
            pull, push = 0.20, 0.05
        else:
            pull, push = 0.15, 0.10
        if direction == "long":
            entry_low, entry_high = price - pull * atr, price + push * atr
            level = candidate.level_price
            if level > 0 and 0 <= (price - level) <= max_offset:
                entry_low = min(entry_low, level)
                entry_high = max(entry_high, level)
            # 超出容忍距離的關鍵位代表行情已走遠 → 這張單不可能成交
            if candidate.kind != "momentum" and level > 0 and (price - level) > max_offset:
                self.stats["suppressed_entry"] += 1
                log.debug(
                    "%s 多單關鍵位 $%.4f 已低於現價 %.2f×ATR，掛單不可能成交，丟棄",
                    self.symbol,
                    level,
                    (price - level) / atr,
                )
                return None
        else:
            entry_low, entry_high = price - push * atr, price + pull * atr
            level = candidate.level_price
            if level > 0 and 0 <= (level - price) <= max_offset:
                entry_low = min(entry_low, level)
                entry_high = max(entry_high, level)
            if candidate.kind != "momentum" and level > 0 and (level - price) > max_offset:
                self.stats["suppressed_entry"] += 1
                log.debug(
                    "%s 空單關鍵位 $%.4f 已高於現價 %.2f×ATR，掛單不可能成交，丟棄",
                    self.symbol,
                    level,
                    (level - price) / atr,
                )
                return None
        # --- 距離下限：低波動標的用資產類別地板放寬目標，而不是靜音
        stop_dist = max(self.atr_mult * atr, self.min_sl_pct / 100.0 * price)
        tp1_dist = max(self.tp1_mult * atr, self.min_tp1_pct / 100.0 * price)
        tp2_dist = max(self.tp2_mult * atr, tp1_dist * 2.0)
        tp3_dist = max(self.tp3_mult * atr, tp1_dist * (self.tp3_mult / max(self.tp1_mult, 0.1)))
        if tp1_dist / price * 100.0 > 8.0:
            self.stats["suppressed_tp"] += 1
            log.debug("%s 目標距離異常（%.1f%%），丟棄", self.symbol, tp1_dist / price * 100.0)
            return None
        if direction == "long":
            stop_loss = min(price - stop_dist, entry_low - 0.30 * atr)
            tp1, tp2, tp3 = price + tp1_dist, price + tp2_dist, price + tp3_dist
        else:
            stop_loss = max(price + stop_dist, entry_high + 0.30 * atr)
            tp1, tp2, tp3 = price - tp1_dist, price - tp2_dist, price - tp3_dist
        signal = OrderflowSignal(
            symbol=self.symbol,
            direction=direction,
            entry_price=price,
            stop_loss=stop_loss,
            atr=self.atr,
            atr_mult=self.atr_mult,
            nature=candidate.nature,
            notional=candidate.notional,
            qty=candidate.qty,
            trigger=candidate.trigger,
            level_kind=candidate.level_kind,
            level_price=candidate.level_price,
            level_text=candidate.level_text,
            trade_time=datetime.fromtimestamp(event.trade_time_ms / 1000.0, tz=timezone.utc),
            kind=candidate.kind,
            grade=grade,
            score=score,
            entry_low=entry_low,
            entry_high=entry_high,
            tp1=tp1,
            tp2=tp2,
            tp3=tp3,
            flow_share=candidate.flow_share,
            flow_window=candidate.flow_window,
            context_text=context_line(self.context, reasons),
            context_frames=dict(self.context.frames) if self.context is not None else {},
            cvd_aligned=_cvd_aligned(self.context, direction),
            degraded=self._degradation_tier >= 1,
        )
        self._cooldown_until[direction] = clock + self.cooldown_sec
        self._last_alert_at = clock
        self._last_alert_price[direction] = price
        # 發訊後把參考極值更新到成交價（避免同一極值反覆觸發）
        if self.snapshot is not None:
            if direction == "long":
                self.snapshot.high_24h = max(self.snapshot.high_24h, price)
            else:
                self.snapshot.low_24h = min(self.snapshot.low_24h, price)
        self.stats["signals"] += 1
        self.stats[f"signal_{candidate.kind}"] = self.stats.get(f"signal_{candidate.kind}", 0) + 1
        return signal

    def _finalize_vwap(
        self,
        candidate: SignalCandidate,
        event: TradeEvent,
        clock: float,
        grade: str,
        score: int,
        reasons: tuple,
        spot: float,
    ) -> OrderflowSignal | None:
        """σ 帶限價掛單：進場價＝σ 帶價位，停損與目標完全由 σ 與 VWAP 決定。

        回測參數（23 檔標的／約 750 天／走查驗證）：
            進場 2.8σ、停損 1.0σ、TP1＝VWAP 均值、TP2＝均值+1σ、TP3＝反向 σ 帶
        樣本外平均 +0.4R、獲利因子 1.6，兩個時期皆為正。
        """
        long_side = candidate.direction == "long"
        sigma = self.vwap_sigma
        vwap = self.vwap
        limit_price = candidate.level_price
        if sigma <= 0 or vwap <= 0 or limit_price <= 0:
            return None

        stop_dist = max(self.vwap_sigma_stop * sigma, self.min_sl_pct / 100.0 * limit_price)
        tp1 = vwap
        tp2 = vwap + sigma if long_side else vwap - sigma
        tp3 = (
            vwap + self.vwap_sigma_entry * sigma
            if long_side
            else vwap - self.vwap_sigma_entry * sigma
        )
        # 目標距離不足資產類別地板 → 手續費吃掉大半報酬，直接不做
        tp1_dist_pct = abs(tp1 - limit_price) / limit_price * 100.0
        if tp1_dist_pct < self.min_tp1_pct:
            self.stats["suppressed_tp"] += 1
            log.debug(
                "%s VWAP 目標距離 %.2f%% < 資產類別地板 %.2f%%，丟棄",
                self.symbol,
                tp1_dist_pct,
                self.min_tp1_pct,
            )
            return None
        if tp1_dist_pct > 12.0:
            self.stats["suppressed_tp"] += 1
            log.debug("%s VWAP 目標距離異常 %.1f%%，丟棄", self.symbol, tp1_dist_pct)
            return None

        stop_loss = limit_price - stop_dist if long_side else limit_price + stop_dist
        pad = 0.10 * sigma
        entry_low, entry_high = limit_price - pad, limit_price + pad
        signal = OrderflowSignal(
            symbol=self.symbol,
            direction=candidate.direction,
            entry_price=limit_price,
            stop_loss=stop_loss,
            atr=self.atr or 0.0,
            atr_mult=self.atr_mult,
            nature=candidate.nature,
            notional=candidate.notional,
            qty=candidate.qty,
            trigger=candidate.trigger,
            level_kind=candidate.level_kind,
            level_price=candidate.level_price,
            level_text=candidate.level_text,
            trade_time=datetime.fromtimestamp(event.trade_time_ms / 1000.0, tz=timezone.utc),
            kind="vwap",
            grade=grade,
            score=score,
            entry_low=entry_low,
            entry_high=entry_high,
            tp1=tp1,
            tp2=tp2,
            tp3=tp3,
            flow_share=candidate.flow_share,
            flow_window=candidate.flow_window,
            context_text=context_line(self.context, reasons),
            context_frames=dict(self.context.frames) if self.context is not None else {},
            cvd_aligned=_cvd_aligned(self.context, candidate.direction),
            entry_mode="limit",
            vwap=vwap,
            vwap_sigma=sigma,
            spot_price=spot,
            degraded=self._degradation_tier >= 1,
        )
        self._cooldown_until[candidate.direction] = clock + self.cooldown_sec
        self._last_alert_at = clock
        # 參考價用掛單價：同一條 σ 帶不重複發報
        self._last_alert_price[candidate.direction] = limit_price
        self.stats["signals"] += 1
        self.stats["signal_vwap"] = self.stats.get("signal_vwap", 0) + 1
        return signal

    # ------------------------------------------------------------------ #
    # asyncio 常駐任務
    # ------------------------------------------------------------------ #
    def stop(self) -> None:
        self._stopping = True

    async def run_forever(self) -> None:
        """常駐監聽；斷線以指數退避重連（5s → 60s 上限）。"""
        backoff = 5.0
        while not self._stopping:
            try:
                await self._consume_stream()
                backoff = 5.0
            except asyncio.CancelledError:
                raise
            except Exception as exc:  # noqa: BLE001 - 重連語意
                log.warning("訂單流串流中斷：%s；%.0f 秒後重連", exc, backoff)
                await asyncio.sleep(backoff)
                backoff = min(backoff * 2, 60.0)

    async def _consume_stream(self) -> None:
        base = self.symbol.lower()
        # 注意：本環境的 @ticker / @kline / @miniTicker / @markPrice 全部靜默（BTC 對照亦同），
        # 只有 @trade 與 @bookTicker 有資料 → 24h 高低點與 ATR 必須靠 REST + 磁碟快取
        uri = WS_COMBINED.format(streams=f"{base}@trade")
        # 先載入磁碟基準（ATR／24h 高低）再載行情：REST 被封鎖時仍可發訊號；
        # 用非強制刷新，讓 main.py 排定的錯峰時程（index × 6 秒）生效
        self._load_baseline()
        await asyncio.to_thread(self.refresh_market_data, False)
        async with websockets.connect(
            uri,
            open_timeout=20,
            close_timeout=10,
            ping_interval=20,
            ping_timeout=20,
            max_queue=8192,
        ) as socket:
            log.info("訂單流 WebSocket 已連線：%s", uri)

            self._connected = True
            self._connected_at = time.monotonic()
            try:
                async for raw in socket:
                    if self._stopping:
                        return
                    self._last_msg_at = time.monotonic()
                    if time.monotonic() >= self._next_refresh_at:
                        await asyncio.to_thread(self.refresh_market_data, False)
                    # 上下文缺失/過舊时排入單飛修復佇列（不在此處直接發請求）
                    need_heal = (
                        (self.context is None and not self.bars.ready())
                        or (time.time() - self._flow_meta_at > self.flow_meta_ttl)
                    )
                    if (
                        not self.gate.blocked()
                        and time.monotonic() >= self._next_context_at
                        and need_heal
                    ):
                        CONTEXT_HEALER.request(self)
                        self._next_context_at = time.monotonic() + 120.0
                    try:
                        message = json.loads(raw)
                    except ValueError:
                        continue
                    data = message.get("data", message)
                    if data.get("e") != "trade":
                        continue
                    try:
                        event = parse_trade(data)
                    except (KeyError, TypeError, ValueError):
                        continue
                    signal = self.process_trade(event)
                    if signal is not None:
                        await self._dispatch(signal)
            finally:
                self._connected = False

    async def _dispatch(self, signal: OrderflowSignal) -> None:
        if signal.entry_price <= 0 or signal.stop_loss <= 0:
            log.warning(
                "%s 訊號價格異常（進場 $%.4f／止損 $%.4f），已攔截不發送",
                self.symbol,
                signal.entry_price,
                signal.stop_loss,
            )
            return
        text = format_orderflow_alert(signal)
        log.info(
            "⚡ 訂單流訊號 %s %s：$%.0f（%s，%.2f 手）｜進場 $%.2f → 止損 $%.2f",
            self.symbol,
            DIRECTION_LABELS[signal.direction],
            signal.notional,
            TRIGGER_LABELS[signal.trigger],
            signal.qty,
            signal.entry_price,
            signal.stop_loss,
        )
        if self.dispatcher is None:
            print("\n" + "─" * 56)
            print("[listen-only] 以下警報未發送：")
            print(text)
            print("─" * 56 + "\n")
            return
        ok = await asyncio.to_thread(self.dispatcher.send_alert, text, self.dry_run)
        if not ok:
            log.warning("訂單流警報發送失敗（%s %s）", self.symbol, signal.direction)
            return
        # 寫入訊號帳本：沒有紀錄就沒有勝率，沒有勝率就沒法定價
        if not self.dry_run:
            try:
                from signal_ledger import record_signal

                await asyncio.to_thread(record_signal, signal)
            except Exception as exc:  # noqa: BLE001 - 帳本失敗绝不可阻塞警報
                log.warning("訊號帳本寫入失敗（不影響警報）：%s", exc)

    def health(self) -> dict:
        """健康快照（供 /status 與心跳日誌）。"""
        now = time.monotonic()
        context_age = None
        if self.context is not None:
            context_age = round(
                (datetime.now(timezone.utc) - self.context.fetched_at).total_seconds(), 0
            )
        return {
            "symbol": self.symbol,
            "connected": self._connected,
            "last_msg_age_sec": round(now - self._last_msg_at, 1) if self._last_msg_at else None,
            "snapshot_age_sec": (
                round((datetime.now(timezone.utc) - self.snapshot.fetched_at).total_seconds(), 1)
                if self.snapshot is not None
                else None
            ),
            "price": round(self.snapshot.last_price, 6) if self.snapshot is not None else None,
            "atr": round(self.atr, 6) if self.atr else None,
            "context_age_sec": context_age,
            "seed_age_days": round(self._seed_age_days, 1) if self._seed_age_days else 0.0,
            "min_grade_effective": self._effective_min_grade(),
            "degradation_tier": self._degradation_tier,
            "local_bars": {k: self.bars.closed_count(k) for k in ("1h", "4h", "1d")},
            "flow_meta_age_sec": (
                round(time.time() - self._flow_meta_at, 0) if self._flow_meta_at else None
            ),
            "vwap": round(self.vwap, 6) if self.vwap else None,
            "vwap_sigma": round(self.vwap_sigma, 6) if self.vwap_sigma else None,
            "vwap_upper": (
                round(self.vwap + self.vwap_sigma_entry * self.vwap_sigma, 6)
                if self.vwap and self.vwap_sigma
                else None
            ),
            "vwap_lower": (
                round(self.vwap - self.vwap_sigma_entry * self.vwap_sigma, 6)
                if self.vwap and self.vwap_sigma
                else None
            ),
            "vwap_trend": round(self.vwap_trend, 6) if self.vwap_trend else None,
            "vwap_signals": int(self.stats.get("signal_vwap", 0)),
            "trades": int(self.stats["trades"]),
            "signals": int(self.stats["signals"]),
        }

    # ------------------------------------------------------------------ #
    def stats_line(self) -> str:
        return (
            "trades=%d｜單筆巨量=%d｜窗口觸發=%d｜訊號=%d（sweep=%d/mom=%d/abs=%d/div=%d/vwap=%d）"
            "｜S/R 壓制=%d｜冷卻壓制=%d｜間隔壓制=%d｜同價壓制=%d｜過期壓制=%d｜預算壓制=%d｜評級壓制=%d｜異常價=%d｜目標過近=%d"
            "｜單筆最大=$%.0f｜買峰=$%.0f｜賣峰=$%.0f"
            % (
                self.stats["trades"],
                self.stats["single_blocks"],
                self.stats["window_triggers"],
                self.stats["signals"],
                self.stats["signal_sweep"],
                self.stats["signal_momentum"],
                self.stats["signal_absorption"],
                self.stats["signal_divergence"],
                self.stats.get("signal_vwap", 0),
                self.stats["suppressed_sr"],
                self.stats["suppressed_cooldown"],
                self.stats["suppressed_gap"],
                self.stats["suppressed_move"],
                self.stats["suppressed_stale"],
                self.stats["suppressed_budget"],
                self.stats["suppressed_grade"],
                self.stats["suppressed_bad_tick"],
                self.stats["suppressed_tp"],
                self.stats["max_single_notional"],
                self.stats["max_buy_flow"],
                self.stats["max_sell_flow"],
            )
        )


def parse_trade(data: dict) -> TradeEvent:
    """Binance ``@trade`` 事件 → TradeEvent。

    ``m`` = 買方是否為做市商；``m=False`` 代表買方為 taker（主動買）。

    Binance 會偶爾推送 ``p="0" q="0" X="NA" st=1`` 的「無成交」佔位事件
    （實測 BNBUSDT 25 秒內出現 3 次）。這類事件必須丟棄，否則進場價、
    止損與止盈都會被算成 0。
    """
    price = float(data["p"])
    qty = float(data["q"])
    if price <= 0.0 or qty <= 0.0:
        raise ValueError(f"無效成交事件（p={price}, q={qty}, st={data.get('st')}）")
    return TradeEvent(
        trade_time_ms=int(data["T"]),
        price=price,
        qty=qty,
        taker_buy=(data.get("m") is False),
    )


# --------------------------------------------------------------------- #
# CLI 輔助（--orderflow / --ws-test）
# --------------------------------------------------------------------- #
def _fetch_seed_bars(session: requests.Session, symbol: str) -> dict[str, list[list]]:
    """Fetch compact closed-bar history for the zero-REST core.

    Returns {"1h": [...], "4h": [...], "1d": [...]} where each row is
    [t, o, h, l, c, v, qv, tbv] and the still-forming bar is dropped.
    """
    out: dict[str, list[list]] = {}
    limits = {"1h": 60, "4h": 225, "1d": 60}
    for interval, limit in limits.items():
        rows = fetch_klines(session, symbol, interval, limit)
        if len(rows) > 1:
            rows = rows[:-1]  # drop the forming bar (no look-ahead in the seed)
        compact: list[list] = []
        for row in rows:
            try:
                compact.append([
                    int(row[0]),
                    round(float(row[1]), 8),
                    round(float(row[2]), 8),
                    round(float(row[3]), 8),
                    round(float(row[4]), 8),
                    round(float(row[5]), 8),
                    round(float(row[7]), 4),
                    round(float(row[9]), 8),
                ])
            except (TypeError, ValueError, IndexError):
                continue
        out[interval] = compact
    return out


def dump_baseline_seed(cfg) -> int:
    """抓一輪 24h ticker 與 ATR 寫入 baseline_seed.json。

    用途：Render 每次部署都會清空磁碟；若此時剛好被 418 限流，
    引擎會在完全沒有基準的情況下停擺。種子檔隨倉庫部署，可継續運作。
    """
    session = requests.Session()
    stamp = datetime.now(timezone.utc).isoformat()
    out: dict[str, dict] = {}
    for code in cfg.binance_symbols:
        try:
            snapshot = fetch_snapshot(session, code)
            rows = fetch_klines(
                session, code, cfg.orderflow_kline_interval, cfg.orderflow_atr_period + 48
            )
            atr = compute_atr(rows, cfg.orderflow_atr_period)
            context = fetch_market_context(session, code, include_flow=True)
            # Phase 1: seed warm bar history for the zero-REST core
            seed_bars = _fetch_seed_bars(session, code)
        except Exception as exc:  # noqa: BLE001 - 單一標的失敗不影響其他
            print(f"✗ {code}: {exc}")
            continue
        out[code] = {
            "symbol": code,
            "kline_interval": cfg.orderflow_kline_interval,
            "atr": atr,
            "saved_at": stamp,
            "bars": seed_bars,
            "snapshot": {
                "last_price": snapshot.last_price,
                "high_24h": snapshot.high_24h,
                "low_24h": snapshot.low_24h,
                "quote_volume_24h": snapshot.quote_volume_24h,
                "trade_count_24h": snapshot.trade_count_24h,
                "fetched_at": snapshot.fetched_at.isoformat(),
            },
            # 4h/1d 宏觀結構種子：新部署即使正在 418，也能立即有週期共振可用
            "context": {
                "fetched_at": context.fetched_at.isoformat(),
                "oi_matrix": context.oi_matrix,
                "oi_matrix_label": context.oi_matrix_label,
                "oi_change_15m_pct": context.oi_change_15m_pct,
                "oi_change_1h_pct": context.oi_change_1h_pct,
                "funding_rate": context.funding_rate,
                "oi_now_usd": context.oi_now_usd,
                "frames": {
                    interval: {
                        "interval": frame.interval,
                        "adx": frame.adx,
                        "plus_di": frame.plus_di,
                        "minus_di": frame.minus_di,
                        "atr": frame.atr,
                        "cvd_usd": frame.cvd_usd,
                        "price_change_pct": frame.price_change_pct,
                        "trend": frame.trend,
                    }
                    for interval, frame in context.frames.items()
                },
            },
        }
        print(
            f"✓ {code:<10} ${snapshot.last_price:,.4f}｜24h {snapshot.low_24h:,.4f}–{snapshot.high_24h:,.4f}"
            f"｜ATR {atr:,.4f}｜4h {context.frame('4h').trend if context.frame('4h') else 'n/a'}"
            f"｜1d {context.frame('1d').trend if context.frame('1d') else 'n/a'}"
        )
        time.sleep(0.2)
    atomic_write_json(BASELINE_SEED_PATH, out, indent=1)
    atomic_write_json(
        CONTEXT_SEED_PATH,
        {code: {"context": row["context"]} for code, row in out.items()},
        indent=1,
    )
    bar_count = sum(
        len(rows) for row in out.values() for rows in (row.get("bars") or {}).values()
    )
    print(
        f"\n已寫入 {len(out)}/{len(cfg.binance_symbols)} 個標的"
        f"（含 4h/1d 上下文 + {bar_count:,} 根 K 線歷史）→ "
        f"{BASELINE_SEED_PATH.name} + {CONTEXT_SEED_PATH.name}"
    )
    return len(out)


def _print_snapshot(engine: OrderflowEngine) -> None:
    snapshot = engine.snapshot
    atr = engine.atr or 0.0
    price = snapshot.last_price if snapshot else float("nan")
    stop_long = price - engine.atr_mult * atr
    stop_short = price + engine.atr_mult * atr
    print(f"\n🛢  {symbol_label(engine.symbol)} 訂單流快照")
    print("─" * 64)
    print(f"合約代碼   : {engine.symbol}（Binance USDT-M 永續）")
    print(f"最新價格   : ${price:,.4f}")
    if snapshot:
        dist_high = abs(snapshot.high_24h - price) / snapshot.high_24h * 100
        dist_low = abs(price - snapshot.low_24h) / snapshot.low_24h * 100
        print(
            f"24h 高／低 : ${snapshot.high_24h:,.4f}（距 {dist_high:.2f}%）"
            f" / ${snapshot.low_24h:,.4f}（距 {dist_low:.2f}%）"
        )
        print(
            f"24h 成交額 : ${snapshot.quote_volume_24h:,.0f}"
            f"｜筆數 {snapshot.trade_count_24h:,}"
        )
    print(f"ATR({engine.kline_interval},{engine.atr_period}) : {atr:,.4f}")
    if engine.context is not None:
        print(f"多周期上下文: {context_line(engine.context)}")
    print(
        f"觸發門檻   : 單筆 >= ${engine.block_usd:,.0f}"
        f"｜{int(engine.window_ms / 1000)}s 同向累計 >= ${engine.window_usd:,.0f}"
        f"｜關鍵位 ±{engine.proximity_pct:.2f}%"
    )
    print(
        f"其他訊號   : 動能5m ${engine.momentum_usd:,.0f}"
        f"｜吸收5m ${engine.absorption_usd:,.0f}"
        f"｜背離15m ${engine.divergence_usd:,.0f}"
    )
    print(f"止損示例   : 做多 ${stop_long:,.4f} / 做空 ${stop_short:,.4f}（{engine.atr_mult:g}×ATR）")
    print("─" * 64)


def _print_snapshot_table(engines: list[OrderflowEngine]) -> None:
    print("\n🛢  多標的訂單流快照（門檻依 24h 成交額自動校準）")
    print("─" * 100)
    print(
        f"{'標的':<12}{'現價':>14}{'24h 低–高':>28}{'ATR':>10}"
        f"{'單筆門檻':>14}{'60s 窗口':>14}{'距高/低':>16}"
    )
    for engine in engines:
        snapshot = engine.snapshot
        if snapshot is None:
            print(f"{symbol_label(engine.symbol):<12}資料不可用")
            continue
        dist_high = abs(snapshot.high_24h - snapshot.last_price) / snapshot.high_24h * 100
        dist_low = abs(snapshot.last_price - snapshot.low_24h) / snapshot.low_24h * 100
        print(
            f"{symbol_label(engine.symbol):<12}{snapshot.last_price:>14,.4f}"
            f"{f'{snapshot.low_24h:,.2f}–{snapshot.high_24h:,.2f}':>28}"
            f"{engine.atr or 0:>10,.4f}"
            f"{engine.block_usd:>14,.0f}{engine.window_usd:>14,.0f}"
            f"{f'{dist_high:.2f}%/{dist_low:.2f}%':>16}"
        )
    print("─" * 100)


def run_orderflow_cli(
    cfg,
    dispatcher=None,
    *,
    dry_run: bool = False,
    force: bool = False,
    symbol: str | None = None,
) -> int:
    """``--orderflow``：多標的快照；``--symbol`` 指定單一標的詳細資料；``--force`` 發示範警報。"""
    symbols = [symbol.upper()] if symbol else list(cfg.binance_symbols)
    gate = RestGate()
    engines: list[OrderflowEngine] = []
    for code in symbols:
        engine = OrderflowEngine(cfg, dispatcher, symbol=code, dry_run=dry_run, gate=gate)
        try:
            engine.resolve()
            engine.refresh_market_data(force=True)
            engine._refresh_context(force=True)
        except Exception as exc:  # noqa: BLE001 - 單一標的失敗不影響其他
            print(f"❌ {code} 初始化失敗：{exc}")
            continue
        if engine.snapshot is None or engine.atr is None:
            print(f"❌ {code} 行情基準不可用")
            continue
        engines.append(engine)
        time.sleep(0.15)  # 錯峰查詢，降低瞬時權重
    if not engines:
        return 1
    if symbol:
        _print_snapshot(engines[0])
    else:
        _print_snapshot_table(engines)

    if force:
        engine = engines[0]
        snapshot = engine.snapshot
        price = snapshot.last_price
        dist_high = abs(snapshot.high_24h - price) / snapshot.high_24h
        dist_low = abs(price - snapshot.low_24h) / snapshot.low_24h
        level_kind = "high" if dist_high <= dist_low else "low"
        direction = "long" if level_kind == "low" else "short"
        level_price = snapshot.high_24h if level_kind == "high" else snapshot.low_24h
        stop_loss = (
            price - engine.atr_mult * engine.atr
            if direction == "long"
            else price + engine.atr_mult * engine.atr
        )
        sample = OrderflowSignal(
            symbol=engine.symbol,
            direction=direction,
            entry_price=price,
            stop_loss=stop_loss,
            atr=engine.atr,
            atr_mult=engine.atr_mult,
            nature=NATURE_DEFENSE if direction == "long" and level_kind == "low" else NATURE_SWEEP,
            notional=engine.window_usd,
            qty=engine.window_usd / price,
            trigger="window_flow",
            level_kind=level_kind,
            level_price=level_price,
            level_text=_level_text(level_kind, direction, level_price, price),
            trade_time=datetime.now(timezone.utc),
        )
        text = format_orderflow_alert(sample)
        if dispatcher is None:
            print("[dry-run] 示範警報（未發送）：\n" + text)
            return 0
        ok = dispatcher.send_alert(text, dry_run=dry_run)
        print("✅ 示範警報已發送" if ok and not dry_run else ("（dry-run）" if ok else "❌ 發送失敗"))
        return 0 if ok else 1
    return 0


def run_ws_test(cfg, seconds: float = 30.0, symbol: str | None = None) -> int:
    """``--ws-test``：實際監聽 N 秒（預設全部標的），印統計與 listen-only 警報，不發送任何訊息。"""
    symbols = [symbol.upper()] if symbol else list(cfg.binance_symbols)

    async def runner() -> list[OrderflowEngine]:
        engines: list[OrderflowEngine] = []
        gate = RestGate()
        for code in symbols:
            engine = OrderflowEngine(cfg, dispatcher=None, symbol=code, dry_run=True, gate=gate)
            try:
                await asyncio.to_thread(engine.resolve)
            except Exception as exc:  # noqa: BLE001 - 限流時沿用預設代碼
                log.warning("%s 代碼解析失敗（%s），沿用預設", code, exc)
            engines.append(engine)
            await asyncio.sleep(0.2)  # 錯峰連線，避免同時觸發 REST 刷新
        tasks = [asyncio.create_task(engine.run_forever()) for engine in engines]
        try:
            await asyncio.sleep(seconds)
        finally:
            for engine in engines:
                engine.stop()
            for task in tasks:
                task.cancel()
            for task in tasks:
                with contextlib.suppress(asyncio.CancelledError, Exception):
                    await task
        return engines

    engines = asyncio.run(runner())
    print(f"\n📡 監聽 {seconds:.0f} 秒統計（{len(engines)} 個標的）：")
    total_trades = 0
    total_signals = 0
    for engine in engines:
        print(f"   {symbol_label(engine.symbol):<12} {engine.stats_line()}")
        total_trades += int(engine.stats["trades"])
        total_signals += int(engine.stats["signals"])
    print(f"   合計：trades={total_trades}｜訊號={total_signals}")
    return 0
