"""VWAP σ 帶訊號的離線驗證（不開 WS、不發 Telegram）。

用真實 4h K 線建構引擎 → 檢查 σ 帶數值是否正確 → 人工把價格推到 σ 帶附近
→ 確認候選與卡片輸出符合預期（含「限價掛單」語意）。
"""

from __future__ import annotations

import sys
import time
from datetime import datetime, timezone

import requests

from binance_orderflow import (
    OrderflowEngine,
    OrderflowSignal,
    RestGate,
    TradeEvent,
    fetch_klines,
    fetch_snapshot,
    format_orderflow_alert,
)
from config import load_config
from detectors import detect_vwap
from risk_and_grade import plan_levels


def main() -> int:
    cfg = load_config()
    session = requests.Session()
    symbols = sys.argv[1:] or ["CLUSDT", "XAUUSDT", "BTCUSDT", "ETHUSDT", "AAPLUSDT"]
    fail = 0
    for symbol in symbols:
        engine = OrderflowEngine(cfg, symbol=symbol, gate=RestGate(), dry_run=True)
        try:
            snapshot = fetch_snapshot(session, symbol)
            rows = fetch_klines(session, symbol, cfg.orderflow_kline_interval, engine._kline_limit())
        except Exception as exc:  # noqa: BLE001
            print(f"{symbol}: 資料取得失敗 {exc}")
            fail += 1
            continue
        engine.snapshot = snapshot
        engine.atr = 1.0
        engine._update_vwap_bands(rows)
        vwap, sigma = engine.vwap, engine.vwap_sigma
        trend = engine.vwap_trend
        if vwap <= 0 or sigma <= 0 or trend <= 0:
            print(f"{symbol}: σ 帶計算失敗（K 線 {len(rows)} 根）")
            fail += 1
            continue

        lower = vwap - engine.vwap_sigma_entry * sigma
        upper = vwap + engine.vwap_sigma_entry * sigma
        print(f"\n{'─' * 78}")
        print(f"{symbol}  K線 {len(rows)} 根")
        print(f"  VWAP ${vwap:,.4f}  σ ${sigma:,.4f} ({sigma / vwap * 100:.2f}%)")
        print(f"  下軌 ${lower:,.4f}   上軌 ${upper:,.4f}")
        print(f"  SMA{engine.vwap_trend_ma} ${trend:,.4f}  現價 ${snapshot.last_price:,.4f}")
        print(f"  位置：{(snapshot.last_price - vwap) / sigma:+.2f}σ")

        # --- 方向與觸發距離檢查 ---
        approach = engine.vwap_approach_sigma * sigma
        long_zone = (lower, lower + approach)
        short_zone = (upper - approach, upper)
        print(
            f"  多單觸發區 ${long_zone[0]:,.4f}–${long_zone[1]:,.4f}"
            f"   空單觸發區 ${short_zone[0]:,.4f}–${short_zone[1]:,.4f}"
        )
        trend_side = "多" if snapshot.last_price > trend else "空"
        print(f"  SMA 趨勢：{trend_side}（只做{trend_side}單回調）")

        # --- 模擬價格貼近 σ 帶，取得候選（Phase 3：純函數偵測器）---
        direction = "long" if snapshot.last_price > trend else "short"
        probe = lower + 0.1 * sigma if direction == "long" else upper - 0.1 * sigma
        engine.atr = max(sigma, snapshot.last_price * 0.001)
        event = TradeEvent(
            trade_time_ms=int(time.time() * 1000),
            price=probe,
            qty=1.0,
            taker_buy=direction == "long",
        )
        found = detect_vwap(engine._detection_inputs(event))
        if not found:
            print("  ⚠ 候選未觸發（價格不在 σ 帶附近屬正常），改擺進觸發區中央重試")
            probe = lower + approach * 0.5 if direction == "long" else upper - approach * 0.5
            event = TradeEvent(
                trade_time_ms=int(time.time() * 1000),
                price=probe,
                qty=1.0,
                taker_buy=direction == "long",
            )
            found = detect_vwap(engine._detection_inputs(event))
        if not found:
            print("  ✗ 候選仍為空")
            fail += 1
            continue
        candidate = found[0]

        # --- 走 risk_and_grade.plan_levels 產生完整訊號 ---
        floors = engine._floors()
        plan, reject = plan_levels(
            kind="vwap",
            direction=candidate.direction,
            price=probe,
            atr=engine.atr,
            level_price=candidate.level_price,
            atr_mult=engine.atr_mult,
            tp1_mult=engine.tp1_mult,
            tp2_mult=engine.tp2_mult,
            tp3_mult=engine.tp3_mult,
            min_tp1_pct=floors.min_tp1_pct,
            min_sl_pct=floors.min_sl_pct,
            passive=True,
            vwap=engine.vwap,
            vwap_sigma=engine.vwap_sigma,
            vwap_sigma_entry=engine.vwap_sigma_entry,
            vwap_sigma_stop=engine.vwap_sigma_stop,
        )
        if plan is None:
            print(f"  ✗ plan_levels 失敗（{reject}）")
            fail += 1
            continue
        signal = OrderflowSignal(
            symbol=symbol,
            direction=candidate.direction,
            entry_price=plan.entry_price,
            stop_loss=plan.stop_loss,
            atr=engine.atr,
            atr_mult=engine.atr_mult,
            nature=candidate.nature,
            notional=candidate.notional,
            qty=candidate.qty,
            trigger=candidate.trigger,
            level_kind=candidate.level_kind,
            level_price=candidate.level_price,
            level_text=candidate.level_text,
            trade_time=datetime.fromtimestamp(event.trade_time_ms / 1000.0, tz=timezone.utc),
            kind="vwap",
            grade="B",
            score=75,
            entry_low=plan.entry_low,
            entry_high=plan.entry_high,
            tp1=plan.tp1,
            tp2=plan.tp2,
            tp3=plan.tp3,
            flow_share=candidate.flow_share,
            flow_window=candidate.flow_window,
            entry_mode=plan.entry_mode,
            vwap=engine.vwap,
            vwap_sigma=engine.vwap_sigma,
            spot_price=probe,
            validity_note=plan.validity_note,
            stop_units=plan.stop_units,
        )
        print(f"  進場模式：{signal.entry_mode}｜掛單價 ${signal.entry_price:,.4f}")
        print(f"  止損 ${signal.stop_loss:,.4f}｜TP1 ${signal.tp1:,.4f}｜TP2 ${signal.tp2:,.4f}｜TP3 ${signal.tp3:,.4f}")
        risk = abs(signal.entry_price - signal.stop_loss)
        for label, target in (("TP1", signal.tp1), ("TP2", signal.tp2), ("TP3", signal.tp3)):
            r = abs(target - signal.entry_price) / risk if risk else 0
            print(f"    {label} = {r:.2f}R")
        card = format_orderflow_alert(signal)
        print("\n" + card)
        if "限價掛單" not in card:
            print("  ✗ 卡片未標示限價掛單")
            fail += 1
    print(f"\n{'═' * 78}\n完成，失敗 {fail} 項")
    return 0 if fail == 0 else 1


if __name__ == "__main__":
    raise SystemExit(main())
