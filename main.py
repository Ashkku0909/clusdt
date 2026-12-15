"""CLI 入口：幣安原油訂單流 + 即時新聞翻譯 Telegram 機器人（100% 確定性、零 LLM）。

市場資料唯一權威來源：Binance USDT-M 公共 REST / WebSocket（CLUSDT 原油永續）。
即時訂單流引擎（大單／15 秒同向累積 + 24h 關鍵位過濾 + 1.5×ATR 止損）於
`--serve` 模式常駐運行；新聞（純翻譯）與 CFTC 籌碼為週期性 REST 掃描。

用法範例：
    python main.py --health                 # 資料源連線健檢（含 Binance）
    python main.py --ping                   # 發送連線測試訊息
    python main.py --orderflow              # 訂單流行情快照（現價/24h 高低/ATR/門檻）
    python main.py --orderflow --force      # 額外發送一則示範警報驗證格式
    python main.py --ws-test 60             # 實時監聽 60 秒（印統計，不發送任何訊息）
    python main.py --news                   # 即時新聞掃描（20 分鐘時間窗 + 內文直譯）
    python main.py --cftc                   # CFTC 週度 Managed Money 籌碼
    python main.py --once                   # 一輪完整掃描（新聞 + CFTC）
    python main.py --loop --interval 300    # 常駐：每 5 分鐘一輪（建議值）
    python main.py --serve                  # Render 模式：FastAPI /health + 訂單流引擎 + 週期掃描

Render／UptimeRobot：`uvicorn main:app --host 0.0.0.0 --port $PORT`（見 Procfile / render.yaml），
`GET /health` 回傳 {"status": "ok"} 供外部 keep-alive 探測；`HEAD` 亦支援免費探測工具。
"""

from __future__ import annotations

import argparse
import asyncio
import contextlib
import logging
import os
import sys
import threading
import time
from contextlib import asynccontextmanager
from datetime import datetime, timezone

from fastapi import FastAPI, Header, HTTPException

from binance_orderflow import (
    CANDIDATE_AGGREGATOR,
    CONTEXT_HEALER,
    SEED_STALE_DAYS,
    AlertBudget,
    BucketGate,
    OrderflowEngine,
    RestGate,
    dump_baseline_seed,
    run_orderflow_cli,
    run_ws_test,
)
from binance_news import run_binance_news_cycle
from cftc_data import run_cftc_cycle
from config import BASE_DIR, Config, REQUIRED_FIELDS, load_config
from health import run_health
from news_pipeline import run_news_cycle
from pipeline import Tools, run_full_cycle
from state import StateStore
from telegram_dispatcher import TelegramDispatcher, shared_dispatcher

log = logging.getLogger(__name__)

PING_MESSAGE = (
    "⚡ **【原油與宏觀能源即時情報】**\n"
    "━━━━━━━━━━━━━━━━━━\n"
    "✅ **系統連線測試成功**\n"
    "• 本則為 clusdt 情報機器人的連線驗證訊息。\n"
    "• 後續能源相關情報將依格式自動推播。\n"
    "━━━━━━━━━━━━━━━━━━"
)


# --------------------------------------------------------------------- #
# Render / UptimeRobot：FastAPI keep-alive 端點 + 背景輪詢迴圈
# --------------------------------------------------------------------- #
def _background_worker(interval: int) -> None:
    """在 daemon 執行緒中持續執行週期掃描（新聞 + CFTC）。"""
    try:
        cfg = load_config()
        _setup_logging(cfg.log_level)
        tools = _build_tools(cfg)
    except Exception:
        logging.getLogger(__name__).exception("背景迴圈初始化失敗")
        return
    log.info("背景輪詢啟動：每 %d 秒一輪", interval)
    while True:
        try:
            sent = run_full_cycle(cfg, tools)
            log.info("本輪推播 %d 則", sent)
            if _engines:
                summary = _engine_summary()
                log.info(
                    "引擎心跳：WS %d/%d 已連線｜成交累計 %d 筆｜訊號累計 %d｜REST 熔斷剩餘 %.0f 秒%s%s",
                    summary["ws_connected"],
                    summary["engines"],
                    summary["trades_total"],
                    summary["signals_total"],
                    summary["rest_blocked_sec"],
                    (
                        "｜缺基準：" + ",".join(summary["missing_baseline"])
                        if summary["missing_baseline"]
                        else ""
                    ),
                    (
                        f"｜種子已 {summary['stale_seed_days']:.1f} 天（只發 A 級）"
                        if summary["stale_seed_count"]
                        else ""
                    ),
                )
                # 全體缺基準＝完全不可能產生訊號。這是 2026-11-11 的事故型態：
                # 沉默失敗讓頻道停了數天卻無人察覺，所以這裡必須升級成 ERROR。
                if summary["engines"] and len(summary["missing_baseline"]) == summary["engines"]:
                    log.error(
                        "⛔ 全部 %d 個標的都缺基準，不可能產生任何訊號！"
                        "請在有網路時執行 `python main.py --dump-baseline` 並提交種子檔",
                        summary["engines"],
                    )
        except Exception:
            log.exception("本輪執行失敗，將於下一輪重試")
        time.sleep(interval)


_worker_lock = threading.Lock()
_worker_started = False


def _start_worker_once() -> None:
    global _worker_started
    with _worker_lock:
        if _worker_started:
            return
        _worker_started = True
    interval = int(os.getenv("LOOP_INTERVAL_SECONDS", "300"))
    threading.Thread(target=_background_worker, args=(interval,), daemon=True).start()


_engine_tasks: list[asyncio.Task] = []
_engines: list[OrderflowEngine] = []


def _engine_summary() -> dict:
    """匯總全部引擎健康狀態（/status 與心跳日誌共用）。"""
    engines = list(_engines)
    connected = sum(1 for engine in engines if engine._connected)
    stale = [
        engine.symbol
        for engine in engines
        if engine.snapshot is None or engine.atr is None
    ]
    gate_remaining = max((engine.gate.remaining() for engine in engines), default=0.0)
    # 種子檔過期會讓門檻升到 A；把這件事顯示出來，否則「突然變很少訊號」無法解釋
    stale_seed = [
        engine.symbol
        for engine in engines
        if getattr(engine, "_seed_age_days", 0.0) > SEED_STALE_DAYS
    ]
    return {
        "engines": len(engines),
        "ws_connected": connected,
        "missing_baseline": stale,
        "degradation_tiers": {
            str(tier): sum(1 for e in engines if e._degradation_tier == tier)
            for tier in (0, 1, 2)
        },
        "stale_seed_count": len(stale_seed),
        "stale_seed_days": round(
            max((getattr(e, "_seed_age_days", 0.0) for e in engines), default=0.0), 1
        ),
        "trades_total": sum(int(engine.stats["trades"]) for engine in engines),
        "signals_total": sum(int(engine.stats["signals"]) for engine in engines),
        "rest_blocked_sec": round(gate_remaining, 0),
    }


async def _start_orderflow_engine() -> None:
    """以 asyncio 任務啟動每個標的的訂單流引擎（於 lifespan 呼叫）。"""
    global _engine_tasks
    cfg = load_config()
    _setup_logging(cfg.log_level)
    if not (cfg.telegram_bot_token and cfg.telegram_chat_id):
        log.warning("未設定 Telegram 憑證，訂單流引擎未啟動（/health 仍可用）")
        return
    dispatcher = shared_dispatcher(cfg)
    budget = AlertBudget(cfg.orderflow_max_alerts_per_hour)
    gate = RestGate()
    bucket_gate = BucketGate(cfg.orderflow_min_gap_sec)
    CANDIDATE_AGGREGATOR.ensure_started()
    symbols = list(cfg.binance_symbols)
    stagger = float(getattr(cfg, "orderflow_context_stagger_sec", 6.0))
    CONTEXT_HEALER.configure(float(getattr(cfg, "orderflow_heal_interval_sec", 8.0)))
    tasks: list[asyncio.Task] = []
    engines: list[OrderflowEngine] = []
    started: list[str] = []
    for index, code in enumerate(symbols):
        engine = OrderflowEngine(cfg, dispatcher, symbol=code, budget=budget, gate=gate, bucket_gate=bucket_gate)
        # 冷啟動錯峰：23 個標的的 REST 刷新 / 上下文依 index 拉開，避免同時打爆權重
        delay = index * stagger
        engine._next_refresh_at = time.monotonic() + delay
        engine._next_context_at = time.monotonic() + delay
        try:
            await asyncio.to_thread(engine.resolve)
        except Exception as exc:  # noqa: BLE001 - 限流時沿用預設代碼，稍後自動重試
            log.warning("%s 合約代碼解析失敗（%s），沿用預設，稍後自動重試", code, exc)
        tasks.append(asyncio.create_task(engine.run_forever(), name=f"orderflow-{engine.symbol}"))
        engines.append(engine)
        started.append(engine.symbol)
        await asyncio.sleep(0.25)  # 連線錯峰（REST 已由 _next_refresh_at 控制）
    _engine_tasks = tasks
    _engines.clear()
    _engines.extend(engines)
    log.info(
        "訂單流引擎已啟動 %d 個標的：%s（全頻道上限 %d 則/小時）",
        len(tasks),
        ",".join(started),
        cfg.orderflow_max_alerts_per_hour,
    )


@asynccontextmanager
async def _lifespan(_app: FastAPI):
    _start_worker_once()
    try:
        await _start_orderflow_engine()
    except Exception:  # noqa: BLE001 - 引擎失敗不阻斷 /health
        log.exception("訂單流引擎啟動失敗（服務照常提供 /health）")
    yield
    for task in _engine_tasks:
        if not task.done():
            task.cancel()
            with contextlib.suppress(asyncio.CancelledError, Exception):
                await task


app = FastAPI(title="clusdt crude oil bot", lifespan=_lifespan)


@app.api_route("/", methods=["GET", "HEAD"])
def root() -> dict:
    return {"status": "ok"}


@app.api_route("/health", methods=["GET", "HEAD"])
def health() -> dict:
    return {"status": "ok"}


@app.get("/status")
def status(token: str | None = None, x_status_token: str | None = Header(default=None)) -> dict:
    """引擎健康看板（若設定 STATUS_AUTH_TOKEN 則需帶 ?token= 或 X-Status-Token）."""
    expected = getattr(load_config(), "status_auth_token", "")
    if expected and token != expected and x_status_token != expected:
        raise HTTPException(status_code=401, detail="unauthorized")
    summary = _engine_summary()
    summary["server_time"] = datetime.now(timezone.utc).astimezone().strftime("%Y-%m-%d %H:%M:%S %Z")
    summary["healing_queue_size"] = CONTEXT_HEALER.size()
    summary["healing_pending"] = CONTEXT_HEALER.pending_symbols()
    summary["healed_total"] = CONTEXT_HEALER.repaired
    now = datetime.now(timezone.utc)
    summary["stale_context_count"] = sum(
        1
        for engine in list(_engines)
        if engine.context is None
        or (now - engine.context.fetched_at).total_seconds() > engine.context_max_age_sec
    )
    if _engines:
        sample = _engines[0]
        summary["settings"] = {
            "atr_interval": sample.kline_interval,
            "sl_atr_mult": sample.atr_mult,
            "tp1_atr_mult": sample.tp1_mult,
            "tp2_atr_mult": sample.tp2_mult,
            "tp3_atr_mult": sample.tp3_mult,
            "min_tp1_pct": sample.min_tp1_pct,
            "min_sl_pct": sample.min_sl_pct,
            "asset_class": sample.asset_class,
            "min_grade": sample.min_grade,
            "cooldown_sec": sample.cooldown_sec,
            "min_gap_sec": sample.min_gap_sec,
            "min_move_pct": sample.min_move_pct,
            "min_move_atr_mult": sample.min_move_atr_mult,
            "breakout_cushion_atr": sample.breakout_cushion_atr,
            "require_context": sample.require_context,
            "context_max_age_sec": sample.context_max_age_sec,
            "vwap_enabled": sample.enable_vwap,
            "vwap_sigma_entry": sample.vwap_sigma_entry,
            "vwap_sigma_stop": sample.vwap_sigma_stop,
            "vwap_trend_ma": sample.vwap_trend_ma,
        }
    summary["symbols"] = [engine.health() for engine in list(_engines)]
    return {"status": "ok", **summary}


def _parse_args(argv=None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        prog="main.py",
        description="原油與宏觀能源即時情報 Telegram 推播機器人",
        formatter_class=argparse.RawDescriptionHelpFormatter,
    )
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument("--once", action="store_true", help="執行一輪完整掃描（預設行為）：新聞 + CFTC")
    mode.add_argument("--loop", action="store_true", help="持續循環執行")
    mode.add_argument("--news", action="store_true", help="只執行即時新聞掃描（嚴格 20 分鐘時間窗）")
    mode.add_argument("--binance-news", action="store_true", help="只掃描 Binance 官方公告（上幣/下架/維護）")
    mode.add_argument("--orderflow", action="store_true", help="訂單流行情快照（現價/24h 高低/ATR/門檻）")
    mode.add_argument(
        "--dump-baseline",
        action="store_true",
        help="抓一輪 24h 高低與 ATR，寫入 baseline_seed.json（部署後被限流時的備份基準）",
    )
    mode.add_argument("--cftc", action="store_true", help="只檢查 CFTC 週度 Managed Money 籌碼")
    mode.add_argument("--health", action="store_true", help="檢查各資料源連線狀態（含 Binance）")
    mode.add_argument("--ping", action="store_true", help="發送一則連線測試訊息到 Telegram")
    mode.add_argument("--serve", action="store_true", help="啟動 FastAPI（Render keep-alive）+ 訂單流引擎 + 週期掃描")

    parser.add_argument(
        "--ws-test",
        type=int,
        nargs="?",
        const=30,
        default=None,
        metavar="SECONDS",
        help="實時監聽 Binance 訂單流 N 秒（預設 30），印出統計與觸發情形，不發送任何訊息",
    )
    parser.add_argument("--interval", type=int, default=300, help="--loop 的間隔秒數（預設 300）")
    parser.add_argument("--limit", type=int, default=None, help="每輪最多推播則數（預設讀 MAX_ALERTS_PER_RUN）")
    parser.add_argument("--symbol", default=None, help="只處理單一標的（如 BTCUSDT / CLUSDT）；預設讀 BINANCE_SYMBOLS 全部")
    parser.add_argument("--dry-run", action="store_true", help="只顯示訊息，不實際發送、不更新狀態")
    parser.add_argument(
        "--verify-signals",
        action="store_true",
        help="驗證訊號帳本內每張卡片的實際結果（TP/止損/未成交）並輸出勝率",
    )
    parser.add_argument("--force", action="store_true", help="忽略門檻與去重（搭配 --orderflow / --cftc）")
    return parser.parse_args(argv)


def _setup_logging(level: str) -> None:
    logging.basicConfig(
        level=getattr(logging, level.upper(), logging.INFO),
        format="%(asctime)s | %(levelname)-7s | %(name)s | %(message)s",
        datefmt="%H:%M:%S",
    )
    # 第三方套件降噪：即使 LOG_LEVEL=DEBUG，也不逐條打印 WS 訊息與 HTTP 連線
    for noisy in ("websockets", "urllib3", "httpx", "asyncio"):
        logging.getLogger(noisy).setLevel(logging.WARNING)


def _fix_console_encoding() -> None:
    """Windows 主控台輸出中文/emoji 時避免編碼錯誤。"""
    for stream in (sys.stdout, sys.stderr):
        try:
            stream.reconfigure(encoding="utf-8", errors="replace")
        except Exception:  # noqa: BLE001 - 部分環境無 reconfigure
            pass


def _require_env(cfg: Config) -> None:
    missing = [env_name for attr, env_name in REQUIRED_FIELDS if not getattr(cfg, attr)]
    if missing:
        raise SystemExit(f"❌ .env 缺少必要欄位：{', '.join(missing)}")


def _build_tools(cfg: Config) -> Tools:
    """組裝推播所需元件：Telegram 發送層與狀態儲存。"""
    return Tools(
        tg=shared_dispatcher(cfg),
        state=StateStore(cfg.data_dir / "state.json"),
    )


def main(argv=None) -> int:
    _fix_console_encoding()
    args = _parse_args(argv)

    if not (BASE_DIR / ".env").exists():
        raise SystemExit("❌ 找不到 .env；請先複製 .env.example 為 .env 並填入金鑰。")

    cfg = load_config()
    _setup_logging(cfg.log_level)

    if args.health:
        return run_health(cfg)
    if args.ws_test is not None:
        return run_ws_test(cfg, float(max(5, args.ws_test)), symbol=args.symbol)
    if args.dump_baseline:
        return 0 if dump_baseline_seed(cfg) else 1

    _require_env(cfg)

    if args.serve:
        import uvicorn

        port = int(os.getenv("PORT", "8000"))
        log.info("啟動 Uvicorn 服務（host=0.0.0.0, port=%d）", port)
        uvicorn.run("main:app", host="0.0.0.0", port=port)
        return 0

    tools = _build_tools(cfg)

    if args.ping:
        ok = tools.tg.send_alert(PING_MESSAGE, dry_run=args.dry_run)
        log.info("--ping %s", "完成" if ok else "失敗")
        return 0 if ok else 1

    if args.verify_signals:
        from signal_ledger import main as ledger_main

        return ledger_main(
            ["--verify", "--force"] if args.force else ["--verify"]
        )

    if args.news:
        sent = run_news_cycle(cfg, tools.tg, tools.state, dry_run=args.dry_run, limit=args.limit)
        log.info("即時新聞掃描完成：推播 %d 則", sent)
        return 0

    if args.binance_news:
        sent = run_binance_news_cycle(cfg, tools.tg, tools.state, dry_run=args.dry_run)
        log.info("Binance 公告掃描完成：推播 %d 則", sent)
        return 0

    if args.orderflow:
        return run_orderflow_cli(cfg, tools.tg, dry_run=args.dry_run, force=args.force, symbol=args.symbol)

    if args.cftc:
        sent = run_cftc_cycle(cfg, tools.tg, tools.state, dry_run=args.dry_run, force=args.force)
        log.info("CFTC 籌碼檢查完成：推播 %d 則", sent)
        return 0

    if args.loop:
        interval = max(60, args.interval)
        log.info("進入循環模式（每 %d 秒一輪，Ctrl+C 停止）", interval)
        try:
            while True:
                sent = run_full_cycle(cfg, tools, dry_run=args.dry_run, limit=args.limit)
                log.info("本輪推播 %d 則；%d 秒後再掃描", sent, interval)
                time.sleep(interval)
        except KeyboardInterrupt:
            log.info("已手動停止")
            return 0

    sent = run_full_cycle(cfg, tools, dry_run=args.dry_run, limit=args.limit)
    log.info("完成：本輪推播 %d 則", sent)
    return 0


if __name__ == "__main__":
    sys.exit(main())
