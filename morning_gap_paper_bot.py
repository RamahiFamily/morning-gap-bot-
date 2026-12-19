import os
import csv
import json
import time
import urllib.error
import urllib.request
from datetime import datetime, time as dtime
from pathlib import Path
from zoneinfo import ZoneInfo

from alpaca.trading.client import TradingClient
from alpaca.trading.requests import MarketOrderRequest, StopOrderRequest
from alpaca.trading.enums import OrderSide, TimeInForce
from alpaca.data.historical.stock import StockHistoricalDataClient
from alpaca.data.requests import StockSnapshotRequest, StockBarsRequest
from alpaca.data.timeframe import TimeFrame, TimeFrameUnit
from alpaca.data.enums import DataFeed

BASE_DIR = Path(__file__).resolve().parent


def load_dotenv(env_path: Path) -> None:
    if not env_path.exists():
        return
    with env_path.open("r", encoding="utf-8") as f:
        for raw_line in f:
            line = raw_line.strip()
            if not line or line.startswith("#") or "=" not in line:
                continue
            if line.startswith("export "):
                line = line[len("export "):].strip()
            key, value = line.split("=", 1)
            key = key.strip()
            value = value.strip()
            if len(value) >= 2 and value[0] == value[-1] and value[0] in ("'", '"'):
                value = value[1:-1]
            os.environ.setdefault(key, value)


load_dotenv(BASE_DIR / ".env")

with (BASE_DIR / "config.json").open("r", encoding="utf-8") as _cfg_file:
    _CONFIG = json.load(_cfg_file)

# ==========================================
# 1. CREDENTIALS & CONFIG
# ==========================================
API_KEY = os.environ.get("ALPACA_API_KEY")
API_SECRET = os.environ.get("ALPACA_API_SECRET")
if not API_KEY or not API_SECRET:
    raise RuntimeError("Missing ALPACA_API_KEY or ALPACA_API_SECRET in environment or .env")

SUPABASE_URL = os.environ.get("SUPABASE_URL", "").strip().rstrip("/")
SUPABASE_SERVICE_ROLE_KEY = os.environ.get("SUPABASE_SERVICE_ROLE_KEY", "").strip()

PAPER_MODE = True                       # Safety lock: always paper=True
ALLOC_PCT = float(_CONFIG["ALLOC_PCT"])
MIN_GAP_PCT = float(_CONFIG["MIN_GAP_PCT"])
MIN_PRICE = 2.00                        # Avoid sub-$2 noise
STOP_LOSS_PCT = float(_CONFIG["STOP_LOSS_PCT"])

SCAN_TIME = dtime(9, 27)        # Start pre-market scan
MARKET_OPEN = dtime(9, 30)      # Record opening price
ENTRY_TIME = dtime(10, 0)       # Execute buy if dip occurred
EXIT_TIME = dtime(15, 45)       # Force close EOD

BATCH_SIZE = 200
LOG_FILE = os.path.expanduser("~/qqq_backtest/paper_morning_gap_log.csv")
ET = ZoneInfo("America/New_York")

trading_client = TradingClient(API_KEY, API_SECRET, paper=PAPER_MODE)
stock_client = StockHistoricalDataClient(API_KEY, API_SECRET)

def now_et():
    return datetime.now(ET)

def log_to_supabase(row_dict):
    """POST a scan/trade/skip row to Supabase paper_trades without crashing the bot on error."""
    if not SUPABASE_URL or not SUPABASE_SERVICE_ROLE_KEY:
        print("[Supabase] Skipping log: SUPABASE_URL or SUPABASE_SERVICE_ROLE_KEY not configured.")
        return
    try:
        url = f"{SUPABASE_URL}/rest/v1/paper_trades"
        payload = json.dumps(row_dict).encode("utf-8")
        req = urllib.request.Request(
            url,
            data=payload,
            headers={
                "apikey": SUPABASE_SERVICE_ROLE_KEY,
                "Authorization": f"Bearer {SUPABASE_SERVICE_ROLE_KEY}",
                "Content-Type": "application/json",
                "Prefer": "return=minimal",
            },
            method="POST",
        )
        with urllib.request.urlopen(req, timeout=10) as resp:
            if resp.status >= 300:
                print(f"[Supabase] Unexpected HTTP status {resp.status}")
    except urllib.error.HTTPError as e:
        err_body = ""
        try:
            err_body = e.read().decode("utf-8", errors="replace").strip()
        except Exception:
            pass
        print(f"[Supabase] HTTP error {e.code} logging row: {err_body or e.reason}")
    except Exception as e:
        print(f"[Supabase] Failed to log row (continuing bot): {e}")


def log_row(row_dict):
    file_exists = os.path.exists(LOG_FILE)
    fields = ["date", "symbol", "pre_gap_pct", "open_px", "dipped", "qty", "entry_px", "stop_px", "status", "note"]
    with open(LOG_FILE, "a", newline="") as f:
        w = csv.DictWriter(f, fieldnames=fields)
        if not file_exists:
            w.writeheader()
        w.writerow(row_dict)
    log_to_supabase(row_dict)

def wait_until(target_time):
    while True:
        cur = now_et()
        if cur.time() >= target_time:
            return
        time.sleep(10)

def get_top_premarket_gainer():
    """Bypass pydantic TXSE bug by calling raw /assets endpoint."""
    assets = trading_client.get("/assets", data={"asset_class": "us_equity", "status": "active"})
    symbols = [
        a["symbol"] for a in assets
        if a.get("tradable")
        and a.get("exchange") in ("NASDAQ", "NYSE", "ARCA")
        and a.get("symbol", "").isalpha()
        and len(a.get("symbol", "")) <= 5
    ]
    print(f"[{now_et().strftime('%H:%M:%S')}] Scanning {len(symbols)} tickers for +{MIN_GAP_PCT}% pre-market gappers...")

    best = None
    for i in range(0, len(symbols), BATCH_SIZE):
        batch = symbols[i : i + BATCH_SIZE]
        try:
            try:
                snaps = stock_client.get_stock_snapshots(StockSnapshotRequest(symbol_or_symbols=batch, feed=DataFeed.SIP))
            except Exception:
                snaps = stock_client.get_stock_snapshots(StockSnapshotRequest(symbol_or_symbols=batch, feed=DataFeed.IEX))
            for sym, snap in snaps.items():
                if not snap or not snap.previous_daily_bar or not snap.latest_trade:
                    continue
                pclose = float(snap.previous_daily_bar.close)
                last_px = float(snap.latest_trade.price)
                if last_px < MIN_PRICE or pclose <= 0:
                    continue
                gap_pct = (last_px / pclose - 1.0) * 100.0
                if gap_pct >= MIN_GAP_PCT:
                    if best is None or gap_pct > best["gap_pct"]:
                        best = {"symbol": sym, "gap_pct": gap_pct, "last_px": last_px, "pclose": pclose}
        except Exception:
            continue
        time.sleep(0.05)

    return best

def check_dip_below_open(sym, today_date):
    """Fetch 1m RTH bars from 9:30 to 9:59 ET and verify if low dipped below 9:30 open."""
    try:
        req = StockBarsRequest(
            symbol_or_symbols=sym,
            timeframe=TimeFrame(1, TimeFrameUnit.Minute),
            start=datetime.combine(today_date, MARKET_OPEN, tzinfo=ET),
            end=datetime.combine(today_date, ENTRY_TIME, tzinfo=ET),
            feed=DataFeed.IEX,
        )
        resp = stock_client.get_stock_bars(req)
        if not resp.data or sym not in resp.data:
            return False, 0.0, 0.0
        df = resp.df.reset_index().sort_values("timestamp")
        open_px = float(df.iloc[0]["open"])
        min_low = float(df["low"].min())
        return (min_low < open_px), open_px, min_low
    except Exception as e:
        print(f"Error checking dip for {sym}: {e}")
        return False, 0.0, 0.0

def run_today():
    clock = trading_client.get_clock()
    if not clock.is_open and now_et().time() > ENTRY_TIME:
        print("Market is already past 10:00 ET or closed today. Re-run before 9:27 AM ET on the next trading day.")
        return

    acct = trading_client.get_account()
    equity = float(acct.equity)
    print(f"[{now_et().strftime('%H:%M:%S')}] Connected to Alpaca Paper | Equity: ${equity:,.2f}")

    today_date = now_et().date()
    wait_until(SCAN_TIME)

    top = get_top_premarket_gainer()
    if not top:
        print(f"No ticker met the +{MIN_GAP_PCT:g}% pre-market gap filter today.")
        log_row({"date": str(today_date), "symbol": "NONE", "pre_gap_pct": 0, "open_px": 0, "dipped": False, "qty": 0, "entry_px": 0, "stop_px": 0, "status": "SKIPPED", "note": f"No {MIN_GAP_PCT:g}%+ gapper"})
        return

    sym = top["symbol"]
    gap_pct = top["gap_pct"]
    print(f"[{now_et().strftime('%H:%M:%S')}] #1 Pre-Market Gainer: {sym} (+{gap_pct:.1f}% | Last: ${top['last_px']:.2f})")

    wait_until(ENTRY_TIME)
    dipped, open_px, min_low = check_dip_below_open(sym, today_date)
    print(f"[{now_et().strftime('%H:%M:%S')}] {sym} Open: ${open_px:.2f} | Min Low (9:30-10:00): ${min_low:.2f} | Dip<Open: {dipped}")

    if not dipped:
        print(f"Skipping {sym} — did not dip below 9:30 open.")
        log_row({"date": str(today_date), "symbol": sym, "pre_gap_pct": round(gap_pct, 2), "open_px": round(open_px, 2), "dipped": False, "qty": 0, "entry_px": 0, "stop_px": 0, "status": "SKIPPED", "note": "No dip below open"})
        return

    acct = trading_client.get_account()
    equity = float(acct.equity)
    budget = equity * ALLOC_PCT

    snap = stock_client.get_stock_snapshots(StockSnapshotRequest(symbol_or_symbols=[sym], feed=DataFeed.IEX)).get(sym)
    est_px = float(snap.latest_trade.price) if (snap and snap.latest_trade) else open_px
    qty = int(budget // est_px)

    if qty < 1:
        print(f"Insufficient budget (${budget:.2f}) for 1 share of {sym} (~${est_px:.2f}).")
        log_row({"date": str(today_date), "symbol": sym, "pre_gap_pct": round(gap_pct, 2), "open_px": round(open_px, 2), "dipped": True, "qty": 0, "entry_px": round(est_px, 2), "stop_px": 0, "status": "SKIPPED", "note": "Budget < 1 share"})
        return

    buy_req = MarketOrderRequest(symbol=sym, qty=qty, side=OrderSide.BUY, time_in_force=TimeInForce.DAY)
    buy_order = trading_client.submit_order(buy_req)
    print(f"[{now_et().strftime('%H:%M:%S')}] BUY submitted: {qty} {sym} (Order ID: {buy_order.id})")

    entry_px = est_px
    for _ in range(15):
        time.sleep(2)
        ord_status = trading_client.get_order_by_id(buy_order.id)
        if ord_status.filled_avg_price:
            entry_px = float(ord_status.filled_avg_price)
            break

    stop_px = round(entry_px * (1.0 - STOP_LOSS_PCT), 2)
    stop_req = StopOrderRequest(symbol=sym, qty=qty, side=OrderSide.SELL, stop_price=stop_px, time_in_force=TimeInForce.DAY)
    stop_order = trading_client.submit_order(stop_req)
    print(f"[{now_et().strftime('%H:%M:%S')}] Filled ~${entry_px:.2f} | Attached -{STOP_LOSS_PCT * 100:g}% STOP @ ${stop_px:.2f} (Order ID: {stop_order.id})")

    log_row({"date": str(today_date), "symbol": sym, "pre_gap_pct": round(gap_pct, 2), "open_px": round(open_px, 2), "dipped": True, "qty": qty, "entry_px": round(entry_px, 2), "stop_px": stop_px, "status": "ENTERED", "note": f"buy={buy_order.id}"})

    wait_until(EXIT_TIME)
    try:
        positions = [p for p in trading_client.get_all_positions() if p.symbol == sym]
        if positions:
            print(f"[{now_et().strftime('%H:%M:%S')}] EOD exit: cancelling open orders and closing {sym}...")
            trading_client.cancel_orders()
            time.sleep(2)
            trading_client.close_position(sym)
            print(f"[{now_et().strftime('%H:%M:%S')}] Closed {sym} EOD.")
        else:
            print(f"[{now_et().strftime('%H:%M:%S')}] {sym} already closed (likely stopped out intraday).")
    except Exception as e:
        print(f"Error closing {sym} at EOD: {e}")

if __name__ == "__main__":
    run_today()
