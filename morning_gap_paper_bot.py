import os
import csv
import json
import time
import urllib.error
import urllib.request
from datetime import datetime, time as dtime, timedelta
from pathlib import Path
from zoneinfo import ZoneInfo

from alpaca.trading.client import TradingClient
from alpaca.trading.requests import MarketOrderRequest, StopOrderRequest, GetOrdersRequest, GetCalendarRequest
from alpaca.trading.enums import OrderSide, TimeInForce, QueryOrderStatus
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
MIN_PRICE = 0.0                         # Capture any positive stock price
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

def build_supabase_payload(row_dict, entered=None, exit_price=None):
    """Map local CSV row keys to the Supabase paper_trades table columns."""
    status = row_dict.get("status", "")
    if entered is None:
        entered = status in ("ENTERED", "CLOSED_EOD", "STOPPED_OUT") or int(row_dict.get("qty") or 0) > 0
    payload = {
        "trade_date": row_dict.get("date"),
        "symbol": row_dict.get("symbol"),
        "gap_pct": float(row_dict.get("pre_gap_pct") or 0),
        "status": status,
        "entered": bool(entered),
        "qty": int(row_dict.get("qty") or 0),
        "entry_price": float(row_dict.get("entry_px") or 0),
        "notes": row_dict.get("note") or "",
    }
    if exit_price is not None:
        payload["exit_price"] = float(exit_price)
    elif row_dict.get("exit_px") not in (None, "", 0, 0.0):
        payload["exit_price"] = float(row_dict["exit_px"])
    return payload


def log_to_supabase(row_dict, entered=None, exit_price=None):
    """POST a scan/trade/skip row to Supabase paper_trades without crashing the bot on error.

    Returns the inserted row id if returned by Supabase, otherwise None.
    """
    if not SUPABASE_URL or not SUPABASE_SERVICE_ROLE_KEY:
        print("[Supabase] Skipping log: SUPABASE_URL or SUPABASE_SERVICE_ROLE_KEY not configured.")
        return None
    try:
        url = f"{SUPABASE_URL}/rest/v1/paper_trades"
        supa_payload = build_supabase_payload(row_dict, entered=entered, exit_price=exit_price)
        payload = json.dumps(supa_payload).encode("utf-8")
        req = urllib.request.Request(
            url,
            data=payload,
            headers={
                "apikey": SUPABASE_SERVICE_ROLE_KEY,
                "Authorization": f"Bearer {SUPABASE_SERVICE_ROLE_KEY}",
                "Content-Type": "application/json",
                "Prefer": "return=representation",
            },
            method="POST",
        )
        with urllib.request.urlopen(req, timeout=10) as resp:
            if resp.status >= 300:
                print(f"[Supabase] Unexpected HTTP status {resp.status}")
                return None
            body = resp.read().decode("utf-8", errors="replace").strip()
            if body:
                try:
                    data = json.loads(body)
                    if isinstance(data, list) and data and isinstance(data[0], dict):
                        row_id = data[0].get("id")
                        print(f"[Supabase] Logged {supa_payload.get('status')} for {supa_payload.get('symbol')} (id={row_id})")
                        return row_id
                except Exception:
                    pass
            print(f"[Supabase] Logged {supa_payload.get('status')} for {supa_payload.get('symbol')}")
    except urllib.error.HTTPError as e:
        err_body = ""
        try:
            err_body = e.read().decode("utf-8", errors="replace").strip()
        except Exception:
            pass
        print(f"[Supabase] HTTP error {e.code} logging row: {err_body or e.reason}")
    except Exception as e:
        print(f"[Supabase] Failed to log row (continuing bot): {e}")
    return None


def update_supabase_exit(row_id, trade_date, symbol, exit_price, status, note=""):
    """PATCH an entered paper_trades row with its exit price and final status."""
    if not SUPABASE_URL or not SUPABASE_SERVICE_ROLE_KEY:
        print("[Supabase] Skipping exit update: SUPABASE_URL or SUPABASE_SERVICE_ROLE_KEY not configured.")
        return
    try:
        if row_id is not None:
            query = f"id=eq.{row_id}"
        else:
            query = f"trade_date=eq.{trade_date}&symbol=eq.{symbol}&entered=eq.true"
        url = f"{SUPABASE_URL}/rest/v1/paper_trades?{query}"
        patch_body = {"status": status}
        if exit_price is not None:
            patch_body["exit_price"] = float(exit_price)
        if note:
            patch_body["notes"] = note
        req = urllib.request.Request(
            url,
            data=json.dumps(patch_body).encode("utf-8"),
            headers={
                "apikey": SUPABASE_SERVICE_ROLE_KEY,
                "Authorization": f"Bearer {SUPABASE_SERVICE_ROLE_KEY}",
                "Content-Type": "application/json",
                "Prefer": "return=minimal",
            },
            method="PATCH",
        )
        with urllib.request.urlopen(req, timeout=10) as resp:
            if resp.status >= 300:
                print(f"[Supabase] Unexpected HTTP status {resp.status} updating exit")
            else:
                print(f"[Supabase] Updated exit for {symbol}: {status} @ {exit_price}")
    except urllib.error.HTTPError as e:
        err_body = ""
        try:
            err_body = e.read().decode("utf-8", errors="replace").strip()
        except Exception:
            pass
        print(f"[Supabase] HTTP error {e.code} updating exit: {err_body or e.reason}")
    except Exception as e:
        print(f"[Supabase] Failed to update exit (continuing bot): {e}")


def log_row(row_dict):
    file_exists = os.path.exists(LOG_FILE)
    fields = ["date", "symbol", "pre_gap_pct", "open_px", "dipped", "qty", "entry_px", "stop_px", "status", "note"]
    with open(LOG_FILE, "a", newline="") as f:
        w = csv.DictWriter(f, fieldnames=fields)
        if not file_exists:
            w.writeheader()
        w.writerow(row_dict)
    return log_to_supabase(row_dict)

def wait_until(target_time):
    while True:
        cur = now_et()
        if cur.time() >= target_time:
            return
        time.sleep(10)

def select_active_feed(sample_symbol="SPY"):
    """Test whether DataFeed.SIP is authorized once; fall back to DataFeed.IEX cleanly."""
    try:
        stock_client.get_stock_snapshot(
            StockSnapshotRequest(symbol_or_symbols=[sample_symbol], feed=DataFeed.SIP)
        )
        print(f"[{now_et().strftime('%H:%M:%S')}] [Feed] DataFeed.SIP authorized — using SIP.")
        return DataFeed.SIP
    except (AttributeError, TypeError):
        raise
    except Exception as e:
        print(f"[{now_et().strftime('%H:%M:%S')}] [Feed] DataFeed.SIP unavailable ({e}) — falling back to DataFeed.IEX.")
        return DataFeed.IEX


def _fetch_snapshots_with_bisect(batch, active_feed, err_state, max_errors=5):
    """Fetch snapshots for a batch; bisect on error to isolate invalid symbols."""
    try:
        return stock_client.get_stock_snapshot(
            StockSnapshotRequest(symbol_or_symbols=batch, feed=active_feed)
        )
    except (AttributeError, TypeError):
        raise
    except Exception as e:
        err_msg = str(e)
        is_rate_limit = "429" in err_msg or "rate limit" in err_msg.lower()
        if is_rate_limit:
            err_state["failed_batches"] += 1
            if err_state["printed"] < max_errors:
                print(f"[{now_et().strftime('%H:%M:%S')}] [Scan] Rate limit on batch of {len(batch)}: {err_msg}")
                err_state["printed"] += 1
            time.sleep(1.0)
            try:
                return stock_client.get_stock_snapshot(
                    StockSnapshotRequest(symbol_or_symbols=batch, feed=active_feed)
                )
            except (AttributeError, TypeError):
                raise
            except Exception as e2:
                if err_state["printed"] < max_errors:
                    print(f"[{now_et().strftime('%H:%M:%S')}] [Scan] Retry failed for batch of {len(batch)}: {e2}")
                    err_state["printed"] += 1
                return {}

        if len(batch) == 1:
            err_state["bad_symbols"] += 1
            if err_state["printed"] < max_errors:
                print(f"[{now_et().strftime('%H:%M:%S')}] [Scan] Skipping invalid symbol {batch[0]}: {err_msg}")
                err_state["printed"] += 1
            return {}

        mid = len(batch) // 2
        if err_state["printed"] < max_errors and len(batch) == BATCH_SIZE:
            print(f"[{now_et().strftime('%H:%M:%S')}] [Scan] Batch of {len(batch)} failed ({err_msg}); bisecting to isolate bad symbols.")
            err_state["printed"] += 1
        left = _fetch_snapshots_with_bisect(batch[:mid], active_feed, err_state, max_errors)
        right = _fetch_snapshots_with_bisect(batch[mid:], active_feed, err_state, max_errors)
        merged = {}
        if left:
            merged.update(left)
        if right:
            merged.update(right)
        return merged


def _to_et(ts):
    if ts is None:
        return None
    if ts.tzinfo is None:
        ts = ts.replace(tzinfo=ZoneInfo("UTC"))
    return ts.astimezone(ET)


def get_previous_trading_day(today_date):
    """Determine the actual previous trading day using Alpaca's calendar (fallback to most recent weekday)."""
    try:
        cal = trading_client.get_calendar(
            GetCalendarRequest(
                start=today_date - timedelta(days=10),
                end=today_date - timedelta(days=1),
            )
        )
        if cal:
            d = cal[-1].date
            if isinstance(d, str):
                return datetime.strptime(d, "%Y-%m-%d").date()
            if isinstance(d, datetime):
                return d.date()
            return d
    except Exception as e:
        print(f"[{now_et().strftime('%H:%M:%S')}] [Calendar] Could not fetch calendar ({e}); falling back to most recent weekday.")
    d = today_date - timedelta(days=1)
    while d.weekday() >= 5:
        d -= timedelta(days=1)
    return d


def get_top_premarket_gainer(active_feed):
    """Bypass pydantic TXSE bug by calling raw /assets endpoint."""
    assets = trading_client.get("/assets", data={"asset_class": "us_equity", "status": "active"})
    symbols = [
        a["symbol"] for a in assets
        if a.get("tradable")
        and a.get("exchange") in ("NASDAQ", "NYSE", "ARCA")
        and a.get("symbol", "").isalpha()
        and len(a.get("symbol", "")) <= 5
    ]
    scan_now = now_et()
    today_date = scan_now.date()
    premarket_start = datetime.combine(today_date, dtime(4, 0), tzinfo=ET)
    trade_cutoff = max(premarket_start, scan_now - timedelta(minutes=30))
    prev_trading_day = get_previous_trading_day(today_date)

    print(
        f"[{scan_now.strftime('%H:%M:%S')}] Scanning {len(symbols)} tickers on {active_feed.value.upper()} "
        f"for +{MIN_GAP_PCT}% pre-market gappers (prev trading day: {prev_trading_day}, trade cutoff: {trade_cutoff.strftime('%H:%M:%S')} ET)..."
    )

    best = None
    valid_snapshots = 0
    skipped_stale_trade = 0
    skipped_stale_ref_bar = 0
    cleared_min_price = 0
    cleared_min_gap = 0
    err_state = {"printed": 0, "failed_batches": 0, "bad_symbols": 0}

    for i in range(0, len(symbols), BATCH_SIZE):
        batch = symbols[i : i + BATCH_SIZE]
        snaps = _fetch_snapshots_with_bisect(batch, active_feed, err_state)
        if not snaps:
            continue
        for sym, snap in snaps.items():
            if not snap or not snap.latest_trade:
                continue
            valid_snapshots += 1

            trade_ts_et = _to_et(getattr(snap.latest_trade, "timestamp", None))
            if trade_ts_et is None or trade_ts_et.date() != today_date or trade_ts_et < trade_cutoff:
                skipped_stale_trade += 1
                continue

            daily_bar = getattr(snap, "daily_bar", None)
            prev_bar = getattr(snap, "previous_daily_bar", None)
            daily_ts_et = _to_et(getattr(daily_bar, "timestamp", None)) if daily_bar else None
            prev_ts_et = _to_et(getattr(prev_bar, "timestamp", None)) if prev_bar else None

            if daily_bar and daily_ts_et and daily_ts_et.date() == prev_trading_day:
                pclose = float(daily_bar.close)
                ref_bar_date = daily_ts_et.date()
            elif prev_bar and prev_ts_et and prev_ts_et.date() == prev_trading_day:
                pclose = float(prev_bar.close)
                ref_bar_date = prev_ts_et.date()
            else:
                skipped_stale_ref_bar += 1
                continue

            last_px = float(snap.latest_trade.price)
            if last_px <= 0 or last_px < MIN_PRICE or pclose <= 0:
                continue
            cleared_min_price += 1
            gap_pct = (last_px / pclose - 1.0) * 100.0
            if gap_pct >= MIN_GAP_PCT:
                cleared_min_gap += 1
                if best is None or gap_pct > best["gap_pct"]:
                    best = {
                        "symbol": sym,
                        "gap_pct": gap_pct,
                        "last_px": last_px,
                        "pclose": pclose,
                        "trade_ts_et": trade_ts_et,
                        "ref_bar_date": ref_bar_date,
                    }
        time.sleep(0.05)

    print(
        f"[{now_et().strftime('%H:%M:%S')}] [Scan Summary] Feed: {active_feed.value.upper()} | "
        f"Requested: {len(symbols)} | Valid snapshots: {valid_snapshots} | "
        f"Skipped stale trade: {skipped_stale_trade} | Skipped stale ref bar: {skipped_stale_ref_bar} | "
        f"Cleared MIN_PRICE (${MIN_PRICE:g}): {cleared_min_price} | "
        f"Cleared MIN_GAP_PCT (+{MIN_GAP_PCT:g}%): {cleared_min_gap} | "
        f"Failed batches: {err_state['failed_batches']} | Bad symbols: {err_state['bad_symbols']}"
    )
    if best:
        print(
            f"[{now_et().strftime('%H:%M:%S')}] [Winner] {best['symbol']} +{best['gap_pct']:.2f}% "
            f"| Last: ${best['last_px']:.2f} @ {best['trade_ts_et'].strftime('%Y-%m-%d %H:%M:%S ET')} "
            f"| Ref Close: ${best['pclose']:.2f} ({best['ref_bar_date']})"
        )
    return best

def check_dip_below_open(sym, today_date, active_feed):
    """Fetch 1m RTH bars from 9:30 to 9:59 ET and verify if low dipped below 9:30 open."""
    try:
        req = StockBarsRequest(
            symbol_or_symbols=sym,
            timeframe=TimeFrame(1, TimeFrameUnit.Minute),
            start=datetime.combine(today_date, MARKET_OPEN, tzinfo=ET),
            end=datetime.combine(today_date, ENTRY_TIME, tzinfo=ET),
            feed=active_feed,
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

def cancel_orders_for_symbol(sym):
    """Cancel only open orders scoped to the given symbol."""
    try:
        open_orders = trading_client.get_orders(
            filter=GetOrdersRequest(status=QueryOrderStatus.OPEN, symbols=[sym])
        )
        for o in open_orders:
            trading_client.cancel_order_by_id(o.id)
    except Exception as e:
        print(f"[{now_et().strftime('%H:%M:%S')}] Error cancelling open orders for {sym}: {e}")


def get_exit_datetime(clock, today_date):
    """Return the earlier of EXIT_TIME (15:45 ET) or 15 minutes before Alpaca's next_close."""
    default_exit_dt = datetime.combine(today_date, EXIT_TIME, tzinfo=ET)
    next_close_et = clock.next_close.astimezone(ET) if getattr(clock, "next_close", None) else None
    if next_close_et and next_close_et.date() == today_date:
        early_exit_dt = next_close_et - timedelta(minutes=15)
        return min(default_exit_dt, early_exit_dt), next_close_et
    return default_exit_dt, next_close_et


def reconcile_open_trades():
    """Sync any ENTERED rows in Supabase that are no longer open in Alpaca."""
    if not SUPABASE_URL or not SUPABASE_SERVICE_ROLE_KEY:
        return
    try:
        url = f"{SUPABASE_URL}/rest/v1/paper_trades?entered=eq.true&status=eq.ENTERED&select=id,trade_date,symbol"
        req = urllib.request.Request(
            url,
            headers={
                "apikey": SUPABASE_SERVICE_ROLE_KEY,
                "Authorization": f"Bearer {SUPABASE_SERVICE_ROLE_KEY}",
            },
            method="GET",
        )
        with urllib.request.urlopen(req, timeout=10) as resp:
            if resp.status >= 300:
                return
            open_rows = json.loads(resp.read().decode("utf-8", errors="replace"))
        if not open_rows:
            return

        open_symbols = {p.symbol for p in trading_client.get_all_positions()}
        for row in open_rows:
            sym = row.get("symbol")
            if not sym or sym in open_symbols:
                continue
            exit_px = None
            try:
                closed_orders = trading_client.get_orders(
                    filter=GetOrdersRequest(status=QueryOrderStatus.CLOSED, symbols=[sym])
                )
                for o in closed_orders:
                    if o.side == OrderSide.SELL and o.filled_avg_price:
                        exit_px = round(float(o.filled_avg_price), 2)
                        break
            except Exception as e:
                print(f"[Reconcile] Could not fetch closed sell order for {sym}: {e}")
            update_supabase_exit(
                row.get("id"),
                row.get("trade_date"),
                sym,
                exit_px,
                "CLOSED_MANUAL",
                note="reconciled closed position",
            )
    except Exception as e:
        print(f"[Reconcile] Failed to reconcile open trades: {e}")


def run_today():
    reconcile_open_trades()
    try:
        import backfill_supabase
        backfill_supabase.main()
    except Exception as e:
        print(f"[Backfill] Skipped: {e}")
    cur_et = now_et()
    today_date = cur_et.date()
    clock = trading_client.get_clock()

    next_open_et = clock.next_open.astimezone(ET) if getattr(clock, "next_open", None) else None
    if not clock.is_open and next_open_et and next_open_et.date() != today_date:
        print(
            f"[{cur_et.strftime('%H:%M:%S')}] Market is closed all day today ({today_date}). "
            f"Next open: {next_open_et.strftime('%Y-%m-%d %H:%M ET')}. Aborting cleanly."
        )
        return

    if cur_et.time() >= MARKET_OPEN:
        print(
            f"[{cur_et.strftime('%H:%M:%S')}] Past {MARKET_OPEN.strftime('%H:%M')} ET morning window "
            f"(current ET: {cur_et.strftime('%H:%M:%S')}). Aborting cleanly."
        )
        return

    acct = trading_client.get_account()
    equity = float(acct.equity)
    print(f"[{now_et().strftime('%H:%M:%S')}] Connected to Alpaca Paper | Equity: ${equity:,.2f}")

    exit_dt, next_close_et = get_exit_datetime(clock, today_date)
    if next_close_et:
        print(f"[{now_et().strftime('%H:%M:%S')}] Scheduled EOD exit: {exit_dt.strftime('%H:%M')} ET (market close: {next_close_et.strftime('%H:%M')} ET)")
    else:
        print(f"[{now_et().strftime('%H:%M:%S')}] Scheduled EOD exit: {exit_dt.strftime('%H:%M')} ET")

    active_feed = select_active_feed()

    wait_until(SCAN_TIME)

    top = get_top_premarket_gainer(active_feed)
    if not top:
        print(f"No ticker met the +{MIN_GAP_PCT:g}% pre-market gap filter today.")
        log_row({"date": str(today_date), "symbol": "NONE", "pre_gap_pct": 0, "open_px": 0, "dipped": False, "qty": 0, "entry_px": 0, "stop_px": 0, "status": "SKIPPED", "note": f"No {MIN_GAP_PCT:g}%+ gapper"})
        return

    sym = top["symbol"]
    gap_pct = top["gap_pct"]
    print(f"[{now_et().strftime('%H:%M:%S')}] #1 Pre-Market Gainer: {sym} (+{gap_pct:.1f}% | Last: ${top['last_px']:.2f})")

    wait_until(ENTRY_TIME)
    dipped, open_px, min_low = check_dip_below_open(sym, today_date, active_feed)
    print(f"[{now_et().strftime('%H:%M:%S')}] {sym} Open: ${open_px:.2f} | Min Low (9:30-10:00): ${min_low:.2f} | Dip<Open: {dipped}")

    if not dipped:
        print(f"Skipping {sym} — did not dip below 9:30 open.")
        log_row({"date": str(today_date), "symbol": sym, "pre_gap_pct": round(gap_pct, 2), "open_px": round(open_px, 2), "dipped": False, "qty": 0, "entry_px": 0, "stop_px": 0, "status": "SKIPPED", "note": "No dip below open"})
        return

    acct = trading_client.get_account()
    equity = float(acct.equity)
    budget = equity * ALLOC_PCT

    snap = stock_client.get_stock_snapshot(StockSnapshotRequest(symbol_or_symbols=[sym], feed=active_feed)).get(sym)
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

    supabase_row_id = log_row({"date": str(today_date), "symbol": sym, "pre_gap_pct": round(gap_pct, 2), "open_px": round(open_px, 2), "dipped": True, "qty": qty, "entry_px": round(entry_px, 2), "stop_px": stop_px, "status": "ENTERED", "note": f"buy={buy_order.id}"})

    # Poll intraday until EOD exit time so we update Supabase as soon as the trade closes
    closed_intraday = False
    while now_et().time() < exit_dt.time():
        time.sleep(30)
        try:
            positions = [p for p in trading_client.get_all_positions() if p.symbol == sym]
            if not positions:
                closed_intraday = True
                break
        except Exception as e:
            print(f"[{now_et().strftime('%H:%M:%S')}] Error checking position for {sym}: {e}")

    try:
        positions = [] if closed_intraday else [p for p in trading_client.get_all_positions() if p.symbol == sym]
        if positions:
            print(f"[{now_et().strftime('%H:%M:%S')}] EOD exit: cancelling open orders for {sym} and closing position...")
            cancel_orders_for_symbol(sym)
            time.sleep(2)
            close_order = trading_client.close_position(sym)
            exit_px = None
            if close_order and getattr(close_order, "id", None):
                for _ in range(15):
                    time.sleep(2)
                    c_status = trading_client.get_order_by_id(close_order.id)
                    if c_status.filled_avg_price:
                        exit_px = round(float(c_status.filled_avg_price), 2)
                        break
            update_supabase_exit(
                supabase_row_id,
                str(today_date),
                sym,
                exit_px,
                "CLOSED_EOD",
                note=f"buy={buy_order.id} | closed EOD",
            )
            print(f"[{now_et().strftime('%H:%M:%S')}] Closed {sym} EOD @ {f'${exit_px:.2f}' if exit_px is not None else 'N/A'}.")
        else:
            exit_px = None
            try:
                closed_orders = trading_client.get_orders(
                    filter=GetOrdersRequest(status=QueryOrderStatus.CLOSED, symbols=[sym])
                )
                for o in closed_orders:
                    if o.side == OrderSide.SELL and o.filled_avg_price:
                        exit_px = round(float(o.filled_avg_price), 2)
                        break
            except Exception as e:
                print(f"[{now_et().strftime('%H:%M:%S')}] Could not fetch closed sell order for {sym}: {e}")
            update_supabase_exit(
                supabase_row_id,
                str(today_date),
                sym,
                exit_px,
                "STOPPED_OUT",
                note=f"buy={buy_order.id} | stopped out intraday",
            )
            print(f"[{now_et().strftime('%H:%M:%S')}] {sym} closed intraday (stopped out @ {f'${exit_px:.2f}' if exit_px is not None else 'N/A'}).")
    except Exception as e:
        print(f"Error closing {sym}: {e}")

if __name__ == "__main__":
    run_today()
