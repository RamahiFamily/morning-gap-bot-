import os
import json
import urllib.request
from datetime import datetime, timedelta
from zoneinfo import ZoneInfo
from alpaca.trading.client import TradingClient
from alpaca.trading.requests import GetOrdersRequest
from alpaca.trading.enums import OrderSide, OrderType, QueryOrderStatus

ET = ZoneInfo("America/New_York")

APCA_API_KEY_ID = os.environ.get("APCA_API_KEY_ID") or os.environ["ALPACA_API_KEY"]
APCA_API_SECRET_KEY = os.environ.get("APCA_API_SECRET_KEY") or os.environ["ALPACA_API_SECRET"]
SUPABASE_URL = os.environ.get("SUPABASE_URL", "").strip().rstrip("/")
SUPABASE_SERVICE_ROLE_KEY = os.environ.get("SUPABASE_SERVICE_ROLE_KEY", "").strip()

if not SUPABASE_URL or not SUPABASE_SERVICE_ROLE_KEY:
    raise RuntimeError("SUPABASE_URL and SUPABASE_SERVICE_ROLE_KEY must be set.")

trading_client = TradingClient(APCA_API_KEY_ID, APCA_API_SECRET_KEY, paper=True)


def get_existing_trades():
    url = f"{SUPABASE_URL}/rest/v1/paper_trades?select=trade_date,symbol,entered"
    req = urllib.request.Request(
        url,
        headers={
            "apikey": SUPABASE_SERVICE_ROLE_KEY,
            "Authorization": f"Bearer {SUPABASE_SERVICE_ROLE_KEY}",
        },
        method="GET",
    )
    with urllib.request.urlopen(req, timeout=10) as resp:
        rows = json.loads(resp.read().decode("utf-8", errors="replace"))
    return {(r.get("trade_date"), r.get("symbol")) for r in rows if r.get("entered")}


def insert_trade(payload):
    url = f"{SUPABASE_URL}/rest/v1/paper_trades"
    req = urllib.request.Request(
        url,
        data=json.dumps(payload).encode("utf-8"),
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
            print(f"[Backfill] Unexpected HTTP {resp.status} for {payload['symbol']}")


def main(days=30):
    existing = get_existing_trades()
    after_dt = datetime.now(ET) - timedelta(days=days)
    orders = trading_client.get_orders(
        filter=GetOrdersRequest(status=QueryOrderStatus.CLOSED, after=after_dt, limit=500)
    )

    buys = {}
    sells = {}
    for o in orders:
        if not o.filled_avg_price or not o.filled_at:
            continue
        trade_date = o.filled_at.astimezone(ET).date().isoformat()
        sym = o.symbol
        if o.side == OrderSide.BUY:
            buys.setdefault(sym, []).append((o.filled_at, trade_date, o))
        elif o.side == OrderSide.SELL:
            sells.setdefault(sym, []).append((o.filled_at, trade_date, o))

    inserted = 0
    for sym, buy_list in buys.items():
        buy_list.sort(key=lambda x: x[0])
        sell_list = sorted(sells.get(sym, []), key=lambda x: x[0])

        for buy_at, trade_date, buy_o in buy_list:
            if (trade_date, sym) in existing:
                continue

            # Find the first sell order after this buy
            matched_sell = None
            for idx, (sell_at, _, sell_o) in enumerate(sell_list):
                if sell_at >= buy_at:
                    matched_sell = sell_o
                    sell_list.pop(idx)
                    break

            entry_px = round(float(buy_o.filled_avg_price), 2)
            qty = int(float(buy_o.filled_qty or buy_o.qty or 0))
            payload = {
                "trade_date": trade_date,
                "symbol": sym,
                "gap_pct": 0.0,
                "entered": True,
                "qty": qty,
                "entry_price": entry_px,
                "status": "ENTERED",
                "notes": f"backfilled buy={buy_o.id}",
            }

            if matched_sell:
                exit_px = round(float(matched_sell.filled_avg_price), 2)
                status = "STOPPED_OUT" if matched_sell.order_type == OrderType.STOP else "CLOSED_MANUAL"
                payload["exit_price"] = exit_px
                payload["status"] = status
                payload["notes"] = f"backfilled buy={buy_o.id} | sell={matched_sell.id}"

            insert_trade(payload)
            existing.add((trade_date, sym))
            inserted += 1
            print(f"[Backfill] Inserted {trade_date} {sym}: {payload['status']} (entry={entry_px}, exit={payload.get('exit_price')})")

    print(f"[Backfill] Done. Inserted {inserted} missing trade(s).")


if __name__ == "__main__":
    main()
