"""
src/cosmic_ws_adapter.py
Single-connection multi-expiry WebSocket adapter for wss://cosmic.trade/v1/public/stream.
Normalizes snapshot + update frames into the 25-column Cosmic DuckDB/Parquet schema.
"""

import argparse
import asyncio
import json
import sys
import time
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from typing import Any

import websockets

BASE_DIR = Path(__file__).resolve().parent.parent
if str(BASE_DIR) not in sys.path:
    sys.path.insert(0, str(BASE_DIR))

from fetch_option_chain import DuckDBClient  # noqa: E402

WS_PUBLIC_STREAM_URL = "wss://cosmic.trade/v1/public/stream"
DEFAULT_CONTRACT_SIZE = 0.001


def _to_float(val: Any, default: float | None = None) -> float | None:
    if val is None or val == "":
        return default
    try:
        return float(val)
    except (ValueError, TypeError):
        return default


def build_candidate_expiry_codes(ref_date: date | None = None, days_ahead: int = 120) -> list[str]:
    """Generate candidate DDMMYY expiry codes (daily 21d + Thu/Fri/month-ends)."""
    start = ref_date or datetime.now(timezone.utc).date()
    dates: set[date] = set()
    for i in range(min(21, days_ahead)):
        dates.add(start + timedelta(days=i))
    for i in range(21, days_ahead + 1):
        d = start + timedelta(days=i)
        if d.weekday() in (3, 4) or (d + timedelta(days=1)).day == 1:
            dates.add(d)
    return [d.strftime("%d%m%y") for d in sorted(dates)]


def format_expiry_iso(header: dict[str, Any]) -> str:
    """Convert WS header expiryAt (ms) to UTC ISO string, falling back to expiry code."""
    expiry_at = header.get("expiryAt")
    if expiry_at is not None:
        try:
            return datetime.fromtimestamp(float(expiry_at) / 1000.0, tz=timezone.utc).isoformat()
        except (ValueError, TypeError, OSError):
            pass
    return str(header.get("expiry", "UNKNOWN"))


class ChainStateBuffer:
    """Maintains merged snapshot + incremental update state per (underlying, expiry, strike)."""

    def __init__(self, contract_size: float = DEFAULT_CONTRACT_SIZE):
        self.contract_size = contract_size
        self.channels: dict[str, dict[str, Any]] = {}
        self.gaps_detected: int = 0

    def apply_message(self, channel: str, data: dict[str, Any]) -> bool:
        """Apply a snapshot or update payload. Returns True if state was updated."""
        op = data.get("op")
        u_raw = data.get("u")
        u_val = int(u_raw) if u_raw is not None else 0

        if op == "snapshot" or channel not in self.channels:
            strikes: dict[float, dict[str, Any]] = {}
            for row in data.get("rows", []):
                s = _to_float(row.get("strike"))
                if s is not None:
                    strikes[s] = row
            self.channels[channel] = {
                "header": {k: v for k, v in data.items() if k != "rows"},
                "last_u": u_val,
                "strikes": strikes,
            }
            return True

        if op == "update":
            state = self.channels[channel]
            prev_u_raw = data.get("prevU")
            prev_u = int(prev_u_raw) if prev_u_raw is not None else None
            if u_val and u_val <= state["last_u"]:
                return False  # Ignore stale/out-of-order update
            if prev_u is not None and prev_u != state["last_u"]:
                self.gaps_detected += 1

            state["header"] = {k: v for k, v in data.items() if k != "rows"}
            state["last_u"] = u_val or state["last_u"]
            for row in data.get("rows", []):
                s = _to_float(row.get("strike"))
                if s is None:
                    continue
                existing = state["strikes"].get(s, {"strike": row.get("strike")})
                merged = dict(existing)
                for side_key in ("call", "put"):
                    if side_key in row and isinstance(row[side_key], dict):
                        merged[side_key] = row[side_key]
                state["strikes"][s] = merged
            return True

        return False

    def to_records(self, cycle_id: int, captured_at: datetime | None = None) -> list[tuple]:
        """Convert current merged chain state into 25-column DuckDB tuples."""
        ts = captured_at or datetime.now(timezone.utc)
        lot_mult = 1.0 / self.contract_size if self.contract_size > 0 else 1000.0
        records: list[tuple] = []

        for ch in sorted(self.channels):
            state = self.channels[ch]
            header = state["header"]
            underlying = str(header.get("underlying", "")).upper()
            expiry_iso = format_expiry_iso(header)
            expiry_code = str(header.get("expiry", ""))

            for strike_val in sorted(state["strikes"]):
                row = state["strikes"][strike_val]
                for side_key in ("call", "put"):
                    contract = row.get(side_key)
                    if not contract or not isinstance(contract, dict):
                        continue
                    symbol = contract.get("symbol")
                    if not symbol:
                        continue

                    mark = _to_float(contract.get("mark"), 0.0) or 0.0
                    best_bid = _to_float(contract.get("bid"))
                    best_ask = _to_float(contract.get("ask"))
                    spread = (
                        round(best_ask - best_bid, 4)
                        if (best_bid is not None and best_ask is not None)
                        else None
                    )

                    bid_qty = _to_float(contract.get("bidQty"))
                    ask_qty = _to_float(contract.get("askQty"))
                    top_bid_lots = round(bid_qty * lot_mult, 2) if bid_qty is not None else 0.0
                    top_ask_lots = round(ask_qty * lot_mult, 2) if ask_qty is not None else 0.0
                    bid_depth_usd = (
                        round(best_bid * bid_qty, 2)
                        if (best_bid is not None and bid_qty is not None)
                        else 0.0
                    )
                    ask_depth_usd = (
                        round(best_ask * ask_qty, 2)
                        if (best_ask is not None and ask_qty is not None)
                        else 0.0
                    )

                    extra_json = json.dumps(
                        {
                            "source": "ws_chain_v1",
                            "u": header.get("u"),
                            "expiry_code": expiry_code,
                            "indexPrice": header.get("indexPrice"),
                            "atmIv": header.get("atmIv"),
                            "bid": contract.get("bid"),
                            "bidQty": contract.get("bidQty"),
                            "ask": contract.get("ask"),
                            "askQty": contract.get("askQty"),
                            "bidIv": contract.get("bidIv"),
                            "askIv": contract.get("askIv"),
                            "oi": contract.get("oi"),
                            "volume24h": contract.get("volume24h"),
                            "last": contract.get("last"),
                            "markSource": contract.get("markSource"),
                        }
                    )

                    records.append(
                        (
                            ts,
                            cycle_id,
                            underlying,
                            expiry_iso,
                            symbol,
                            strike_val,
                            side_key.upper(),
                            mark,
                            best_bid,
                            best_ask,
                            spread,
                            top_bid_lots,
                            top_ask_lots,
                            top_bid_lots,  # bid_depth_lots (top-of-book in WS chain)
                            top_ask_lots,  # ask_depth_lots (top-of-book in WS chain)
                            bid_depth_usd,
                            ask_depth_usd,
                            _to_float(contract.get("markIv"), 0.0) or 0.0,
                            _to_float(contract.get("delta"), 0.0) or 0.0,
                            _to_float(contract.get("gamma"), 0.0) or 0.0,
                            _to_float(contract.get("vega"), 0.0) or 0.0,
                            _to_float(contract.get("theta"), 0.0) or 0.0,
                            1 if best_bid is not None else 0,
                            1 if best_ask is not None else 0,
                            extra_json,
                        )
                    )
        return records


async def run_ws_collector(
    db_path: Path,
    underlyings: list[str],
    duration_seconds: float = 12.0,
    flush_interval: float = 5.0,
    export_parquet_path: Path | None = None,
    ws_url: str = WS_PUBLIC_STREAM_URL,
) -> dict[str, Any]:
    """Connects to Cosmic WS, discovers active expiries, buffers snapshots/updates, and exports Parquet."""
    conn = DuckDBClient(db_path)
    buffer = ChainStateBuffer()
    candidates = build_candidate_expiry_codes()
    subscribed_channels: list[str] = []
    cycle_id = 0
    total_inserted = 0
    deadline = time.monotonic() + duration_seconds
    next_flush = time.monotonic() + min(flush_interval, max(2.0, duration_seconds * 0.5))

    try:
        while time.monotonic() < deadline:
            try:
                async with websockets.connect(ws_url, origin="https://cosmic.trade") as ws:
                    raw_hello = await asyncio.wait_for(ws.recv(), timeout=10.0)
                    hello = json.loads(raw_hello)
                    limits = hello.get("params", {}).get("limits", {})
                    burst = min(int(limits.get("subscribeBurst", 100)), 90)

                    all_cands = [f"options.chain.{u.strip().upper()}.{d}" for u in underlyings for d in candidates]
                    subscribed_channels.clear()
                    for idx in range(0, len(all_cands), burst):
                        batch = all_cands[idx : idx + burst]
                        await ws.send(
                            json.dumps(
                                {
                                    "id": f"disc_{idx}",
                                    "method": "subscribe",
                                    "params": {"channels": batch},
                                }
                            )
                        )

                    while time.monotonic() < deadline:
                        remaining = max(0.2, min(1.5, deadline - time.monotonic()))
                        try:
                            raw = await asyncio.wait_for(ws.recv(), timeout=remaining)
                        except asyncio.TimeoutError:
                            if time.monotonic() >= next_flush:
                                recs = buffer.to_records(cycle_id + 1)
                                if recs:
                                    cycle_id += 1
                                    conn.insert_records(recs)
                                    total_inserted += len(recs)
                                next_flush = time.monotonic() + flush_interval
                            continue

                        if isinstance(raw, bytes):
                            continue
                        msg = json.loads(raw)
                        if msg.get("method") == "ping":
                            await ws.send(json.dumps({"id": msg.get("id", "pong"), "method": "pong"}))
                            continue
                        if "id" in msg and "result" in msg:
                            subscribed_channels.extend(msg["result"].get("subscribed", []))
                            continue
                        if msg.get("method") == "subscription":
                            params = msg.get("params", {})
                            ch = params.get("channel", "")
                            data = params.get("data", {})
                            buffer.apply_message(ch, data)

                        if time.monotonic() >= next_flush:
                            recs = buffer.to_records(cycle_id + 1)
                            if recs:
                                cycle_id += 1
                                conn.insert_records(recs)
                                total_inserted += len(recs)
                            next_flush = time.monotonic() + flush_interval
            except Exception as e:
                if time.monotonic() >= deadline:
                    break
                print(f"[!] WS reconnect after error: {e}")
                await asyncio.sleep(1.0)

        # Final flush if nothing flushed yet
        if total_inserted == 0:
            recs = buffer.to_records(cycle_id + 1)
            if recs:
                cycle_id += 1
                conn.insert_records(recs)
                total_inserted += len(recs)

        summary: dict[str, Any] = {
            "subscribed_channels": sorted(set(subscribed_channels)),
            "active_channels": sorted(buffer.channels.keys()),
            "cycles_flushed": cycle_id,
            "total_inserted": total_inserted,
            "gaps_detected": buffer.gaps_detected,
            "parquet_rows": 0,
            "parquet_bytes": 0,
        }

        if export_parquet_path is not None:
            rows, size = conn.export_parquet(export_parquet_path)
            summary["parquet_rows"] = rows
            summary["parquet_bytes"] = size

        return summary
    finally:
        conn.close()


def main():
    parser = argparse.ArgumentParser(description="Cosmic WS Single-Connection Multi-Expiry Collector")
    parser.add_argument("--underlying", default="BTC,ETH", help="Comma-separated underlyings")
    parser.add_argument("--duration", type=float, default=12.0, help="Run duration in seconds")
    parser.add_argument("--flush-interval", type=float, default=5.0, help="DuckDB flush interval seconds")
    parser.add_argument("--db-path", type=Path, required=True, help="DuckDB output path")
    parser.add_argument("--export-parquet", type=Path, default=None, help="Parquet export path")
    args = parser.parse_args()

    assets = [u.strip().upper() for u in args.underlying.split(",") if u.strip()]
    res = asyncio.run(
        run_ws_collector(
            db_path=args.db_path,
            underlyings=assets,
            duration_seconds=args.duration,
            flush_interval=args.flush_interval,
            export_parquet_path=args.export_parquet,
        )
    )
    print(json.dumps(res, indent=2))


if __name__ == "__main__":
    main()
