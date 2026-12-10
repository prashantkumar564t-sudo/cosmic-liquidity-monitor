"""Unit tests for src/cosmic_ws_adapter.py (snapshot/update merge, schema mapping, zero-row guard)."""

import json
from datetime import date, datetime, timezone
from pathlib import Path

import pytest

from fetch_option_chain import DuckDBClient
from src.cosmic_ws_adapter import ChainStateBuffer, build_candidate_expiry_codes


def test_build_candidate_expiry_codes_non_empty_and_unique():
    codes = build_candidate_expiry_codes(ref_date=date(2026, 12, 10), days_ahead=90)
    assert codes[0] == "101226"
    assert len(codes) == len(set(codes))
    assert "251226" in codes


def test_snapshot_update_merge_and_out_of_order_guard():
    buf = ChainStateBuffer()
    snap = {
        "op": "snapshot",
        "u": "100",
        "underlying": "BTC",
        "expiry": "101226",
        "expiryAt": 1796904000000,
        "indexPrice": "48850.0",
        "atmIv": "0.66",
        "rows": [
            {
                "strike": "48800.0",
                "call": {
                    "symbol": "BTC-10DEC26-48800-C",
                    "mark": "250.5",
                    "markIv": "0.65",
                    "bid": "248.0",
                    "bidQty": "0.5",
                    "ask": "252.0",
                    "askQty": "0.5",
                    "delta": "0.51",
                    "gamma": "0.001",
                    "vega": "12.0",
                    "theta": "-40.0",
                },
                "put": {
                    "symbol": "BTC-10DEC26-48800-P",
                    "mark": "200.0",
                    "markIv": "0.67",
                    "bid": None,
                    "bidQty": None,
                    "ask": None,
                    "askQty": None,
                    "delta": "-0.49",
                },
            }
        ],
    }
    assert buf.apply_message("options.chain.BTC.101226", snap) is True

    # Stale update (u <= 100) must be ignored
    stale = {"op": "update", "u": "99", "prevU": "98", "underlying": "BTC", "expiry": "101226", "rows": []}
    assert buf.apply_message("options.chain.BTC.101226", stale) is False

    # Gap update (prevU != 100) still updates state but increments gaps_detected
    upd = {
        "op": "update",
        "u": "102",
        "prevU": "101",
        "underlying": "BTC",
        "expiry": "101226",
        "expiryAt": 1796904000000,
        "rows": [
            {
                "strike": "48800.0",
                "call": {
                    "symbol": "BTC-10DEC26-48800-C",
                    "mark": "255.0",
                    "markIv": "0.66",
                    "bid": "253.0",
                    "bidQty": "1.0",
                    "ask": "257.0",
                    "askQty": "1.0",
                    "delta": "0.52",
                },
            }
        ],
    }
    assert buf.apply_message("options.chain.BTC.101226", upd) is True
    assert buf.gaps_detected == 1

    recs = buf.to_records(cycle_id=1, captured_at=datetime(2026, 12, 10, 7, 0, tzinfo=timezone.utc))
    assert len(recs) == 2
    assert len(recs[0]) == 25

    call_rec, put_rec = recs[0], recs[1]
    assert call_rec[2] == "BTC"
    assert call_rec[4] == "BTC-10DEC26-48800-C"
    assert call_rec[6] == "CALL"
    assert call_rec[7] == 255.0  # updated mark
    assert call_rec[10] == 4.0  # spread = 257 - 253
    assert call_rec[11] == 1000.0  # 1.0 / 0.001 lots

    # Nullable quotes on PUT handled safely
    assert put_rec[6] == "PUT"
    assert put_rec[8] is None
    assert put_rec[9] is None
    assert put_rec[10] is None
    assert put_rec[22] == 0
    assert json.loads(put_rec[24])["source"] == "ws_chain_v1"


def test_ws_zero_row_parquet_export_blocked(tmp_path: Path):
    db_path = tmp_path / "empty.duckdb"
    pq_path = tmp_path / "empty.parquet"
    conn = DuckDBClient(db_path)
    try:
        with pytest.raises(ValueError, match="Refusing to export empty Parquet"):
            conn.export_parquet(pq_path)
        assert not pq_path.exists()
    finally:
        conn.close()
