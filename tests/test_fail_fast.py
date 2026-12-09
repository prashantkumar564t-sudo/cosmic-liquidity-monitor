"""Unit and regression tests for fail-fast API handling and zero-row Parquet guardrails."""

from __future__ import annotations

import io
import urllib.error
import urllib.request
from pathlib import Path

import pytest

import fetch_option_chain as foc


def test_http_get_json_aborts_immediately_on_410(monkeypatch: pytest.MonkeyPatch) -> None:
    """HTTP 410 Gone should return None on the first attempt without retrying."""
    calls = 0

    def fake_urlopen(req, timeout=6.0):
        nonlocal calls
        calls += 1
        raise urllib.error.HTTPError(
            url=req.full_url,
            code=410,
            msg="Gone",
            hdrs={},
            fp=io.BytesIO(b""),
        )

    monkeypatch.setattr(urllib.request, "urlopen", fake_urlopen)
    result = foc.http_get_json("https://cosmic.trade/api/v1/options/chain?underlying=BTC", retries=2)
    assert result is None
    assert calls == 1


def test_daemon_aborts_fast_on_consecutive_410_and_skips_parquet(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Daemon should abort with exit code 2 after threshold consecutive empty cycles and skip Parquet export."""

    def fake_urlopen(req, timeout=6.0):
        raise urllib.error.HTTPError(
            url=req.full_url,
            code=410,
            msg="Gone",
            hdrs={},
            fp=io.BytesIO(b""),
        )

    monkeypatch.setattr(urllib.request, "urlopen", fake_urlopen)
    monkeypatch.setattr(foc.time, "sleep", lambda _: None)

    db_path = tmp_path / "test_cosmic.duckdb"
    export_path = tmp_path / "should_not_exist.parquet"

    with pytest.raises(SystemExit) as exc_info:
        foc.start_option_chain_daemon(
            interval=0.0,
            max_cycles=100,
            export_parquet=str(export_path),
            underlying=("BTC", "ETH"),
            db_path=db_path,
            save_csv=False,
            save_json=False,
            max_consecutive_failures=3,
        )

    assert exc_info.value.code == 2
    assert not export_path.exists()


def test_daemon_exits_nonzero_and_skips_export_when_zero_rows_at_max_cycles(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Finishing max_cycles with 0 rows must skip Parquet export and exit with code 1."""
    monkeypatch.setattr(foc, "http_get_json", lambda url, timeout=5.0, retries=2: {"expiries": []})
    monkeypatch.setattr(foc.time, "sleep", lambda _: None)

    db_path = tmp_path / "test_zero_rows.duckdb"
    export_path = tmp_path / "empty.parquet"

    with pytest.raises(SystemExit) as exc_info:
        foc.start_option_chain_daemon(
            interval=0.0,
            max_cycles=2,
            export_parquet=str(export_path),
            underlying=("BTC",),
            db_path=db_path,
            save_csv=False,
            save_json=False,
            max_consecutive_failures=10,
        )

    assert exc_info.value.code == 1
    assert not export_path.exists()


def test_export_parquet_raises_on_zero_rows(tmp_path: Path) -> None:
    """Direct DuckDBClient.export_parquet() call must refuse to leave a 0-row Parquet file."""
    db_path = tmp_path / "direct_empty.duckdb"
    out_path = tmp_path / "direct_empty.parquet"
    client = foc.DuckDBClient(db_path)
    try:
        with pytest.raises(ValueError, match="0 rows"):
            client.export_parquet(out_path)
        assert not out_path.exists()
    finally:
        client.close()
