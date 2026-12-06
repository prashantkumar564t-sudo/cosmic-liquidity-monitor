"""Unit tests for 4-shift export naming and CLI shift-label support."""

from __future__ import annotations

import sys
from pathlib import Path

from fetch_option_chain import build_export_parquet_path, parse_args


def test_build_export_parquet_path_default_preserved(tmp_path: Path) -> None:
    """Omitting shift_label keeps the legacy cosmic_evening_YYYYMMDD_HHMM_IST.parquet filename."""
    out = build_export_parquet_path(tmp_path, "20261207_1035_IST", None)
    assert out == tmp_path / "cosmic_evening_20261207_1035_IST.parquet"


def test_build_export_parquet_path_with_shift_label(tmp_path: Path) -> None:
    """Providing shift_label sanitizes colons/special chars and avoids shift collisions."""
    out = build_export_parquet_path(tmp_path, "20261207_1035_IST", "05:30_IST")
    assert out == tmp_path / "cosmic_0530_IST_20261207_1035_IST.parquet"


def test_parse_args_accepts_shift_label(monkeypatch) -> None:
    """CLI parser accepts optional --shift-label argument."""
    monkeypatch.setattr(sys, "argv", ["fetch_option_chain.py", "--shift-label", "17:00_IST"])
    args = parse_args()
    assert args.shift_label == "17:00_IST"
