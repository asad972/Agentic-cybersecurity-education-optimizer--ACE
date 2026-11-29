"""Tests for the S1 command-line runner over JSONL fixtures."""

import json
from pathlib import Path

from s1_dedup.__main__ import main

FIXTURE = Path(__file__).resolve().parents[1] / "fixtures" / "raw_jobs.jsonl"


def _lines(path: Path) -> list[dict]:
    return [json.loads(line) for line in path.read_text(encoding="utf-8").splitlines() if line.strip()]


def test_fixture_run_deduplicates_and_routes_invalid(tmp_path: Path) -> None:
    main(["--input", str(FIXTURE), "--output-dir", str(tmp_path)])

    clean = _lines(tmp_path / "jobs_clean.jsonl")
    assert [row["event_id"] for row in clean] == [
        "11111111-1111-1111-1111-111111111111",
        "33333333-3333-3333-3333-333333333333",
    ]

    invalid = _lines(tmp_path / "invalid.jsonl")
    assert len(invalid) == 1
    assert "Germany" in invalid[0]["payload"]
