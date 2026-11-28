"""Tests for the S2 command-line runner over JSONL fixtures."""

import json
from pathlib import Path

from s2_skill_extraction.__main__ import main

FIXTURE = Path(__file__).resolve().parents[1] / "fixtures" / "jobs_clean.jsonl"


def _lines(path: Path) -> list[dict]:
    return [json.loads(line) for line in path.read_text(encoding="utf-8").splitlines() if line.strip()]


def test_fixture_run_extracts_demand_and_routes_invalid(tmp_path: Path) -> None:
    main(["--input", str(FIXTURE), "--output-dir", str(tmp_path), "--no-llm"])

    demand = _lines(tmp_path / "skills_demand.jsonl")
    assert len(demand) == 2
    assert demand[0]["country"] == "DE"
    assert "Intrusion Detection" in demand[0]["skills"]
    assert demand[1]["country"] == "FR"
    assert "Lateral Movement" in demand[1]["skills"]

    assert _lines(tmp_path / "skills_supply.jsonl") == []

    invalid = _lines(tmp_path / "invalid.jsonl")
    assert len(invalid) == 1
    assert "Germany" in invalid[0]["payload"]
