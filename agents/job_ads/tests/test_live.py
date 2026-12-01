"""Tests for live Adzuna job ads (#127). No network: the API is a fake opener."""

from __future__ import annotations

import io
import json
import urllib.error
from typing import Any

from ace import contracts
from job_ads.agent import RAW_JOBS_TOPIC, DryRunProducer
from job_ads.live import (
    RESULTS_PER_PAGE,
    AdzunaClient,
    AdzunaError,
    LiveJobAdsAgent,
    adzuna_result_to_row,
)


def _result(ad_id: str, created: str, title: str = "SOC Analyst") -> dict[str, Any]:
    return {
        "id": ad_id,
        "title": title,
        "created": created,
        "company": {"display_name": "Example GmbH"},
        "description": "Monitor the SIEM, run incident response and use Splunk.",
        "redirect_url": f"https://www.adzuna.de/details/{ad_id}",
        "location": {"area": ["Deutschland", "Berlin"]},
    }


class FakeAdzuna:
    """Opener that answers Adzuna URLs from a dict keyed by (country, page)."""

    def __init__(self, pages: dict[tuple[str, int], list[dict[str, Any]]], fail: set[str] | None = None):
        self.pages = pages
        self.fail = fail or set()
        self.urls: list[str] = []

    def __call__(self, url: str, timeout: float = 0) -> io.BytesIO:
        self.urls.append(url)
        parts = url.split("?")[0].rstrip("/").split("/")
        country, page = parts[-3].upper(), int(parts[-1])
        if country in self.fail:
            raise urllib.error.HTTPError(url, 401, "Unauthorized", None, None)
        body = {"results": self.pages.get((country, page), [])}
        return io.BytesIO(json.dumps(body).encode("utf-8"))


def _agent(fake: FakeAdzuna, **kwargs: Any) -> LiveJobAdsAgent:
    client = AdzunaClient(app_id="id", app_key="key", opener=fake)
    return LiveJobAdsAgent(client=client, **kwargs)


def test_from_env_needs_both_keys_and_strips_quotes() -> None:
    assert AdzunaClient.from_env({"ADZUNA_APP_ID": "abc"}) is None
    client = AdzunaClient.from_env({"ADZUNA_APP_ID": '"abc"', "ADZUNA_APP_KEY": "'xyz'"})
    assert client is not None and (client.app_id, client.app_key) == ("abc", "xyz")


def test_result_maps_to_a_valid_raw_job() -> None:
    from job_ads.normalizer import normalize_job_row

    message = normalize_job_row(adzuna_result_to_row(_result("1", "2026-11-30T08:00:00Z"), "DE"))
    assert contracts.check(RAW_JOBS_TOPIC, message) is None
    assert message["country"] == "DE"
    assert message["posted_date"] == "2026-11-30"
    assert message["source"] == "adzuna"
    assert message["company"] == "Example GmbH"


def test_cycle_publishes_oldest_first_and_skips_repeats() -> None:
    fake = FakeAdzuna(
        {
            ("DE", 1): [_result("2", "2026-11-30T10:00:00Z"), _result("1", "2026-11-20T10:00:00Z")],
            ("GB", 1): [_result("3", "2026-11-25T10:00:00Z")],
        }
    )
    agent = _agent(fake, countries=["DE", "GB"])
    producer = DryRunProducer()

    assert agent.run_cycle(producer) == 3
    dates = [value["posted_date"] for topic, _, value in producer.sent if topic == RAW_JOBS_TOPIC]
    assert dates == ["2026-11-20", "2026-11-25", "2026-11-30"]
    # First cycle: 30 days back in Adzuna's own order, so the ads spread over the days.
    assert "max_days_old=30" in fake.urls[0] and "sort_by" not in fake.urls[0]

    # Later cycles: same ads again, nothing new; newest first, 2 days back.
    assert agent.run_cycle(producer) == 0
    assert "max_days_old=2" in fake.urls[-1] and "sort_by=date" in fake.urls[-1]


def test_same_ad_gets_same_event_id_across_processes() -> None:
    fake = FakeAdzuna({("DE", 1): [_result("42", "2026-11-30T10:00:00Z")]})
    first, second = DryRunProducer(), DryRunProducer()
    _agent(fake, countries=["DE"]).run_cycle(first)
    _agent(fake, countries=["DE"]).run_cycle(second)
    assert first.sent[0][2]["event_id"] == second.sent[0][2]["event_id"]


def test_failing_country_is_skipped_and_others_continue() -> None:
    fake = FakeAdzuna({("GB", 1): [_result("3", "2026-11-25T10:00:00Z")]}, fail={"DE"})
    agent = _agent(fake, countries=["DE", "GB"])
    producer = DryRunProducer()
    assert agent.run_cycle(producer) == 1


def test_fetches_next_page_only_when_page_is_full() -> None:
    full = [_result(str(i), "2026-11-30T10:00:00Z") for i in range(RESULTS_PER_PAGE)]
    fake = FakeAdzuna({("DE", 1): full, ("DE", 2): [_result("x", "2026-11-30T11:00:00Z")]})
    agent = _agent(fake, countries=["DE"], max_pages=3)
    assert agent.run_cycle(DryRunProducer()) == RESULTS_PER_PAGE + 1
    assert len(fake.urls) == 2


def test_ad_without_date_goes_to_errors_invalid() -> None:
    bad = _result("9", "")
    fake = FakeAdzuna({("DE", 1): [bad]})
    producer = DryRunProducer()
    assert _agent(fake, countries=["DE"]).run_cycle(producer) == 0
    assert [topic for topic, _, _ in producer.sent] == [contracts.INVALID_TOPIC]


def _task(**overrides: Any) -> dict[str, Any]:
    task = {
        "task_id": "7f1e1c1a-1111-4222-8333-444455556666",
        "agent": "job-agent",
        "action": "fetch_job_ads",
        "params": {"country": "PL", "max_pages": 1},
        "reason": "Few job ads for PL in the last 7 days.",
        "decided_by": "rules",
        "created_at": "2026-12-01T06:00:00Z",
    }
    task.update(overrides)
    return task


def test_task_fetches_only_the_requested_country() -> None:
    fake = FakeAdzuna({("PL", 1): [_result("5", "2026-11-30T10:00:00Z")]})
    agent = _agent(fake)
    producer = DryRunProducer()
    assert agent.handle_task(_task(), producer) == 1
    assert len(fake.urls) == 1 and "/pl/search/1" in fake.urls[0]


def test_other_agents_tasks_and_invalid_tasks_are_ignored() -> None:
    fake = FakeAdzuna({})
    agent = _agent(fake)
    producer = DryRunProducer()
    assert agent.handle_task(_task(agent="threat-agent", action="refresh_threats", params={"hours": 6}), producer) == 0
    assert agent.handle_task({"agent": "job-agent"}, producer) == 0
    assert agent.handle_task(_task(params={"country": "HU", "max_pages": 1}), producer) == 0
    assert fake.urls == []


def test_search_raises_adzuna_error_on_http_error() -> None:
    client = AdzunaClient(app_id="id", app_key="key", opener=FakeAdzuna({}, fail={"DE"}))
    try:
        client.search("DE", 1, 2)
    except AdzunaError as exc:
        assert "401" in str(exc)
    else:
        raise AssertionError("expected AdzunaError")
