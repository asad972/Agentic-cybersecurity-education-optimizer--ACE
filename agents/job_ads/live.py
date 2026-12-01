"""Live job ads from the Adzuna API, published to raw.jobs.

The first cycle fetches ads from the last 30 days to build some history; later
cycles fetch the newest ads. Each cycle sorts the ads by posting date and
publishes them oldest first, so the stream stages see event time move forward.
Ads already published in this process are skipped. Between
cycles the agent follows ``fetch_job_ads`` tasks from the orchestrator on
``tasks.collect``.
"""

from __future__ import annotations

import json
import logging
import os
import time
import urllib.error
import urllib.parse
import urllib.request
from collections.abc import Callable, Iterable, Sequence
from dataclasses import dataclass, field
from typing import Any

from ace import contracts
from job_ads.agent import RAW_JOBS_TOPIC
from job_ads.normalizer import normalize_job_row

logger = logging.getLogger(__name__)

TASKS_TOPIC = contracts.topic("tasks.collect").name

# Countries the Adzuna API covers inside the European Skills Scope (ARCHITECTURE.md).
ADZUNA_COUNTRIES: tuple[str, ...] = ("AT", "BE", "CH", "DE", "ES", "FR", "GB", "IT", "NL", "PL")
ADZUNA_URL = "https://api.adzuna.com/v1/api/jobs/{country}/search/{page}"
DEFAULT_QUERY = "cyber security"
RESULTS_PER_PAGE = 50
# Adzuna allows 250 calls a day; one cycle uses at most countries x max_pages calls.
DAILY_CALL_LIMIT = 240


class AdzunaError(RuntimeError):
    """The Adzuna API refused a request or returned something unreadable."""


@dataclass
class AdzunaClient:
    """Small Adzuna search client on the standard library (no extra packages)."""

    app_id: str
    app_key: str
    query: str = DEFAULT_QUERY
    timeout: float = 30.0
    opener: Callable[..., Any] = urllib.request.urlopen

    @classmethod
    def from_env(cls, environ: dict[str, str] | None = None) -> AdzunaClient | None:
        env = os.environ if environ is None else environ
        app_id = (env.get("ADZUNA_APP_ID") or "").strip().strip("\"'")
        app_key = (env.get("ADZUNA_APP_KEY") or "").strip().strip("\"'")
        if not app_id or not app_key:
            return None
        query = (env.get("JOB_ADS_LIVE_QUERY") or DEFAULT_QUERY).strip()
        return cls(app_id=app_id, app_key=app_key, query=query)

    def search(
        self, country: str, page: int, max_days_old: int, newest_first: bool = True
    ) -> list[dict[str, Any]]:
        query = {
            "app_id": self.app_id,
            "app_key": self.app_key,
            "what": self.query,
            "results_per_page": RESULTS_PER_PAGE,
            "max_days_old": max_days_old,
            "content-type": "application/json",
        }
        if newest_first:
            query["sort_by"] = "date"
        params = urllib.parse.urlencode(query)
        url = ADZUNA_URL.format(country=country.lower(), page=page) + "?" + params
        try:
            with self.opener(url, timeout=self.timeout) as response:
                body = json.load(response)
        except urllib.error.HTTPError as exc:
            raise AdzunaError(f"Adzuna returned HTTP {exc.code} for {country} page {page}") from exc
        except (urllib.error.URLError, TimeoutError, ValueError) as exc:
            raise AdzunaError(f"Adzuna request failed for {country} page {page}: {exc}") from exc
        results = body.get("results") if isinstance(body, dict) else None
        if not isinstance(results, list):
            raise AdzunaError(f"Adzuna response for {country} page {page} has no results list")
        return [r for r in results if isinstance(r, dict)]


def adzuna_result_to_row(result: dict[str, Any], country: str) -> dict[str, Any]:
    """Turn one Adzuna result into a row for ``normalize_job_row``."""
    company = result.get("company")
    return {
        "id": f"adzuna-{result.get('id', '')}",
        "source": "adzuna",
        "country": country,
        "posted_date": str(result.get("created") or "")[:10],
        "job_title": result.get("title") or "",
        "company": company.get("display_name", "") if isinstance(company, dict) else "",
        "description": result.get("description") or "",
        "url": result.get("redirect_url") or "",
    }


@dataclass
class LiveJobAdsAgent:
    """Fetches live ads and publishes them to raw.jobs through ace.contracts."""

    client: AdzunaClient
    countries: Sequence[str] = ADZUNA_COUNTRIES
    max_pages: int = 2
    first_max_pages: int = 5
    first_max_days_old: int = 30
    max_days_old: int = 2
    producer_name: str = "job-ads-agent"
    seen_ids: set[str] = field(default_factory=set)
    calls_today: int = 0
    _calls_day: str = ""
    _cycles: int = 0

    def _count_call(self) -> bool:
        today = time.strftime("%Y-%m-%d", time.gmtime())
        if today != self._calls_day:
            self._calls_day, self.calls_today = today, 0
        if self.calls_today >= DAILY_CALL_LIMIT:
            return False
        self.calls_today += 1
        return True

    def fetch(
        self, countries: Iterable[str], max_pages: int, max_days_old: int, newest_first: bool = True
    ) -> list[dict[str, Any]]:
        """Fetch rows for the given countries; a failing country is logged and skipped."""
        rows: list[dict[str, Any]] = []
        for country in countries:
            for page in range(1, max_pages + 1):
                if not self._count_call():
                    logger.warning("Adzuna daily call limit (%d) reached; skipping the rest", DAILY_CALL_LIMIT)
                    return rows
                try:
                    results = self.client.search(country, page, max_days_old, newest_first)
                except AdzunaError as exc:
                    logger.warning("%s", exc)
                    break
                rows.extend(adzuna_result_to_row(r, country) for r in results)
                if len(results) < RESULTS_PER_PAGE:
                    break
        return rows

    def publish(self, rows: list[dict[str, Any]], producer: Any) -> tuple[int, int]:
        """Publish new rows oldest first. Returns (published, invalid)."""
        messages: list[dict[str, Any]] = []
        invalid = 0
        for row in rows:
            try:
                message = normalize_job_row(row, default_source="adzuna")
            except ValueError as exc:
                record = contracts.invalid_record(RAW_JOBS_TOPIC, self.producer_name, str(exc), row)
                producer.send(contracts.INVALID_TOPIC, key=RAW_JOBS_TOPIC, value=record)
                invalid += 1
                continue
            if message is None or message["event_id"] in self.seen_ids:
                continue
            self.seen_ids.add(message["event_id"])
            messages.append(message)

        messages.sort(key=lambda m: m["posted_date"])
        published = 0
        for message in messages:
            out = contracts.route(RAW_JOBS_TOPIC, message, self.producer_name)
            producer.send(out.topic, key=out.key, value=out.value)
            if out.topic == RAW_JOBS_TOPIC:
                published += 1
            else:
                invalid += 1
        producer.flush()
        return published, invalid

    def run_cycle(self, producer: Any, countries: Sequence[str] | None = None, max_pages: int | None = None) -> int:
        # The first cycle builds history: Adzuna's default (relevance) order spreads the
        # ads over the whole look-back, while newest-first would give only today's ads.
        first = self._cycles == 0
        self._cycles += 1
        days = self.first_max_days_old if first else self.max_days_old
        pages = max_pages or (self.first_max_pages if first else self.max_pages)
        rows = self.fetch(countries or self.countries, pages, days, newest_first=not first)
        published, invalid = self.publish(rows, producer)
        logger.info(
            "Live job ads: fetched %d, published %d new, %d invalid (last %d days, %d API calls today)",
            len(rows),
            published,
            invalid,
            days,
            self.calls_today,
        )
        return published

    def handle_task(self, task: Any, producer: Any) -> int:
        """Run one fetch_job_ads task from tasks.collect; anything else is ignored."""
        if contracts.check(TASKS_TOPIC, task) is not None:
            logger.warning("Ignoring invalid tasks.collect message")
            return 0
        if task["agent"] != "job-agent" or task["action"] != "fetch_job_ads":
            return 0
        params = task.get("params", {})
        country = params.get("country")
        if country not in ADZUNA_COUNTRIES:
            logger.info("Task %s asks for %s, which Adzuna does not cover; skipped", task["task_id"], country)
            return 0
        logger.info("Task %s: fetching %s (%s)", task["task_id"], country, task["reason"])
        return self.run_cycle(producer, countries=[country], max_pages=int(params.get("max_pages", 1)))

    def run_loop(
        self,
        producer: Any,
        *,
        interval_seconds: float,
        poll_tasks: Callable[[float], list[Any]] | None = None,
        max_cycles: int | None = None,
    ) -> int:
        """Fetch every ``interval_seconds``; in between, run tasks from ``poll_tasks``."""
        cycles = 0
        while max_cycles is None or cycles < max_cycles:
            try:
                self.run_cycle(producer)
            except Exception:
                logger.exception("Live job ads cycle failed; will retry on the next cycle")
            cycles += 1
            if max_cycles is not None and cycles >= max_cycles:
                break
            deadline = time.monotonic() + interval_seconds
            while (left := deadline - time.monotonic()) > 0:
                if poll_tasks is None:
                    time.sleep(left)
                    break
                for task in poll_tasks(min(left, 60.0)):
                    try:
                        self.handle_task(task, producer)
                    except Exception:
                        logger.exception("Task failed")
        return cycles


def kafka_task_poller(bootstrap_servers: str, group_id: str = "ace-job-agent") -> Callable[[float], list[Any]]:
    """Return a function that waits up to N seconds for new tasks.collect messages."""
    from kafka import KafkaConsumer

    consumer = KafkaConsumer(
        TASKS_TOPIC,
        bootstrap_servers=[s.strip() for s in bootstrap_servers.split(",") if s.strip()],
        group_id=group_id,
        # The orchestrator may publish its first tasks while this agent is still on its
        # first cycle; the committed offset keeps old tasks from running twice.
        auto_offset_reset="earliest",
        enable_auto_commit=True,
        value_deserializer=lambda b: _loads(b),
    )

    def poll(timeout_seconds: float) -> list[Any]:
        batches = consumer.poll(timeout_ms=int(timeout_seconds * 1000))
        return [record.value for records in batches.values() for record in records]

    return poll


def _loads(raw: bytes) -> Any:
    try:
        return json.loads(raw)
    except ValueError:
        return None
