"""CLI entrypoint for the ACE Job Ads agent: dataset replay, or live ads with --live."""

from __future__ import annotations

import argparse
import logging
import os
import sys
from pathlib import Path

from ace.replay import InMemoryPositionStore
from job_ads.agent import (
    RAW_JOBS_TOPIC,
    DryRunProducer,
    JobAdsAgent,
    KafkaJsonProducer,
    open_cassandra_store,
)
from job_ads.live import ADZUNA_COUNTRIES, AdzunaClient, LiveJobAdsAgent, kafka_task_poller


def _default_dataset_path() -> Path:
    env_input = os.environ.get("JOB_ADS_INPUT", "").strip()
    if env_input:
        return Path(env_input)
    repo_sample = Path(__file__).resolve().parents[2] / "shared" / "testdata" / "jobs_sample.jsonl"
    if repo_sample.is_file():
        return repo_sample
    return Path("/opt/ace/testdata/jobs_sample.jsonl")


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="job_ads",
        description="Replay job advertisement datasets to Kafka (raw.jobs) in event-time order.",
    )
    parser.add_argument(
        "--input",
        nargs="+",
        default=None,
        help="Path(s) to .jsonl, .csv, or .parquet job advertisement dataset files.",
    )
    parser.add_argument(
        "--dataset",
        default=os.environ.get("JOB_ADS_DATASET", "job_ads"),
        help="Dataset identifier stored in Cassandra replay_position (default: job_ads).",
    )
    parser.add_argument(
        "--source",
        default=os.environ.get("JOB_ADS_SOURCE", "job_ads_dataset"),
        help="Fallback source name when rows omit a source column.",
    )
    parser.add_argument(
        "--default-country",
        default=os.environ.get("JOB_ADS_DEFAULT_COUNTRY") or None,
        help="Fallback ISO alpha-2 country code when rows omit country and nuts_code (e.g. DE).",
    )
    parser.add_argument(
        "--seconds-per-day",
        type=float,
        default=None,
        help="Simulated seconds per event-time day (overrides REPLAY_SECONDS_PER_DAY).",
    )
    parser.add_argument(
        "--checkpoint-interval",
        type=int,
        default=int(os.environ.get("REPLAY_CHECKPOINT_INTERVAL", "25")),
        help="Save replay checkpoint every N published records (default: 25).",
    )
    parser.add_argument(
        "--bootstrap-servers",
        default=os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092"),
        help="Kafka bootstrap servers (default: KAFKA_BOOTSTRAP_SERVERS or localhost:9092).",
    )
    parser.add_argument(
        "--cassandra-hosts",
        default=os.environ.get("CASSANDRA_HOSTS", "localhost"),
        help="Cassandra contact points (default: CASSANDRA_HOSTS or localhost).",
    )
    parser.add_argument(
        "--cassandra-keyspace",
        default=os.environ.get("CASSANDRA_KEYSPACE", "ace"),
        help="Cassandra keyspace containing replay_position (default: ace).",
    )
    parser.add_argument(
        "--no-cassandra",
        action="store_true",
        help="Use in-memory checkpoint store instead of connecting to Cassandra.",
    )
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="Validate and replay into an in-memory producer without Kafka or Cassandra.",
    )
    live = parser.add_argument_group("live mode (Adzuna API, needs ADZUNA_APP_ID and ADZUNA_APP_KEY)")
    live.add_argument(
        "--live",
        action="store_true",
        help="Fetch live ads from Adzuna instead of replaying a file.",
    )
    live.add_argument(
        "--countries",
        default=os.environ.get("JOB_ADS_LIVE_COUNTRIES", ",".join(ADZUNA_COUNTRIES)),
        help="Comma-separated countries to fetch (default: all ten Adzuna countries).",
    )
    live.add_argument(
        "--max-pages",
        type=int,
        default=int(os.environ.get("JOB_ADS_LIVE_MAX_PAGES", "2")),
        help="Pages of 50 ads per country and cycle (default: 2).",
    )
    live.add_argument(
        "--first-days",
        type=int,
        default=int(os.environ.get("JOB_ADS_LIVE_FIRST_DAYS", "30")),
        help="How many days back the first cycle fetches (default: 30).",
    )
    live.add_argument(
        "--first-pages",
        type=int,
        default=int(os.environ.get("JOB_ADS_LIVE_FIRST_PAGES", "5")),
        help="Pages per country in the first cycle, spread over --first-days (default: 5).",
    )
    live.add_argument(
        "--interval-seconds",
        type=float,
        default=float(os.environ.get("JOB_ADS_LIVE_INTERVAL_SECONDS", "21600")),
        help="Seconds between cycles (default: 21600 = 6 hours).",
    )
    live.add_argument(
        "--once",
        action="store_true",
        help="Run one live cycle and exit.",
    )
    return parser


def run_live(args: argparse.Namespace) -> int:
    client = AdzunaClient.from_env()
    if client is None:
        logging.error("Live mode needs ADZUNA_APP_ID and ADZUNA_APP_KEY; nothing fetched")
        return 2
    countries = [c.strip().upper() for c in args.countries.split(",") if c.strip()]
    unknown = sorted(set(countries) - set(ADZUNA_COUNTRIES))
    if unknown:
        logging.error("Adzuna does not cover %s; choose from %s", unknown, ",".join(ADZUNA_COUNTRIES))
        return 2
    agent = LiveJobAdsAgent(
        client=client,
        countries=countries,
        max_pages=args.max_pages,
        first_max_pages=args.first_pages,
        first_max_days_old=args.first_days,
    )
    producer = DryRunProducer() if args.dry_run else KafkaJsonProducer(args.bootstrap_servers)
    try:
        if args.dry_run or args.once:
            published = agent.run_cycle(producer)
            if args.dry_run:
                print(f"Dry-run complete: {published} live raw.jobs message(s)")
            return 0
        agent.run_loop(
            producer,
            interval_seconds=args.interval_seconds,
            poll_tasks=kafka_task_poller(args.bootstrap_servers),
        )
        return 0
    finally:
        if isinstance(producer, KafkaJsonProducer):
            producer.close()


def main(argv: list[str] | None = None) -> int:
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)s %(name)s: %(message)s",
    )
    args = build_parser().parse_args(argv)
    if args.live:
        return run_live(args)
    input_paths = [Path(p) for p in args.input] if args.input else [_default_dataset_path()]

    cluster = None
    kafka_producer = None
    try:
        if args.dry_run:
            store = InMemoryPositionStore()
            producer = DryRunProducer()
        else:
            if args.no_cassandra:
                store = InMemoryPositionStore()
            else:
                cluster, store = open_cassandra_store(
                    args.cassandra_hosts,
                    keyspace=args.cassandra_keyspace,
                )
            kafka_producer = KafkaJsonProducer(args.bootstrap_servers)
            producer = kafka_producer

        agent = JobAdsAgent(
            default_source=args.source,
            default_country=args.default_country,
            seconds_per_day=args.seconds_per_day,
            checkpoint_interval=args.checkpoint_interval,
            position_store=store,
        )
        total = agent.replay_paths(
            input_paths,
            producer,
            dataset=args.dataset,
        )
        logging.info(
            "Job ads replay finished: dataset=%s, last_position=%d, skipped_rows=%d",
            args.dataset,
            total,
            agent.last_skipped_count,
        )
        if isinstance(producer, DryRunProducer):
            valid_count = sum(1 for topic, _, _ in producer.sent if topic == RAW_JOBS_TOPIC)
            invalid_count = len(producer.sent) - valid_count
            print(
                f"Dry-run complete: {valid_count} valid raw.jobs, "
                f"{invalid_count} invalid, {agent.last_skipped_count} skipped"
            )
        return 0
    finally:
        if kafka_producer is not None:
            kafka_producer.close()
        if cluster is not None:
            cluster.shutdown()


if __name__ == "__main__":
    sys.exit(main())