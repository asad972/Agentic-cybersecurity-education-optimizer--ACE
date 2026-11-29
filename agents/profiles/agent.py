"""Profile dataset replay agent backed by ace.replay and ace.contracts."""

from __future__ import annotations

import csv
import json
import logging
import re
import tempfile
from collections.abc import Callable, Sequence
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

from ace import contracts
from ace.replay import (
    CassandraPositionStore,
    EventReplayer,
    ReplayCheckpoint,
    ReplayPositionStore,
)
from profiles.normalizer import normalize_profile_row

logger = logging.getLogger(__name__)

RAW_PROFILES_TOPIC = contracts.topic("raw.profiles").name

# Survey free-text answers can be longer than the csv module's default limit of
# 131,072 characters (one 2025 answer has 175,026). 2**31 - 1 is the largest
# limit Windows accepts.
CSV_FIELD_SIZE_LIMIT = 2**31 - 1


class KafkaJsonProducer:
    """Thin wrapper around kafka.KafkaProducer matching ace.replay's producer protocol."""

    def __init__(self, bootstrap_servers: str, producer: Any = None) -> None:
        if producer is None:
            from kafka import KafkaProducer

            producer = KafkaProducer(
                bootstrap_servers=[s.strip() for s in bootstrap_servers.split(",") if s.strip()],
                key_serializer=lambda k: k.encode("utf-8") if isinstance(k, str) else k,
                value_serializer=lambda v: json.dumps(v, ensure_ascii=False).encode("utf-8"),
                acks="all",
            )
        self._producer = producer

    def send(self, topic: str, key: str | None = None, value: Any = None) -> Any:
        return self._producer.send(topic, key=key, value=value)

    def flush(self) -> Any:
        return self._producer.flush()

    def close(self) -> None:
        try:
            self.flush()
        finally:
            if hasattr(self._producer, "close"):
                self._producer.close()


class DryRunProducer:
    """In-memory producer for local verification without a running Kafka broker."""

    def __init__(self) -> None:
        self.sent: list[tuple[str, str | None, dict[str, Any]]] = []

    def send(self, topic: str, key: str | None = None, value: Any = None) -> None:
        self.sent.append((topic, key, value))

    def flush(self) -> None:
        return None


def open_cassandra_store(
    hosts: str,
    keyspace: str = "ace",
) -> tuple[Any, CassandraPositionStore]:
    """Connect to Cassandra and return (cluster, CassandraPositionStore)."""
    from cassandra.cluster import Cluster

    contact_points = [h.strip() for h in hosts.split(",") if h.strip()]
    cluster = Cluster(contact_points)
    session = cluster.connect()
    return cluster, CassandraPositionStore(session, keyspace=keyspace)


def _infer_survey_date(path: Path, fallback: str | None) -> str:
    if fallback:
        return fallback
    match = re.search(r"(20\d{2})", path.name)
    if match:
        return f"{match.group(1)}-06-01"
    raise ValueError(
        f"Cannot infer survey year from CSV filename {path.name!r}; pass --default-profile-date YYYY-MM-DD."
    )


def _csv_to_temp_jsonl(csv_path: Path, tmp_dir: Path, survey_date: str | None) -> Path:
    """Convert a Stack Overflow survey CSV file into a temporary JSONL file."""
    out_path = tmp_dir / f"{csv_path.stem}.jsonl"
    csv.field_size_limit(CSV_FIELD_SIZE_LIMIT)
    with (
        csv_path.open("r", encoding="utf-8-sig", newline="") as src,
        out_path.open("w", encoding="utf-8", newline="\n") as dst,
    ):
        reader = csv.DictReader(src)
        for row in reader:
            record = dict(row)
            if survey_date and not record.get("profile_date") and not record.get("survey_date"):
                record["profile_date"] = survey_date
            dst.write(json.dumps(record, ensure_ascii=False) + "\n")
    return out_path


@dataclass
class ProfileAgent:
    """Replays anonymised profile datasets onto Kafka topic ``raw.profiles``."""

    default_source: str = "stackoverflow"
    default_country: str | None = None
    default_profile_date: str | None = None
    enforce_europe_scope: bool = True
    security_only: bool = True
    seconds_per_day: float | None = None
    checkpoint_interval: int = 25
    position_store: ReplayPositionStore | None = None
    producer_name: str = "profile-agent"
    last_skipped_count: int = field(default=0, init=False)

    def map_row(self, raw_row: dict[str, Any]) -> dict[str, Any] | None:
        mapped = normalize_profile_row(
            raw_row,
            default_source=self.default_source,
            default_country=self.default_country,
            default_profile_date=self.default_profile_date,
            enforce_europe_scope=self.enforce_europe_scope,
            security_only=self.security_only,
        )
        if mapped is None:
            self.last_skipped_count += 1
        return mapped

    def replay_paths(
        self,
        paths: str | Path | Sequence[str | Path],
        producer: Any,
        *,
        dataset: str = "profiles",
        on_progress: Callable[[ReplayCheckpoint], None] | None = None,
    ) -> int:
        """Replay one or more JSONL or CSV profile dataset files in event-time order."""
        self.last_skipped_count = 0

        if isinstance(paths, (str, Path)):
            input_paths = [Path(paths)]
        else:
            input_paths = [Path(p) for p in paths]

        replayer = EventReplayer(
            date_field="profile_date",
            seconds_per_day=self.seconds_per_day,
            producer_name=self.producer_name,
            position_store=self.position_store,
            checkpoint_interval=self.checkpoint_interval,
        )

        with tempfile.TemporaryDirectory(prefix="ace_profiles_") as tmp_name:
            tmp_dir = Path(tmp_name)
            jsonl_paths: list[Path] = []
            for path in input_paths:
                if path.suffix.lower() == ".csv":
                    inferred_date = _infer_survey_date(path, self.default_profile_date)
                    jsonl_paths.append(_csv_to_temp_jsonl(path, tmp_dir, inferred_date))
                else:
                    jsonl_paths.append(path)

            last_pos = replayer.replay(
                file_paths=jsonl_paths,
                topic=RAW_PROFILES_TOPIC,
                producer=producer,
                dataset=dataset,
                row_to_message=self.map_row,
                on_progress=on_progress,
            )

        if self.last_skipped_count > 0:
            logger.info(
                "Skipped %d row(s) (non-European or non-security) during replay of dataset=%s",
                self.last_skipped_count,
                dataset,
            )
        return last_pos
