"""The Kafka connector JAR is downloaded once, checked, and reused. No network in these tests."""

import hashlib
import os
import subprocess
import sys
import threading
import time
from pathlib import Path

import pytest

from ace import contracts, kafka
from ace.stage import RecordStage, WindowedStage


@pytest.fixture
def jars(tmp_path, monkeypatch):
    monkeypatch.setenv("ACE_FLINK_JARS", str(tmp_path))
    return tmp_path


def fake_download(content):
    """A download that writes content and records the URLs it was asked for."""
    calls = []

    def download(url, target):
        calls.append(url)
        target.write_bytes(content)

    download.calls = calls
    return download


@pytest.fixture
def pinned(monkeypatch):
    """Pin the expected SHA-1 to that of a small fake JAR."""
    content = b"fake connector jar"
    monkeypatch.setattr(kafka, "CONNECTOR_SHA1", hashlib.sha1(content).hexdigest())
    return content


def test_downloads_once_then_reuses_the_checked_file(jars, pinned):
    download = fake_download(pinned)
    first = kafka.connector_jar(download)
    second = kafka.connector_jar(download)
    assert first == second == jars / kafka.CONNECTOR_JAR
    assert first.read_bytes() == pinned
    assert download.calls == [kafka.CONNECTOR_URL]


def test_wrong_checksum_is_rejected_and_nothing_is_kept(jars, pinned):
    with pytest.raises(RuntimeError, match="expected"):
        kafka.connector_jar(fake_download(b"tampered"))
    assert list(jars.iterdir()) == []


def test_a_damaged_cached_jar_is_downloaded_again(jars, pinned):
    (jars / kafka.CONNECTOR_JAR).write_bytes(b"half a jar")
    download = fake_download(pinned)
    assert kafka.connector_jar(download).read_bytes() == pinned
    assert len(download.calls) == 1


def test_a_failed_download_leaves_no_partial_file(jars, pinned):
    def broken(url, target):
        target.write_bytes(b"half")
        raise OSError("connection reset")

    with pytest.raises(OSError, match="connection reset"):
        kafka.connector_jar(broken)
    assert list(jars.iterdir()) == []


def test_stages_starting_together_each_download_to_their_own_file(jars, pinned):
    """Eight callers download at the same moment; all get the checked JAR and nothing is left over."""
    callers = 8
    together = threading.Barrier(callers)
    targets = []

    def slow_download(url, target):
        targets.append(target)
        together.wait(timeout=10)            # every caller is mid-download at once
        with open(target, "wb") as f:
            for byte in pinned:              # written in small pieces, so writes would interleave
                f.write(bytes([byte]))
                f.flush()

    results, errors = [], []

    def start():
        try:
            results.append(kafka.connector_jar(slow_download))
        except Exception as error:           # collected, so the test shows it
            errors.append(error)

    threads = [threading.Thread(target=start) for _ in range(callers)]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join(timeout=30)
    assert errors == []
    assert results == [jars / kafka.CONNECTOR_JAR] * callers
    assert len(set(targets)) == callers      # no two callers shared a temporary file
    assert (jars / kafka.CONNECTOR_JAR).read_bytes() == pinned
    assert [p.name for p in jars.iterdir()] == [kafka.CONNECTOR_JAR]


def test_default_folder_is_in_the_home_cache(monkeypatch, tmp_path):
    monkeypatch.delenv("ACE_FLINK_JARS", raising=False)
    monkeypatch.setattr(kafka.Path, "home", lambda: tmp_path)
    assert kafka.jars_dir() == tmp_path / ".cache" / "ace" / "flink-jars"


def test_url_and_file_name_match_the_pinned_version():
    assert kafka.CONNECTOR_JAR == f"flink-sql-connector-kafka-{kafka.CONNECTOR_VERSION}.jar"
    assert kafka.CONNECTOR_URL.endswith(f"/{kafka.CONNECTOR_VERSION}/{kafka.CONNECTOR_JAR}")


def test_read_topics_needs_known_topics():
    with pytest.raises(KeyError):
        kafka.read_topics(env=None, topics=["no.such.topic"], bootstrap_servers="x", group_id="g")
    with pytest.raises(ValueError, match="at least one topic"):
        kafka.read_topics(env=None, topics=[], bootstrap_servers="x", group_id="g")


@pytest.mark.flink
def test_read_topics_gives_one_kafka_source_per_topic_as_topic_text_pairs():
    """Builds the job graph only; reading from a real Kafka is tested end to end with S4."""
    import json

    from pyflink.common import Types

    from ace.stage import flink_env

    env = flink_env()
    kafka.add_connector(env)
    stream = kafka.read_topics(env, ["jobs.clean", "raw.profiles"], "localhost:9092", "test", bounded=True)
    assert stream.get_type() == Types.TUPLE([Types.STRING(), Types.STRING()])
    stream.print()
    plan = json.loads(env.get_execution_plan())
    sources = sorted(node["contents"] for node in plan["nodes"] if node["type"].startswith("Source"))
    assert sources == ["Source: Kafka jobs.clean", "Source: Kafka raw.profiles"]


@pytest.mark.flink
def test_write_topics_adds_one_kafka_sink_for_all_output_topics():
    """Builds the job graph only; writing to a real Kafka is tested end to end with S4."""
    import json

    from pyflink.common import Types

    from ace.stage import flink_env

    env = flink_env()
    kafka.add_connector(env)
    outputs = env.from_collection(
        [("agg.demand_daily", "DE", "{}"), ("errors.invalid", "skills.demand", "{}")],
        type_info=Types.TUPLE([Types.STRING(), Types.STRING(), Types.STRING()]))
    kafka.write_topics(outputs, "localhost:9092")
    plan = json.loads(env.get_execution_plan())
    nodes = [node["contents"] for node in plan["nodes"]]
    assert nodes.count("Kafka sink: Writer") == 1


class Counts(WindowedStage):
    """A tiny windowed stage for building a job graph; never run here."""

    name = "test-counts"
    input = "skills.demand"
    output = "agg.demand_daily"
    time_field = "posted_date"


def test_load_stage_imports_module_and_class():
    stage = kafka.load_stage(f"{__name__}:Counts")
    assert isinstance(stage, Counts)
    for bad in ("no_colon", ":Counts", f"{__name__}:"):
        with pytest.raises(ValueError, match="module:Class"):
            kafka.load_stage(bad)


class Periods(Counts):
    """A stage with a constructor setting, like S7's period."""

    def __init__(self, period="hourly"):
        self.period = period


def test_load_stage_passes_settings_to_the_class():
    assert kafka.load_stage(f"{__name__}:Periods").period == "hourly"
    assert kafka.load_stage(f"{__name__}:Periods", {"period": "daily"}).period == "daily"
    # Settings after "?" let several stages in one job each have their own.
    assert kafka.load_stage(f"{__name__}:Periods?period=daily").period == "daily"
    with pytest.raises(ValueError, match="NAME=VALUE"):
        kafka.load_stage(f"{__name__}:Periods?daily")


def test_main_gives_each_stage_its_own_inline_settings(started):
    kafka.main(["--job", "test-job", f"{__name__}:Periods?period=hourly", f"{__name__}:Periods?period=daily"])
    assert [stage.period for stage in started["stages"]] == ["hourly", "daily"]


class OtherCounts(Counts):
    name = "test-other-counts"


@pytest.fixture
def started(monkeypatch):
    """Replace run_on_kafka; returns the stages main() would have started."""
    seen = {}
    monkeypatch.setattr(kafka, "run_on_kafka",
                        lambda stages, bounded=False, job=None: seen.update(stages=stages, job=job))
    return seen


def test_main_passes_arg_settings_to_the_stage(started):
    kafka.main([f"{__name__}:Periods", "--arg", "period=daily"])
    assert [stage.period for stage in started["stages"]] == ["daily"]
    with pytest.raises(SystemExit):
        kafka.main([f"{__name__}:Periods", "--arg", "no-equals-sign"])


def test_main_starts_several_stages_in_one_job(started):
    kafka.main([f"{__name__}:Counts", f"{__name__}:OtherCounts", "--job", "test-job"])
    assert [stage.name for stage in started["stages"]] == ["test-counts", "test-other-counts"]
    assert started["job"] == "test-job"


def test_several_stages_need_a_job_name_unless_bounded(started):
    with pytest.raises(SystemExit):
        kafka.main([f"{__name__}:Counts", f"{__name__}:OtherCounts"])
    assert "stages" not in started
    kafka.main([f"{__name__}:Counts", f"{__name__}:OtherCounts", "--bounded"])   # no checkpoints
    assert started["job"] is None


def test_arg_settings_are_refused_with_several_stages(started):
    with pytest.raises(SystemExit):
        kafka.main([f"{__name__}:Counts", f"{__name__}:OtherCounts", "--arg", "period=daily"])
    assert "stages" not in started


def test_one_job_refuses_two_stages_with_the_same_name():
    with pytest.raises(ValueError, match="unique"):
        kafka.build_job([Counts(), Counts()], "localhost:9092")
    with pytest.raises(ValueError, match="at least one stage"):
        kafka.build_job([], "localhost:9092")
    with pytest.raises(ValueError, match="needs a job name"):
        kafka.build_job([Counts(), OtherCounts()], "localhost:9092")


def test_checkpoints_go_to_one_folder_per_job(monkeypatch, tmp_path):
    monkeypatch.setenv("ACE_CHECKPOINT_DIR", str(tmp_path))
    assert kafka.checkpoint_dir(Counts()) == (tmp_path / "test-counts").resolve().as_uri()
    several = kafka.checkpoint_dir([Counts(), OtherCounts()], job="test-job")
    assert several == (tmp_path / "test-job").resolve().as_uri()
    monkeypatch.delenv("ACE_CHECKPOINT_DIR")
    assert kafka.checkpoint_dir(Counts()).endswith("/.cache/ace/checkpoints/test-counts")


def test_checkpoint_uris_keep_spaces_and_accents_as_they_are(monkeypatch, tmp_path):
    """Flink creates and opens a folder exactly as the URI spells it, so a %20 for a
    space would put checkpoints where latest_checkpoint() never looks."""
    base = tmp_path / "Jane Doé" / "ckpt"
    monkeypatch.setenv("ACE_CHECKPOINT_DIR", str(base))
    folder = (base / "test-counts").resolve()
    assert kafka.checkpoint_dir(Counts()) == "file:///" + folder.as_posix().lstrip("/")
    assert "%" not in kafka.checkpoint_dir(Counts())
    chk = _checkpoint(base / "test-counts", "run-a", 1, mtime=1_000)
    assert kafka.latest_checkpoint(Counts()) == "file:///" + chk.resolve().as_posix().lstrip("/")


def test_a_job_with_several_stages_is_named_after_the_job_not_its_stages():
    """So adding a stage to a job, or removing one, keeps the others' checkpoints."""
    assert kafka.job_name(Counts()) == "test-counts"
    assert kafka.job_name([Counts()], job="test-job") == "test-job"
    assert kafka.job_name([Counts(), OtherCounts()], job="test-job") == "test-job"
    with pytest.raises(ValueError, match="needs a job name"):
        kafka.job_name([Counts(), OtherCounts()])
    # The job name becomes a folder name, so only characters safe on every system.
    for bad in ["a+b", "a b", "../up", "", "-x"]:
        with pytest.raises(ValueError, match="job name"):
            kafka.job_name(Counts(), job=bad)


def _checkpoint(folder: Path, run: str, number: int, finished: bool = True, mtime: float = 0) -> Path:
    chk = folder / run / f"chk-{number}"
    chk.mkdir(parents=True)
    if finished:
        (chk / "_metadata").write_bytes(b"x")
        os.utime(chk / "_metadata", (mtime, mtime))
    return chk


def test_latest_checkpoint_is_the_newest_finished_one(monkeypatch, tmp_path):
    monkeypatch.setenv("ACE_CHECKPOINT_DIR", str(tmp_path))
    folder = tmp_path / "test-counts"
    assert kafka.latest_checkpoint(Counts()) is None
    _checkpoint(folder, "run-a", 7, mtime=1_000)
    newest = _checkpoint(folder, "run-b", 2, mtime=2_000)   # a later run restarts the numbering
    _checkpoint(folder, "run-b", 3, finished=False)          # being written when the job stopped
    _checkpoint(tmp_path / "test-other-counts", "run-c", 9, mtime=3_000)   # another job's
    assert kafka.latest_checkpoint(Counts()) == newest.resolve().as_uri()
    # A job with several stages finds its checkpoints by its name, whichever stages it has now.
    job = _checkpoint(tmp_path / "test-job", "run-d", 1, mtime=4_000)
    assert kafka.latest_checkpoint([Counts(), OtherCounts()], job="test-job") == job.resolve().as_uri()
    assert kafka.latest_checkpoint([Counts()], job="test-job") == job.resolve().as_uri()


def test_state_is_dropped_only_when_the_stages_changed(monkeypatch, tmp_path, capsys):
    """Otherwise unmatched state means the uids changed, and the job must not start empty."""
    monkeypatch.setenv("ACE_CHECKPOINT_DIR", str(tmp_path))
    folder = tmp_path / "test-job"
    both = [Counts(), OtherCounts()]
    assert kafka.may_drop_state(both, job="test-job") is False          # nothing to restore
    assert (folder / kafka.STAGES_FILE).read_text().split() == ["test-counts", "test-other-counts"]
    _checkpoint(folder, "run-a", 1, mtime=time.time() + 60)            # written after that start
    assert kafka.may_drop_state(both, job="test-job") is False          # same stages: no dropping
    _checkpoint(folder, "run-a", 2, mtime=time.time() + 120)
    assert kafka.may_drop_state([Counts()], job="test-job") is True     # a stage was removed
    assert "removed: test-other-counts" in capsys.readouterr().out
    # That start stopped before its first checkpoint: the checkpoint still holds the removed stage.
    for number in (1, 2):
        os.utime(folder / "run-a" / f"chk-{number}" / "_metadata", (0, 0))
    assert kafka.may_drop_state([Counts()], job="test-job") is True
    assert "stopped before its first checkpoint" in capsys.readouterr().out
    # Checkpoints from before the list of stages was saved.
    (folder / kafka.STAGES_FILE).unlink()
    assert kafka.may_drop_state([Counts()], job="test-job") is True


def _settings(env) -> dict:
    return dict(env._j_stream_execution_environment.getConfiguration().toMap())


@pytest.mark.flink
def test_an_unbounded_job_saves_checkpoints_to_files(monkeypatch, tmp_path):
    """In memory, a job's checkpoint may be at most 5 MB; S8's models are bigger."""
    monkeypatch.setenv("ACE_CHECKPOINT_DIR", str(tmp_path))
    settings = _settings(kafka.build_job(Counts(), "localhost:9092"))
    assert settings["execution.checkpointing.storage"] == "filesystem"
    assert settings["execution.checkpointing.dir"] == kafka.checkpoint_dir(Counts())
    assert settings["execution.checkpointing.externalized-checkpoint-retention"] == "RETAIN_ON_CANCELLATION"
    assert "execution.state-recovery.path" not in settings   # nothing to restore yet
    assert "execution.checkpointing.dir" not in _settings(kafka.build_job(OtherCounts(), "localhost:9092", bounded=True))


@pytest.mark.flink
def test_an_unbounded_job_starts_from_its_latest_checkpoint(monkeypatch, tmp_path):
    monkeypatch.setenv("ACE_CHECKPOINT_DIR", str(tmp_path))
    chk = _checkpoint(tmp_path / "test-counts", "run-a", 4, mtime=1_000)
    settings = _settings(kafka.build_job(Counts(), "localhost:9092"))
    assert settings["execution.state-recovery.path"] == chk.resolve().as_uri()
    assert settings["execution.state-recovery.claim-mode"] == "CLAIM"
    assert settings["execution.state-recovery.ignore-unclaimed-state"] == "true"   # no saved stages yet
    # Restarted with the same stages after a newer checkpoint: unmatched state is an error.
    _checkpoint(tmp_path / "test-counts", "run-b", 5, mtime=time.time() + 60)
    settings = _settings(kafka.build_job(Counts(), "localhost:9092"))
    assert settings["execution.state-recovery.ignore-unclaimed-state"] == "false"
    # A bounded run (tests, backfills) never restores.
    assert "execution.state-recovery.path" not in _settings(kafka.build_job(Counts(), "localhost:9092", bounded=True))


@pytest.mark.flink
def test_every_operator_with_state_has_a_uid_from_its_stage():
    """A checkpoint's state is matched to operators by uid. Without one, Flink derives
    the id from the operator's place in the job, so adding a stage to a job could
    stop the others' state from being restored."""
    env = kafka.build_job([Counts(), OtherCounts()], "localhost:9092", bounded=True)
    nodes = env._generate_stream_graph(clear_transformations=False).getStreamNodes().toArray()
    stateful = [node for node in nodes
                if node.getStateKeySerializer() is not None or node.getOperatorName().startswith("Source: Kafka")]
    uids = [node.getTransformationUID() for node in stateful]
    assert len(stateful) == 2 * 3   # per stage: the Kafka source, the windows, the publish step
    assert all(uid and uid.split("/")[0] in {"test-counts", "test-other-counts"} for uid in uids)
    assert len(set(uids)) == len(uids)


REPO = Path(__file__).resolve().parents[3]
LOAD_S4 = ("from ace.kafka import load_stage; "
           "print(type(load_stage('s4_demand_frequency.stage:DemandFrequency')).__name__)")


@pytest.mark.parametrize("folder", [".", "streaming"])
def test_load_stage_finds_a_real_stage_from_the_root_and_from_streaming(folder):
    """The README command works from both folders. A fresh Python, so pytest's own paths don't help."""
    env = {key: value for key, value in os.environ.items() if key != "PYTHONPATH"}
    env["PYTHONPATH"] = str(REPO / "shared" / "python")   # ace itself, as pip install -e gives it
    result = subprocess.run([sys.executable, "-c", LOAD_S4], cwd=REPO / folder, env=env,
                            capture_output=True, text=True, timeout=120)
    assert result.returncode == 0, result.stderr
    assert result.stdout.strip() == "DemandFrequency"


@pytest.mark.flink
def test_build_job_reads_the_input_topic_and_writes_to_kafka():
    import json

    env = kafka.build_job(Counts(), "localhost:9092", bounded=True)
    nodes = [node["contents"] for node in json.loads(env.get_execution_plan())["nodes"]]
    assert "Source: Kafka skills.demand" in nodes
    assert nodes.count("Kafka sink: Writer") == 1

    # Two stages in one job: each keeps its own Kafka source and sink.
    env = kafka.build_job([Counts(), OtherCounts()], "localhost:9092", bounded=True)
    nodes = [node["contents"] for node in json.loads(env.get_execution_plan())["nodes"]]
    assert nodes.count("Source: Kafka skills.demand") == 2
    assert nodes.count("Kafka sink: Writer") == 2


@pytest.mark.flink
def test_stages_sharing_an_input_report_its_invalid_records_once(monkeypatch):
    """S7's hourly and daily branches both check threats.events; errors.invalid gets each bad event once."""
    from pyflink.common import Types

    pair = Types.TUPLE([Types.STRING(), Types.STRING()])
    records = [("skills.demand", "{not json")]
    outputs = []
    # Kafka itself is replaced: each stage reads the list and its outputs are collected.
    monkeypatch.setattr(kafka, "read_topics",
                        lambda env, topics, servers, group_id, bounded=False:
                        env.from_collection(records, type_info=pair))
    monkeypatch.setattr(kafka, "write_topics",
                        lambda stream, servers, stage_name="ace": outputs.append(stream))
    kafka.build_job([Counts(), OtherCounts()], "localhost:9092", bounded=True)
    rows = outputs[0].union(outputs[1]).map(lambda out: (out[0], out[1]), output_type=pair)
    with rows.execute_and_collect() as results:
        invalid = [tuple(row) for row in results if row[0] == "errors.invalid"]
    assert invalid == [("errors.invalid", "skills.demand")]


class Ignores(RecordStage):
    """Checks its input and publishes nothing."""

    name = "test-ignores"
    inputs = ("skills.demand",)

    def process(self, topic, record, memory):
        return []


class Rejects(RecordStage):
    """Reports every valid record as invalid itself, as S6 and S8 do for records they cannot use."""

    name = "test-rejects"
    inputs = ("skills.demand",)

    def process(self, topic, record, memory):
        yield contracts.INVALID_TOPIC, contracts.invalid_record(topic, self.name, "rejected", record)


@pytest.mark.flink
def test_a_later_stage_still_reports_its_own_errors_on_a_shared_input(monkeypatch):
    """Only repeated input-check errors are skipped; an error the stage reports itself is kept."""
    import json

    from pyflink.common import Types

    pair = Types.TUPLE([Types.STRING(), Types.STRING()])
    valid = {"event_id": "0b6c1f4e-2f0a-4c4e-9d43-7a1e2b3c4d5e", "source": "adzuna",
             "country": "DE", "posted_date": "2026-10-01", "skills": ["SIEM"]}
    records = [("skills.demand", "{not json"), ("skills.demand", json.dumps(valid))]
    outputs = []
    monkeypatch.setattr(kafka, "read_topics",
                        lambda env, topics, servers, group_id, bounded=False:
                        env.from_collection(records, type_info=pair))
    monkeypatch.setattr(kafka, "write_topics",
                        lambda stream, servers, stage_name="ace": outputs.append(stream))
    kafka.build_job([Ignores(), Rejects()], "localhost:9092", bounded=True)
    rows = (outputs[0].union(outputs[1])
            .filter(lambda out: out[0] == "errors.invalid")
            .map(lambda out: out[2], output_type=Types.STRING()))
    with rows.execute_and_collect() as results:
        reported = sorted((error["producer"], error["reason"]) for error in map(json.loads, results))
    # The bad JSON is reported once, by the first stage; the second stage's own error is kept.
    assert [producer for producer, _ in reported] == ["test-ignores", "test-rejects"]
    assert reported[1][1] == "rejected"
