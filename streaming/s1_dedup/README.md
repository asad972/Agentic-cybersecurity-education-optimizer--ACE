# S1 Near-Duplicate Job Filter (`s1_dedup`)

**Owner:** M1  
**Input topic:** `raw.jobs`  
**Output topic:** `jobs.clean`  
**Metric:** `duplicates_removed_total`

## Overview
`S1DedupStage` subclasses `ace.stage.RecordStage` and partitions state per `country` (the Kafka key of `raw.jobs`). For each incoming job advertisement:

1. **Sliding window eviction (`window_days=30`):** Tracks `latest_date` per country (ignoring dates more than 1 day ahead of the newest date seen so far so a wrong future `posted_date` cannot empty the window) and evicts expired entries simultaneously from `seen_ids`, `history`, `signatures`, and `MinHashLSH`.
2. **Exact ID deduplication:** Drops repeated `event_id` records immediately and increments `duplicates_removed_total`.
3. **MinHash + LSH similarity check:** Computes deterministic 128-permutation MinHash signatures (`seed=42`) over normalized unigrams and bigrams (`job_title`, `company`, `description`), queries `datasketch.MinHashLSH` (`lsh_threshold=0.6`) for candidate IDs, looks up candidate signatures in O(1) via `memory["signatures"]`, and verifies exact Jaccard similarity (`>= 0.75`).

## Running Tests
```powershell
python -m pytest streaming/s1_dedup -m "not flink"
```

## Run

| File | What it does |
| --- | --- |
| `__main__.py` | Runs S1 near-duplicate filtering over a file of `raw.jobs` messages and writes `jobs_clean.jsonl` and `invalid.jsonl` |
| `fixtures/raw_jobs.jsonl` | Four sample job ads (two unique, one duplicate, one invalid) for tests and a Docker smoke test |
| `Dockerfile` | The stage image (`runtime`) and an image that runs S1's tests (`test`) |

On a file of `raw.jobs` messages, one JSON message per line, from `streaming/`:

```powershell
python -m s1_dedup --input s1_dedup/fixtures/raw_jobs.jsonl --output-dir out
```

`--engine flink` runs the same records on a local Flink instead (needs Java). Reading from and publishing to Kafka belongs to the deployment.

In Docker, from the repository root (name the `runtime` stage; without `--target`, Docker builds the `test` stage):

```powershell
docker build --target runtime -f streaming/s1_dedup/Dockerfile -t ace-s1 .
docker run --rm ace-s1 --input s1_dedup/fixtures/raw_jobs.jsonl --output-dir /output --engine flink
```

The image has no default input, so it never processes the fake job ads unless asked to; started without arguments it prints the usage and exits. To run S1's tests in Docker:

```powershell
docker build --target test -f streaming/s1_dedup/Dockerfile -t ace-s1-test .
docker run --rm ace-s1-test -m "not flink" streaming/s1_dedup
```
