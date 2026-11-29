# ACE – Agentic Cybersecurity Education Optimizer

ACE collects cybersecurity job ads, professional profiles, education programmes, workforce reports and threat data with separate AI agents, streams them through Kafka, stores them in Cassandra, and shows skill Demand, skill Supply, the Skills Gap and threats per country on choropleth maps and dashboards. It is a European counterpart to [CyberSeek](https://www.cyberseek.org).

Joint project for the **Open Source Technologies (OST)** and **Stream Mining (SM)** courses, supervised by Imre Lendak.

- Architecture and work plan: [docs/ARCHITECTURE.md](docs/ARCHITECTURE.md)
- How we work (branches, pull requests): [CONTRIBUTING.md](CONTRIBUTING.md)

![ACE architecture](docs/images/architecture.png)

## Team

| Member | Area | Stream stages | Dashboard |
| --- | --- | --- | --- |
| M1 – Singh Multani Gurinder | Job ads and profile agents; Skill Taxonomy | S1 near-duplicate filter, S2 skill extraction | Role explorer (career pathway) |
| M2 – Ullah Asad | Kafka, Cassandra, sink, deployment, monitoring | S3 Top 10 (Space-Saving), S4 Demand frequency (Count-Min) | Skills demand |
| M3 – Bailey Kelen | Batch forecasting, Skills Gap, LLM module | S5 Supply frequency (exponential histograms), S6 drift detection (ADWIN) | Supply, gap and forecast |
| M4 – Roomi Babar Ali | API and web app shell, Europe map, threat agent | S7 threat frequency, S8 burst detection (Half-Space Trees) | Threat landscape |
| M5 – Richartz Lena | Education, workforce and platform analysis agents | S9 emerging skills (Lossy Counting), S10 hiring companies (HyperLogLog) | Education and workforce |

## Repository layout

```
agents/          all agents (one subfolder per agent, owned by its member)
streaming/       all stream stages S1–S10, one folder per stage
storage/cql/     M2  Cassandra schema
batch/           M3  forecasting and gap analysis jobs
api/             M4  FastAPI service (each member adds own endpoints)
dashboard/       M4  React app shell + Europe map; one dashboard per member
deploy/          M2  Kafka topic setup, Kubernetes manifests
shared/schemas/  all Kafka message contracts (JSON Schema) and topics.csv
shared/taxonomy/ all Skill Taxonomy: skills, certifications, ECSF roles (M1 merges)
shared/python/   M2  shared code: stage base, contracts; skill matcher (M1)
docs/            architecture, report, slides
```

## Running the project

Requirements: a current Docker Desktop and Git. The start command was tested with Docker Compose v5.7.0; older versions may reject the `include:` block in `docker-compose.yml` or stop `--wait` with an error when `kafka-init` and `cassandra-init` finish. Check yours with `docker compose version` and update Docker Desktop if it is older. The commands work the same in PowerShell, bash and zsh.

### First time only

```bash
git clone https://github.com/asad972/Agentic-cybersecurity-education-optimizer--ACE.git
cd Agentic-cybersecurity-education-optimizer--ACE
cp .env.example .env          # add your own API keys; never commit .env
```

### Start

Start Docker Desktop first, then run from the repository root:

```bash
docker compose up -d --build --wait
```

This one command builds and starts the whole stack in the right order:

1. Kafka and Cassandra
2. `kafka-init` and `cassandra-init`, which create the topics and the tables and then stop
3. the sink, which copies Kafka topics into Cassandra
4. the API, once the tables exist
5. the dashboard, once the API is healthy

`--wait` returns when every service is running or finished. The first start takes a few minutes, because Docker downloads the images and Cassandra needs 1–2 minutes to start.

### Check that it is running

```bash
docker compose ps -a
```

All services should show `Up` or `healthy`. `kafka-init` and `cassandra-init` show `Exited (0)`, which is normal: they finished their setup.

| Service | Address |
| --- | --- |
| Dashboard | http://localhost:5173 |
| API (interactive docs) | http://localhost:8000/docs |
| API readiness | http://localhost:8000/ready shows `"database": "connected"` |
| Kafka UI | http://localhost:8080 |
| Kafka (from your machine) | `localhost:9092` |
| Kafka (from other containers) | `kafka:29092` |
| Cassandra (CQL) | `localhost:9042`, keyspace `ace` |

The dashboard and API ports can be changed: set `ACE_DASHBOARD_PORT` or `ACE_API_PORT` in your shell before the start command, and use that port in the addresses above. The dashboard in Docker always calls the API on port 8000, so only move the API when you don't need the dashboard.

The dashboard shows numbers only after data has passed through the pipeline. The agents and stream stages run separately; see the README in each folder under `agents/` and `streaming/`.

### After changing code

Run the start command again. `--build` rebuilds only the images whose files changed, and Compose restarts only the services that changed.

### Logs

```bash
docker compose logs -f api              # follow one service (Ctrl+C to stop)
docker compose logs cassandra-init      # did the schema load?
docker compose logs kafka-init          # were the topics created?
```

### Stop

```bash
docker compose down           # stop everything, keep the data
docker compose down -v        # stop everything and delete the stored data
```

### Run one part alone

The API and the dashboard keep their own compose files, so you can work on one without the rest: see [api/README.md](api/README.md) and [dashboard/README.md](dashboard/README.md). Those files publish the same ports as the full stack (8000 and 5173, or `ACE_API_PORT` and `ACE_DASHBOARD_PORT` if you set them), so first stop only the part you replace and leave the rest running:

```bash
docker compose stop dashboard       # before starting the dashboard alone; it uses the full stack's API
docker compose stop api dashboard   # before starting the API alone; the full stack's dashboard only reaches the full stack's API
```

To go back, stop the part you started alone, then run the start command again.

### Troubleshooting

- **`container name "/ace-kafka" is already in use`:** containers from an older setup still exist. List them with `docker ps -a`, remove the old ones with `docker rm -f <name>`, then start again.
- **`port is already allocated`:** another program, or the API or dashboard started on its own, is using that port. Stop it, or stop that part of the full stack before starting it alone (see [Run one part alone](#run-one-part-alone)).
- **The dashboard opens but stays empty:** check http://localhost:8000/ready. If it does not say `connected`, Cassandra is still starting; wait a minute and reload.

## Data

The large datasets are not stored in this repository. Download them from where they are published into a `data/` folder in the repository root; Git ignores that folder.

| Dataset | Used for | Published at | Licence | Size |
| --- | --- | --- | --- | --- |
| German job postings, 2015–2026 | Demand: job ads for S1–S4, S6, S9 and S10 | [mischeiwiller/german-job-postings](https://huggingface.co/datasets/mischeiwiller/german-job-postings) on Hugging Face | Hugging Face open research terms | 70,584 job ads, one 4.5 MB Parquet file |
| Stack Overflow Developer Survey 2025 | Supply: profiles for S2 and S5 | [survey.stackoverflow.co](https://survey.stackoverflow.co/), CSV in [StackExchange/Survey](https://github.com/StackExchange/Survey) | [ODbL 1.0](https://opendatacommons.org/licenses/odbl/1-0/) | 49,191 responses, one 141 MB CSV file |

Smaller inputs are already in this repository:

- `shared/testdata/`: 200 synthetic job ads and 200 synthetic profiles, used by the tests and for a quick run without downloads
- `agents/m5/sources/isc2_workforce_studies.json` and `agents/m5/platform_evidence.json`: reviewed figures from the ISC2 workforce studies and the platform comparison
- `agents/m5/testdata/`: synthetic CYBERHEAD programmes; the education agent fetches the real ones from ENISA with `--enisa` (see [agents/m5/README.md](agents/m5/README.md))
- Threat events come live from OTX and AbuseIPDB and need API keys in `.env`; without keys, `--fixture` creates synthetic events (see [agents/threat/README.md](agents/threat/README.md))

### Download

PowerShell:

```powershell
New-Item -ItemType Directory -Force -Path data/german-job-postings, data/stackoverflow | Out-Null
$ProgressPreference = 'SilentlyContinue'   # Windows PowerShell 5.1 downloads much faster without the progress bar
Invoke-WebRequest -Uri 'https://huggingface.co/api/datasets/mischeiwiller/german-job-postings/parquet/default/train/0.parquet' -OutFile 'data/german-job-postings/0.parquet'
Invoke-WebRequest -Uri 'https://github.com/StackExchange/Survey/raw/refs/heads/main/packages/archive/2025/results.csv' -OutFile 'data/stackoverflow/results_2025.csv'
```

bash or zsh:

```bash
mkdir -p data/german-job-postings data/stackoverflow
curl -L -o data/german-job-postings/0.parquet https://huggingface.co/api/datasets/mischeiwiller/german-job-postings/parquet/default/train/0.parquet
curl -L -o data/stackoverflow/results_2025.csv https://github.com/StackExchange/Survey/raw/refs/heads/main/packages/archive/2025/results.csv
```

### Check the files

The agents run with Python 3.11 outside Docker. Install what they need once, then do a dry run, which reads and checks every record without sending anything to Kafka (PowerShell; in bash use `export PYTHONPATH=shared/python:agents`):

```powershell
pip install -e shared/python kafka-python==2.2.15 cassandra-driver==3.30.1 pyarrow==19.0.1
$env:PYTHONPATH = 'shared/python;agents'
python -m job_ads --input data/german-job-postings/0.parquet --dataset german_job_postings --seconds-per-day 0 --dry-run
python -m profiles --input data/stackoverflow/results_2025.csv --dataset stackoverflow_2025 --default-profile-date 2025-06-01 --seconds-per-day 0 --dry-run
```

The last lines should read:

```text
Dry-run complete: 70464 valid raw.jobs, 4 invalid, 116 skipped
Dry-run complete: 504 valid raw.profiles, 0 invalid, 48687 skipped
```

The 116 skipped job ads have no usable region. The 48,687 skipped survey answers come from outside Europe or from respondents without a security role or skill.

### Replay into the running stack

Start the stack first (see [Start](#start)). The replay sends the records to Kafka in date order; `REPLAY_SECONDS_PER_DAY` sets the pace. At `0.05`, the eleven years of job ads take about 3 minutes; at the default `5.0`, about 5.5 hours.

```powershell
$env:PYTHONPATH = 'shared/python;agents'
$env:REPLAY_SECONDS_PER_DAY = '0.05'
python -m job_ads --input data/german-job-postings/0.parquet --dataset german_job_postings --bootstrap-servers localhost:9092 --cassandra-hosts localhost
python -m profiles --input data/stackoverflow/results_2025.csv --dataset stackoverflow_2025 --default-profile-date 2025-06-01 --bootstrap-servers localhost:9092 --cassandra-hosts localhost
```

Each agent saves its position in Cassandra, so a replay that stops continues where it left off. More options are in [agents/job_ads/README.md](agents/job_ads/README.md) and [agents/profiles/README.md](agents/profiles/README.md).

## Key dates

| Date (2026) | Milestone |
| --- | --- |
| Oct 19 | Architecture and per-member work plan due |
| Nov 26, 12:00 CET | Early submission (secures December exam slots) |
| Nov 30 – Dec 4 | Early project defenses |
| Dec 6, 12:00 CET | Late submission deadline |
