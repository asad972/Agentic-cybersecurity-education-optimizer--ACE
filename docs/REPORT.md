# ACE: Agentic Cybersecurity Education Optimizer

Singh Multani Gurinder, Ullah Asad, Bailey Kelen, Roomi Babar Ali, Richartz Lena

OST & SM joint project, 2026

<!--
HOW TO ADD YOUR PART (delete nothing outside your own markers)

- Write only between the START and END markers that carry your M number.
- Order and page limits follow the professor's brief: abstract ≤ 200 words,
  introduction ≤ 1 page, datasets ≤ 1 page, architecture 2 pages,
  testing/experiments 2 pages, 10–15 references in total.
- Cite in APA style in the text, e.g. (Carbone et al., 2017). No numbered
  citations and no reference list inside a section.
- Put the full APA entry for every source you cite under your name in
  "Reference candidates" at the end. Allowed: conference or journal papers and
  official reports from 2016 or later; no books or course materials. Mark an
  older paper with (OLD) if you think it must stay; the team keeps 2–3 at most.
- Images go in docs/images/ and are linked as images/<file>.png.
- Figures and tables are numbered in reading order: the architecture section
  has Figure 1 and Table 1, so the testing section starts at Table 2.
- Write as the team ("we"), not "M3 did". Who did what goes on the slides.
-->

## Abstract

<!-- M4 START: structured abstract, at most 200 words.
     Background, goal, method, results, impact (one or two sentences each). -->

The United States has CyberSeek, but Europe has no public, country-level view
of the cybersecurity skills employers ask for, the skills the workforce offers
and how threats develop. ACE, the Agentic
Cybersecurity Education Optimizer, provides such a view for 32 countries: the
EU27, the EEA, the United Kingdom and Switzerland. Separate agents
collect job ads, education programmes, workforce figures and threat events, and
publish every record to Kafka. Ten stream-mining stages on Apache Flink use
bounded-memory summaries and online detectors to find the Top 10 skills,
Demand and Supply, drift, emerging skills, hiring companies and threat bursts.
Cassandra stores the results. Batch jobs forecast Demand and compute the
Skills Gap, and a FastAPI and React application shows everything on maps and
dashboards with live alerts. In deterministic experiments, the Supply estimate
had a mean relative error of about 2.6%, and drift detection found every
injected shift after a median of three to four days, with no false alerts. No
forecasting model was best for every Demand pattern. ACE shows that such a
view can be built from open sources with bounded memory, and it is a base for
adding live job and profile sources.

<!-- M4 END -->

## 1 Introduction

<!-- M4 START: at most 1 page with the M5 paragraph below.
     The problem, the goal of ACE, and references to relevant papers,
     standards and technologies. -->

Organisations in Europe, as elsewhere, report a lasting shortage of
cybersecurity professionals, and what is missing is specific skills as much as
people (ISC2, 2024). Educators, students and policy makers therefore need to
know which skills are asked for in which country, how many people offer them,
and how this changes over time. The evidence exists, but it is scattered. Job
ads appear on national portals and in datasets with different formats. Survey
answers describe skills in free text, programme catalogues list what is
taught, and workforce studies often report only regional or EU-wide totals.
Threats are no different. Public threat-intelligence feeds publish
observations continuously and worldwide, and annual reports such as the ENISA
Threat Landscape summarise them for Europe (ENISA, 2024). Neither shows how
activity develops in each country, or when one country sees an unusual rise.

The goal of ACE is to connect these sources in one country-level view: skill
Demand (how often job ads ask for a Skill), skill Supply (how many profiles
show it), the Skills Gap between the two, and threat activity. Every mention is
matched against one closed Skill Taxonomy based on the European Cybersecurity
Skills Framework (ECSF) (ENISA, 2022), so that Demand and Supply are counted in
the same terms and can be compared.

The project brief requires Kafka for ingestion, Cassandra for storage,
Kubernetes or Docker Swarm for deployment, and no Apache Spark. This leads to
an event-driven design: agents publish every record to Kafka, and later
components meet only through Kafka topics, Cassandra tables or the REST API,
so any period can be replayed. Because the data arrive as unbounded streams,
most of the analysis is stream mining. Ten stages on Apache Flink use event
time and checkpointed state (Carbone et al., 2017), and the counting stages
keep summaries of bounded size instead of re-reading history. For threats,
hourly windows are closed by watermarks, so late observations are still
counted in the hour they belong to (Akidau et al., 2021), and bursts are found
with Half-Space Trees, an online anomaly detector for evolving streams
(Tan et al., 2011), as implemented in River (Montiel et al., 2021). Every
service runs in its own container, and Kubernetes manifests deploy the core
services.

The rest of this report describes the datasets (Section 2), the system
architecture (Section 3), and our tests and experiments (Section 4).

<!-- M4 END -->

<!-- M5 START: 3–4 sentences on similar platforms (CyberSeek, ENISA ECSF),
     shortened from docs/M5-related-work.md. -->

CyberSeek combines US cybersecurity workforce figures with career pathways
and information on skills development. It is a model for what ACE should
offer, not a source of European country values. ENISA's European
Cybersecurity Skills Framework (ECSF) defines 12 cybersecurity role profiles,
each with tasks, skills, knowledge and competences (ENISA, 2022). We use the
ECSF to link education programmes to cybersecurity roles, and check each link
against what the programme itself describes.

<!-- M5 END -->

## 2 Datasets

<!-- M1 START: at most 1 page with the M5 paragraph below.
     Each dataset: source, period, size, licence or terms, how it is used,
     and its limits (for example Supply only for DE, GB and FR). -->

Demand comes from the `mischeiwiller/german-job-postings` archive on Hugging Face: 70,584 German-language listings from 2015 to 2026, taken from Bundesagentur für Arbeit records and published as Parquet under Hugging Face's open research terms. Our job-ads collector maps the `nuts_code` and `region` fields to ISO 3166-1 alpha-2 country codes within our 32 countries. It builds a text description from the ESCO occupation and skill tags already attached to each listing (European Commission, 2022), checks every record against the `raw.jobs` schema and replays the whole archive into S1 and S2 in event-time order. The archive has two limits. Its free-text column, `description_derived`, is empty in all 70,584 rows, so historical Demand rests on the ESCO tags rather than on the wording of the ads. Coverage is also almost entirely German-speaking: 70,111 rows for `DE`, 355 for `AT` and 2 for `CH`, while 116 rows without a usable region are skipped. The collector can also poll the live Adzuna and Bundesagentur für Arbeit APIs, but this needs API credentials and is not part of the offline replay.

Supply comes from the 2025 Stack Overflow Developer Survey (Stack Overflow, 2025), published as CSV microdata under the Open Database License (ODbL). The profile collector keeps European respondents, removes direct identifiers and maps each respondent's developer or security role and technology stack onto `raw.profiles`. Each record gets an event ID scoped to the survey year and is replayed through S2 and S5, which keep the rolling 365-day Supply counts that the monthly Skills Gap job uses. The survey reaches only developers who chose to answer it. Security roles close to software engineering are therefore better represented than operational ones, such as Tier-1 SOC analysts or GRC auditors, and most European answers come from `DE`, `GB` and `FR`.

For tests that must run without downloads, `shared/testdata/` holds two synthetic JSONL files under the repository's licence, `jobs_sample.jsonl` and `profiles_sample.jsonl`, with 200 fixed-seed records each. They check schema validation and event-time ordering, not real labour-market frequencies.

<!-- M1 END -->

<!-- M5 START: 3–4 sentences on CYBERHEAD and the ISC2 workforce studies and
     their limits, shortened from docs/M5-related-work.md. -->

CYBERHEAD is a crowd-sourced catalogue of cybersecurity higher-education
programmes. It lists only the programmes someone has submitted, so it is not
a complete census. We use it to find learning opportunities, and we read each
programme's description before mapping it to a role. The ISC2 workforce
studies give global and regional estimates (ISC2, 2024); country figures
appear only in some editions. We keep each figure with its year and
geography, and never derive country values from regional totals. ISC2's
workforce gap is an estimated shortfall between supply and demand, not a
count of open jobs.

<!-- M5 END -->

## 3 System architecture

<!-- M2 START -->

ACE is an event-driven system of loosely coupled services, each in its own
Docker container. Components connect only through Kafka topics, Cassandra
tables or the REST API, so each member can build and test a component alone,
and any data can be replayed through the whole pipeline again.

![Figure 1: ACE system architecture. The numbers follow the data from the online sources (1) to the web application (7), and each box names its owner.](images/architecture-report.png)

*Figure 1: ACE system architecture. The numbers follow the data from the
online sources (1) to the web application (7), and each box names its owner.*

### Data flow

Agents (2 in Figure 1) collect Job Ads (a German job-ad history, 2015–2026),
profiles (the Stack Overflow Developer Survey), Education Programmes (ENISA's
CYBERHEAD), workforce figures (ISC2), Threat Events (OTX and AbuseIPDB) and a
comparison of similar platforms. Agents that read free text share one AI model
module with a cache and a daily budget. Every six hours, a planning
orchestrator checks how recent the data in Kafka is and publishes up to five
collection tasks for the agents. Ten stream stages on Apache Flink (4) read
from Kafka (3) and publish counts, rankings and alerts back to it. A sink
stores everything in Cassandra (5), batch jobs (6) add forecasts and the
Skills Gap, and a FastAPI service with a React application (7) shows them. The
job agent can also poll live job APIs, but they need API keys, so all results
in this report come from the historical replay.

Every Skill, Certification and Role is an entry in one closed Skill Taxonomy
based on the ECSF (ENISA, 2022); other mentions are counted as Unmapped
Skills. Demand and Supply use the same
keys, so they can be compared.

### Ingestion and stream processing

Agents publish only to Kafka. A durable, replayable log separates producers
from consumers, so a bug fix can reprocess history by reading a topic again.
All 20 topics, with their JSON Schema and key, are listed in one file. A
message that fails its schema goes to `errors.invalid` and is counted. Topics
are keyed by country code, so one Country's events stay in order, and
historical datasets are replayed in date order along the same path as live
data.

The ten stages (Table 1) run as three PyFlink jobs, which give event-time
windows, watermarks and checkpointed state on Kafka (Carbone et al., 2017).
S7 and S8 each run as their own job, and the other eight stages share one job,
because each job is a Java process of about 700 MB. Each job saves its state
and offsets every 60 seconds, so a restarted job continues where it stopped.

| Stage | Task | Algorithm |
| --- | --- | --- |
| S1 | Remove near-duplicate Job Ads | MinHash + LSH |
| S2 | Extract Skills, Certifications, ECSF Role | Taxonomy match + AI model |
| S3 | Top 10 Skills and Certifications, 30 days | Space-Saving |
| S4 | Daily Demand per Country | Count-Min Sketch |
| S5 | Supply per Country, 365 days | DGIM (exponential histograms) |
| S6 | Demand drift | ADWIN |
| S7 | Threat counts per hour and day | Tumbling windows |
| S8 | Threat bursts per Country | Half-Space Trees |
| S9 | Emerging Unmapped Skills | Lossy Counting |
| S10 | Distinct hiring companies | HyperLogLog |

*Table 1: The ten stream stages, two per team member.*

A shared stage base enforces the common rules, so a stage supplies only its
algorithm. Windows use the date inside the record, not the arrival time;
records more than one hour late (15 minutes for threats) are set aside and
counted. The same code also runs as plain Python under the same watermark
rules, so every stage is tested with fake records.

**S3 Top 10** keeps one Space-Saving summary (Metwally et al., 2005) with
k = 100 counters per Country, day and kind (Skill or Certification). A count
is at most N/k too high, here 1% of the N mentions, and every item above that
share is sure to be kept. Two summaries can be merged into one, so when a day
closes, the stage merges it with the 29 days before it and publishes the
30-day Top 10. Memory stays at 30 days × 2 kinds × 100 counters per Country.

**S4 Demand frequency** keeps one Count-Min Sketch (Cormode, 2017) per
Country and day, with depth d = 5 and width w = 2048. An estimate is
never below the true count and, with probability 1 − e^−d (about 99.3%), at
most (e/w)·N above it, which is 0.13% of that day's N mentions. A sketch
cannot list its keys, so the closed taxonomy is what makes it usable: when the
day closes, the stage asks the sketch for every taxonomy entry. The number of
Job Ads per day is counted exactly. Both stages trade a small, bounded error
for fixed memory.

<!-- M2 END -->

<!-- M5 START: 2–3 sentences on S9 (Lossy Counting) and S10 (HyperLogLog),
     in the same style as the S3 and S4 paragraphs above. -->

**S9 Emerging skills** uses Lossy Counting to keep approximate counts of the
frequent Unmapped Skill mentions per Country and day. It reports 30-day
candidates with their error bounds for people to review; nothing is added to
the taxonomy automatically. **S10 Hiring companies** merges daily HyperLogLog
sketches (Cormode, 2017) per Country over 30 days to estimate how many
distinct organisations are hiring, without storing which companies they are.
Both keep bounded-memory summaries, so their outputs are estimates, not exact
counts.

<!-- M5 END -->

<!-- M2 START -->

### Storage, batch and serving

Cassandra tables are designed from the queries: one table per dashboard
question, partitioned so that a query reads one partition. The sink writes
every message as an upsert on the full primary key and commits the Kafka
offset only afterwards, so a replay or a restarted stage rewrites identical
rows instead of adding duplicates.

Batch jobs use pandas, statsmodels and LightGBM, not Spark. Every week, the
forecast job predicts monthly Skill Demand 12 months ahead per Country and for
Europe, keeping whichever of SARIMA and LightGBM was more accurate on the last
three known months. Every month, the gap job divides Demand by Supply. The
FastAPI service is the only reader of Cassandra for the web application, and
pushes alerts from Kafka to the browser over a WebSocket.

Every component is packaged as a Docker image, and development runs on Docker
Compose. The Kubernetes manifests deploy Kafka and Cassandra as three-node
StatefulSets with replication factor 3, a Flink cluster with one JobManager
and two TaskManagers, the sink, the API, the web application behind an
Ingress, the threat agent, the platform agent as a one-off Job, and the batch
jobs as CronJobs. The other agents, the AI model server and the stage jobs on
the Flink cluster are not in the manifests yet. Prometheus and Grafana show
pipeline health, including late and invalid records and the AI model's daily
spend.

<!-- M2 END -->

## 4 Testing and experiments

<!-- M3 START: at most 2 pages with the lines below. Move your text from
     docs/M3-testing-experiments.md here, with APA citations, written as the
     team. Your results table is Table 2. -->

### Method

We combined automated tests with a deterministic experiment harness. Offline
tests use fake records to check JSON contracts, event-time boundaries, late
data, replay suppression, checkpoint restoration, configuration errors and
failure handling without Kafka or Cassandra. Separately marked integration
tests cover PyFlink and Cassandra. The experiment harness imports the
production code for S5, S6 and forecasting instead of reimplementing it. It uses
seed `20261122`, records its Python and library versions, rounds metrics to four
decimal places and reproduces the checked-in result file in a Linux Docker
image. Stream and forecast experiments use separate environments because River
0.23 requires pandas below version 3, while the forecast package pins pandas
3.1.1.

For S5, we compared every DGIM exponential-histogram estimate (Datar et al.,
2002) with an exact inclusive 365-day rolling sum. Each of the stationary,
seasonal and bursty Supply scenarios contains 100 fixed-seed trials of 730
daily counts. We recorded relative and absolute error, bucket count and the
number of active profiles each bucket represents, and checked the bucket
size, order and compression invariants after every observation.

For S6, we ran 100 trials of 365 observations through the River ADWIN
implementation that production uses (Montiel et al., 2021), with
`delta=0.002` and `clock=1`. Stationary
Demand had mean 20; upward and downward scenarios changed between means 20 and
40 on day 180. Nonnegative Gaussian noise had standard deviation 3. We measured
false alerts, correctly directed detections, misses and detection delay.

Forecast evaluation used synthetic data because ACE has no versioned
multi-year Demand series. Four 84-month series modelled stable seasonality,
trend plus seasonality, an abrupt level change and intermittent Demand. From
origins 48, 60 and 72, four methods forecast the next 12 months: seasonal
naive, SARIMA, LightGBM (Ke et al., 2017) and the selection policy used in
production. We measured MAE,
MAPE excluding zero actuals, nominal 95% interval coverage and interval width.

### Results

| Component | Scenario | Measured result |
| --- | --- | --- |
| S5 DGIM | Stationary / seasonal / bursty | mean relative error 2.57% / 2.61% / 2.57%; p95 4.30% / 4.35% / 4.32%; maximum 8.33%; at most 103 / 103 / 96 buckets |
| S6 ADWIN | Stationary | 0 of 100 trials produced a false alert |
| S6 ADWIN | Upward / downward shift | 100% detection; median delay 4 / 3 days; p95 delay 4 / 4 days; no wrong-direction alerts |
| Forecast | Stable seasonality | MAE SN/SARIMA/LightGBM/policy 2.0000 / 1.9162 / 2.4624 / 1.8382; policy coverage 97.22% |
| Forecast | Trend plus seasonality | MAE 7.2778 / 2.3528 / 4.7601 / 3.7954; policy coverage 52.78% |
| Forecast | Level change | MAE 6.6111 / 6.7237 / 3.7421 / 6.2985; policy coverage 86.11% |
| Forecast | Intermittent Demand | MAE 14.4722 / 12.3851 / 11.0912 / 11.7633; policy coverage 72.22% |

*Table 2: Deterministic S5, S6 and forecast experiment results. SN means
seasonal naive.*

DGIM's mean error stayed near 2.6%, and its 95th percentile stayed below the
configured 5% target in every workload. The 8.33% maximum came from small
early counts, where the allowed upward integer rounding is large compared
with the exact value; every absolute error still met the implemented bound. A
rolling population never needed more than 103 buckets, with up to 79.66
active profiles per bucket.

ADWIN produced no stationary or pre-change false alerts and detected every
injected shift in the expected direction. This supports the configuration for
clear sustained changes, but it does not establish a zero false-positive rate
on real Demand. No forecast model won every scenario. The production policy
was best for stable seasonality, SARIMA for trend, and LightGBM after the
level change and for intermittent Demand. Because the policy chooses on a
three-month holdout, it can pick a model that does worse over the following
12 months. Coverage ranged from 52.78% to 97.22%; LightGBM's recursively forecast
quantiles are not formally calibrated prediction intervals.

In the final run on the report branch, 326 shared and streaming tests outside
Flink passed, three Cassandra tests were skipped, 20 Flink tests were
deselected and one failed as expected. The forecast tests gave 44 passes and
two skips caused by the environment: live Cassandra and host-native
LightGBM/OpenMP. LightGBM ran in the canonical Linux image, where all seven
experiment-harness tests passed and the result file matched exactly. The
Docker PyFlink parity tests for S5 and S6 both passed.

These fixed-seed synthetic workloads cover only a few distributions and abrupt
changes. They leave out gradual drift, real reporting gaps, adversarial bursts
and latency or memory at production scale. With only three forecast origins
per scenario, the results show reproducible implementation behaviour and
bounded state, not how well ACE generalises to the real European labour
market.

<!-- M3 END -->

How the other stages are tested (one line each):

<!-- M1 START: one line on how S1 and S2 are tested. -->

- S1 is tested on synthetic duplicate and near-duplicate job ads in 30-day country windows, checking exact Jaccard similarity and MinHash-LSH filtering (Lee et al., 2022). S2 is tested with deterministic taxonomy fixtures, Unicode word-boundary cases and recorded structured LLM responses for skill and ECSF role extraction (Zhang et al., 2022).

<!-- M1 END -->

<!-- M2 START -->

- S3 and S4 are tested with fake job ads against exact counts. The S4 Kafka
  test sends ads for a made-up country through a real local Kafka and checks
  the daily counts that come out.

<!-- M2 END -->

<!-- M4 START: one line on how S7 and S8 are tested. -->

- S7 is tested with fake threat events against exact hourly and daily counts,
  including grace-period boundaries, repeated event IDs, late and invalid
  records and checkpoint serialisation; S8 is tested with synthetic hourly
  counts for warm-up, the score and upward gates, zero-filled quiet hours, the
  cooldown and checkpoint restore, and on the demo data it must find only the
  injected spike. For both stages, a real PyFlink run must match the plain
  Python runner.

<!-- M4 END -->

<!-- M5 START: one line on how S9 and S10 are tested. -->

- S9 and S10 are tested with deterministic fixtures that check the accuracy of frequencies and distinct counts, the approximation bounds, 30-day expiry, country isolation and replay.

<!-- M5 END -->

## References

- Akidau, T., Begoli, E., Chernyak, S., Hueske, F., Knight, K., Knowles, K., Mills, D., & Sotolongo, D. (2021). Watermarks in stream processing systems: Semantics and comparative analysis of Apache Flink and Google Cloud Dataflow. *Proceedings of the VLDB Endowment, 14*(12), 3135–3147. <https://doi.org/10.14778/3476311.3476389>
- Carbone, P., Ewen, S., Fóra, G., Haridi, S., Richter, S., & Tzoumas, K. (2017). State management in Apache Flink: Consistent stateful distributed stream processing. *Proceedings of the VLDB Endowment, 10*(12), 1718–1729. <https://doi.org/10.14778/3137765.3137777>
- Cormode, G. (2017). Data sketching. *Communications of the ACM, 60*(9), 48–55. <https://doi.org/10.1145/3080008>
- Datar, M., Gionis, A., Indyk, P., & Motwani, R. (2002). Maintaining stream statistics over sliding windows. *SIAM Journal on Computing, 31*(6), 1794–1813. <https://doi.org/10.1137/S0097539701398363>
- European Commission. (2022). *ESCO handbook: European Skills, Competences, Qualifications and Occupations* (v1.1). Publications Office of the European Union. <https://esco.ec.europa.eu/>
- European Union Agency for Cybersecurity (ENISA). (2022). *European Cybersecurity Skills Framework (ECSF)*. <https://www.enisa.europa.eu/topics/education/european-cybersecurity-skills-framework>
- European Union Agency for Cybersecurity (ENISA). (2024). *ENISA threat landscape 2024*. <https://www.enisa.europa.eu/publications/enisa-threat-landscape-2024>
- ISC2. (2024). *2024 ISC2 cybersecurity workforce study*. <https://www.isc2.org/Insights/2024/10/ISC2-2024-Cybersecurity-Workforce-Study>
- Ke, G., Meng, Q., Finley, T., Wang, T., Chen, W., Ma, W., Ye, Q., & Liu, T.-Y. (2017). LightGBM: A highly efficient gradient boosting decision tree. In *Advances in Neural Information Processing Systems 30*. <https://proceedings.neurips.cc/paper/2017/hash/6449f44a102fde848669bdd9eb6b76fa-Abstract.html>
- Lee, K., Ippolito, D., Nystrom, A., Zhang, C., Eck, D., Callison-Burch, C., & Carlini, N. (2022). Deduplicating training data makes language models better. In *Proceedings of the 60th Annual Meeting of the Association for Computational Linguistics (Volume 1: Long Papers)* (pp. 8424–8445). Association for Computational Linguistics. <https://doi.org/10.18653/v1/2022.acl-long.577>
- Metwally, A., Agrawal, D., & El Abbadi, A. (2005). Efficient computation of frequent and top-k elements in data streams. In T. Eiter & L. Libkin (Eds.), *Database Theory – ICDT 2005* (Lecture Notes in Computer Science, Vol. 3363, pp. 398–412). Springer. <https://doi.org/10.1007/978-3-540-30570-5_27>
- Montiel, J., Halford, M., Mastelini, S. M., Bolmier, G., Sourty, R., Vaysse, R., Zouitine, A., Gomes, H. M., Read, J., Abdessalem, T., & Bifet, A. (2021). River: Machine learning for streaming data in Python. *Journal of Machine Learning Research, 22*(110), 1–8. <https://www.jmlr.org/papers/v22/20-1380.html>
- Stack Overflow. (2025). *2025 Stack Overflow Developer Survey*. <https://survey.stackoverflow.co/2025/>
- Tan, S. C., Ting, K. M., & Liu, T. F. (2011). Fast anomaly detection for streaming data. In *Proceedings of the Twenty-Second International Joint Conference on Artificial Intelligence* (pp. 1511–1515). AAAI Press. <https://doi.org/10.5591/978-1-57735-516-8/IJCAI11-254>
- Zhang, M., Jensen, K. N., Sonniks, S. D., & Plank, B. (2022). SkillSpan: Hard and soft skill extraction from English job postings. In *Proceedings of the 2022 Conference of the North American Chapter of the Association for Computational Linguistics: Human Language Technologies* (pp. 4962–4984). Association for Computational Linguistics.
