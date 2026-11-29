# S5 Supply frequency

S5 consumes `skills.supply` and publishes rolling Skill counts per country to
`agg.supply_daily`. It uses DGIM exponential histograms over an inclusive
365-day window with a 5% relative-error target. It counts each Skill at most
once per profile and preserves the canonical spelling passed by S2. Snapshots
are emitted on profile event days. See the [streaming overview](../README.md)
for the quiet-day policy.

## Run with Docker

Run these commands from the repository root. Start Kafka and wait for the
topic initializer to exit successfully:

```bash
docker compose -p ace up -d kafka kafka-init
docker compose -p ace wait kafka-init
```

Build the runtime image and run the stage on the Compose network:

```bash
docker build --target runtime -f streaming/s5_supply_frequency/Dockerfile -t ace-s5 .
docker run --rm --network ace_default -e KAFKA_BOOTSTRAP_SERVERS=kafka:29092 \
  ace-s5 s5_supply_frequency.stage:SupplyFrequency
```

Pass the stage class explicitly. Use `--bounded` after the class to process only
the available input and exit. The shared Kafka runner downloads and verifies the
pinned Flink Kafka connector on first use if it is absent from its cache.

To run this stage's test suite, including local Flink, in Docker:

```bash
docker build --target test -f streaming/s5_supply_frequency/Dockerfile -t ace-s5-test .
docker run --rm ace-s5-test
```
