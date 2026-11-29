# S9 Emerging skills

Build and run from the repository root. The runtime image starts S9 against
Kafka; set `KAFKA_BOOTSTRAP_SERVERS` to the broker address reachable from the
container.

```sh
docker build --target runtime -f streaming/s9_emerging_skills/Dockerfile -t ace-s9 .
docker run --rm -e KAFKA_BOOTSTRAP_SERVERS=host.docker.internal:9092 ace-s9
```

To run S9's unit and local Flink tests in the image:

```sh
docker build --target test -f streaming/s9_emerging_skills/Dockerfile -t ace-s9-test .
docker run --rm ace-s9-test
```
