# S10 Hiring companies

Build and run from the repository root. The runtime image starts S10 against
Kafka; set `KAFKA_BOOTSTRAP_SERVERS` to the broker address reachable from the
container.

```sh
docker build --target runtime -f streaming/s10_hiring_companies/Dockerfile -t ace-s10 .
docker run --rm -e KAFKA_BOOTSTRAP_SERVERS=host.docker.internal:9092 ace-s10
```

To run S10's unit and local Flink tests in the image:

```sh
docker build --target test -f streaming/s10_hiring_companies/Dockerfile -t ace-s10-test .
docker run --rm ace-s10-test
```
