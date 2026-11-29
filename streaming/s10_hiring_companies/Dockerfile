# S10 Hiring companies. Build from the repository root:
#   docker build --target runtime -f streaming/s10_hiring_companies/Dockerfile -t ace-s10 .
FROM python:3.11-slim-bookworm AS runtime
WORKDIR /app
ENV PYTHONUNBUFFERED=1 PYTHONDONTWRITEBYTECODE=1 \
    JAVA_HOME=/usr/lib/jvm/default-java ACE_SCHEMAS_DIR=/app/shared/schemas \
    ACE_FLINK_JARS=/opt/flink-jars
COPY shared/python /app/shared/python
# ARM64 needs to compile PyFlink's extensions; remove the compiler afterwards.
RUN apt-get update && apt-get install -y --no-install-recommends default-jre-headless g++ \
    && pip install --no-cache-dir -e '/app/shared/python[flink]' && pip check \
    && apt-get purge -y --auto-remove g++ && rm -rf /var/lib/apt/lists/*
COPY shared/schemas /app/shared/schemas
COPY streaming/s10_hiring_companies /app/streaming/s10_hiring_companies
RUN python -c "from ace.kafka import connector_jar; connector_jar()" \
    && chmod -R a+rX /opt/flink-jars \
    && useradd --create-home --uid 10001 ace
USER ace
WORKDIR /app/streaming
ENTRYPOINT ["python", "-m", "ace.kafka"]
CMD ["s10_hiring_companies.stage:HiringCompaniesStage"]

# S10 tests, including the Flink runner:
#   docker build --target test -f streaming/s10_hiring_companies/Dockerfile -t ace-s10-test .
FROM runtime AS test
USER root
WORKDIR /app
RUN pip install --no-cache-dir -e '/app/shared/python[dev]'
COPY streaming/conftest.py /app/streaming/conftest.py
USER ace
ENTRYPOINT ["pytest", "-p", "no:cacheprovider"]
CMD ["-q", "streaming/s10_hiring_companies"]
