# S2 Skill Extraction. Build from the repository root, naming the runtime stage
# (without --target, Docker builds the last stage, which is the tests):
#   docker build --target runtime -f streaming/s2_skill_extraction/Dockerfile -t ace-s2 .
FROM python:3.11-slim-bookworm AS runtime
WORKDIR /app
ENV PYTHONUNBUFFERED=1 PYTHONDONTWRITEBYTECODE=1 \
    JAVA_HOME=/usr/lib/jvm/default-java ACE_SCHEMAS_DIR=/app/shared/schemas
COPY shared/python /app/shared/python
# ARM64 needs to compile PyFlink's extensions; remove the compiler afterwards.
RUN apt-get update && apt-get install -y --no-install-recommends default-jre-headless g++ \
    && pip install --no-cache-dir -e '/app/shared/python[flink,llm]' && pip check \
    && apt-get purge -y --auto-remove g++ && rm -rf /var/lib/apt/lists/*
COPY shared/schemas /app/shared/schemas
COPY shared/taxonomy /app/shared/taxonomy
COPY streaming/s2_skill_extraction /app/streaming/s2_skill_extraction
RUN useradd --create-home --uid 10001 ace && mkdir /output && chown ace:ace /output
USER ace
WORKDIR /app/streaming
ENTRYPOINT ["python", "-m", "s2_skill_extraction"]
CMD ["--input", "s2_skill_extraction/fixtures/jobs_clean.jsonl", "--output-dir", "/output", "--no-llm"]

# S2's tests, including the Flink one:
#   docker build --target test -f streaming/s2_skill_extraction/Dockerfile -t ace-s2-test .
FROM runtime AS test
USER root
WORKDIR /app
RUN pip install --no-cache-dir -e '/app/shared/python[dev]'
COPY streaming/conftest.py /app/streaming/conftest.py
USER ace
ENTRYPOINT ["pytest", "-p", "no:cacheprovider"]
CMD ["-q", "streaming/s2_skill_extraction"]
