#!/bin/bash
# Creates every ACE topic listed in shared/schemas/topics.csv (the shared contract for topic names).
set -euo pipefail

BOOTSTRAP="${BOOTSTRAP:-kafka:29092}"
PARTITIONS="${PARTITIONS:-3}"
REPLICATION="${REPLICATION:-1}"   # 3 in the Kubernetes cluster
TOPICS_FILE="${TOPICS_FILE:-/topics.csv}"

# Retention counts from when a message arrives, not from its timestamp. Stages write
# results with their event time as the timestamp (e.g. the end of the day they count),
# so replayed history would otherwise be older than the retention and deleted at once.
TOPIC_CONFIG="message.timestamp.type=LogAppendTime"

# The stages' results (agg.*) and alerts (alerts.*) get one partition. The stages
# write them without a Kafka key, so with several partitions one country's hours or
# days are spread over all of them, and a stage that is behind reads them out of
# order. S8 and S6 need each country's records in order (S8 drops an hour older than
# one it has seen). These topics hold one record per country per hour or day, so one
# partition is plenty. Kafka keeps order inside a partition.
#
# The topics on the way into the windowed stages (S3, S4, S5, S7, S9, S10) get one
# partition for the same reason. A stage reads all partitions of a topic through one
# reader with one watermark (PyFlink cannot assign event time at the Kafka source),
# so when it works through a backlog it can read one partition far ahead of another;
# the watermark jumps ahead and the other partitions' records are dropped as late.
# The agents publish in event-time order, and every stage runs with parallelism 1,
# so one partition keeps that order end to end and costs no throughput.
partitions_for() {
  case "$1" in
    agg.*|alerts.*) echo 1 ;;
    raw.jobs|raw.profiles|threats.events|jobs.clean|skills.demand|skills.supply) echo 1 ;;
    *) echo "$PARTITIONS" ;;
  esac
}

# Topics that already have more partitions than wanted. Kafka cannot remove
# partitions, so they are listed at the end with how to recreate them.
wrong=()

# First column of every line except the header. Read into a variable first: under
# set -e a failed assignment stops the script, so a missing or unreadable TOPICS_FILE
# fails kafka-init instead of creating nothing and reporting success.
topics="$(tail -n +2 "$TOPICS_FILE" | cut -d, -f1 | tr -d '\r')"
if [ -z "${topics//[[:space:]]/}" ]; then
  echo "ERROR: no topics found in $TOPICS_FILE" >&2
  exit 1
fi

while read -r topic; do
  [ -z "$topic" ] && continue
  want="$(partitions_for "$topic")"
  /opt/kafka/bin/kafka-topics.sh --bootstrap-server "$BOOTSTRAP" \
    --create --if-not-exists --topic "$topic" \
    --partitions "$want" --replication-factor "$REPLICATION" \
    --config "$TOPIC_CONFIG"
  # --if-not-exists leaves existing topics unchanged, so set it on those too.
  # This call and the check below only touch topics that exist already, so if one fails
  # (e.g. a broker without the new topic's metadata yet) kafka-init warns and goes on.
  if ! /opt/kafka/bin/kafka-configs.sh --bootstrap-server "$BOOTSTRAP" \
      --alter --entity-type topics --entity-name "$topic" --add-config "$TOPIC_CONFIG"; then
    echo "WARNING: could not set $TOPIC_CONFIG on $topic; rerun kafka-init to retry" >&2
  fi
  if ! have="$(/opt/kafka/bin/kafka-topics.sh --bootstrap-server "$BOOTSTRAP" --describe --topic "$topic" \
               | sed -n 's/.*PartitionCount: *\([0-9]*\).*/\1/p' | head -n 1)"; then
    echo "WARNING: could not check the partitions of $topic" >&2
    have=""
  fi
  if [ -n "$have" ] && [ "$have" -gt "$want" ]; then
    wrong+=("$topic ($have partitions, needs $want)")
  fi
done <<< "$topics"

echo "Topics ready:"
/opt/kafka/bin/kafka-topics.sh --bootstrap-server "$BOOTSTRAP" --list

if [ "${#wrong[@]}" -gt 0 ]; then
  echo
  echo "WARNING: these topics were created with more partitions than they need, so stages"
  echo "may read one country's records out of order:"
  printf '  %s\n' "${wrong[@]}"
  echo "Kafka cannot remove partitions, so these topics must be recreated."
  echo "Local stack: reset it with 'docker compose down -v' and start it again"
  echo "  (this deletes all Kafka and Cassandra data)."
  echo "Kubernetes: delete only these topics (their records are lost), then run this Job again:"
  for entry in "${wrong[@]}"; do
    echo "  kubectl -n ace exec kafka-0 -- /opt/kafka/bin/kafka-topics.sh --bootstrap-server $BOOTSTRAP --delete --topic ${entry%% *}"
  done
  echo "  kubectl -n ace delete job kafka-init   # then apply the manifests again"
fi
