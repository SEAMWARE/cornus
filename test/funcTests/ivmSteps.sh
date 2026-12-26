#
# FILE            ivmSteps.sh - the steps of the IVM tests: concord's Kafka topic into an engine, the views kept up to date
#
# Copyright 2026 Seamware
# SPDX-License-Identifier: Apache-2.0
#
# Sourced by an IVM test's --RUN--, after ivmFunctions.sh. A coraine that keeps the history (the gap is filled),
# concord "ivm-<engine>" into the kafka sink (port 18668), the engine's views of doc/ivm/<engine>.sql:
#
#  01  entities created and updated, an attribute instance with a datasetId, an attribute deleted, an entity deleted:
#      concord_now - each attribute instance's value now - equal to the broker's entities; a deletion's change time is
#      its deletedAt, not the modifiedAt it carries (its value's before)
#  02  concord stopped; three updates, an entity deleted (its only change in the gap's time), an entity created;
#      started: the gap filled. The fill's records came after the change that closed the gap (newer than them) - on
#      the topic, records of the temperature after a newer one - and concord_now is the broker's entities again: by
#      the change's time, not by arrival. The gap in concord_gaps, filled; the changes of the hour count each change
#      once, the late ones too
#  03  a record put on the topic a second time (at least once delivery), then an update: concord_changes has the record
#      once - one change more, the update - and concord_now is the broker's entities
#  04  concord_numbers_now: the temperatures' count and average, as the broker's entities give them
#
name=ivm-$engine
temp() { req PATCH /entities/urn:ngsi-ld:Machine:M1/attrs '{"temperature":{"type":"Property","value":'$1'}}' > /dev/null; }


echo "01. Entities created, updated, an attribute and an entity deleted - concord_now is the broker's entities"
echo "========================================================================================================="
req POST /entities '{"id":"urn:ngsi-ld:Machine:M1","type":"Machine","temperature":{"type":"Property","value":20},
  "status":{"type":"Property","value":"running"},"location":{"type":"GeoProperty","value":{"type":"Point","coordinates":[2.1,41.4]}},
  "line":{"type":"Relationship","object":"urn:ngsi-ld:Line:L1"},
  "power":[{"type":"Property","value":7},{"type":"Property","value":8,"datasetId":"urn:ngsi-ld:Dataset:backup"}]}'
req POST /entities '{"id":"urn:ngsi-ld:Machine:M2","type":"Machine","temperature":{"type":"Property","value":30}}'
req POST /entities '{"id":"urn:ngsi-ld:Machine:M3","type":"Machine","temperature":{"type":"Property","value":40.5}}'
temp 21
req DELETE /entities/urn:ngsi-ld:Machine:M1/attrs/status
req DELETE /entities/urn:ngsi-ld:Machine:M2
echo "concord_now: $(converged 1)"
cat "$work/now.1"
deleted=$(sqlUntil 30 "SELECT count(*) FROM concord_changes WHERE \"op\" = 'deleted' AND \"modifiedAt\" IS NOT NULL" 2)   # Flink's: its own JDBC flush
echo "deletions with a modifiedAt, deletions whose change time is not their deletedAt: $deleted $(sql "SELECT count(*) FROM concord_changes WHERE \"op\" = 'deleted' AND \"changedAt\" <> \"deletedAt\"")"
sleep 3                         # M3's only change in the gap's time (and its margin) will be its deletion
echo
echo


echo "02. concord stopped, changes made, started - the gap filled; concord_now by the change's time, not by arrival"
echo "============================================================================================================="
concordStop $name
temp 101; temp 102; temp 103
req DELETE /entities/urn:ngsi-ld:Machine:M3
req POST /entities '{"id":"urn:ngsi-ld:Machine:M4","type":"Machine","temperature":{"type":"Property","value":50}}'
concordRestart $name 18668 --sinks kafka --kafkaTopic $topic --kafkaFlushTimeout 5 --checkInterval 2
#
# The change that closes the gap: an update, then up to 10 s for it (or an earlier one) in concord_changes; none - the
# notification failed (the broker's cool-down after the start) - the next update. No update after the one that closed
# the gap: the fill's records are then the last of M1's temperature on the topic, older than the update. last: the
# last update made - M1's temperature now
#
closed=no
for last in $(seq 200 215); do
  temp $last
  end=$((SECONDS + 10))
  while [ $SECONDS -lt $end ]; do
    sql "SELECT \"value\" FROM concord_changes WHERE \"entityId\" = 'urn:ngsi-ld:Machine:M1' AND \"attr\" = 'temperature'" > "$work/temperatures"
    [ "$(awk '$1 >= 200' "$work/temperatures")" != "" ] && { closed=yes; break; }
    sleep 1
  done
  [ $closed = yes ] && break
done
echo "the gap closed by an update: $closed"
echo "gaps filled: $(sqlUntil 60 "SELECT count(*) FROM concord_gaps WHERE \"filled\"" 1)"
echo "concord_now: $(converged 2)"
echo "M1's temperature now is the last update's: $([ "$(command grep 'Machine:M1|temperature' "$work/now.2" | cut -d'|' -f4)" = "$last" ] && echo yes || echo no)"
docker exec $kc /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server localhost:9092 --topic $topic --from-beginning \
  --timeout-ms 5000 2> /dev/null | command grep '^{' > "$work/messages"
echo "on the topic, M1's temperatures after a newer one (arrival is not change order): $(python3 -I -c '
import json, sys
recs = [json.loads(l) for l in open(sys.argv[1])]
t = [r for r in recs if r.get("entityId") == "urn:ngsi-ld:Machine:M1" and r.get("attr") == "temperature"]
print(sorted({r["value"] for i, r in enumerate(t) if any(p["modifiedAt"] > r["modifiedAt"] for p in t[:i])}))' "$work/messages")"
echo "on the topic, M1's temperature's last record, and is its newest change the last update (a view by arrival would be wrong): $(python3 -I -c '
import json, sys
recs = [json.loads(l) for l in open(sys.argv[1])]
t = [r for r in recs if r.get("entityId") == "urn:ngsi-ld:Machine:M1" and r.get("attr") == "temperature"]
print(t[-1]["value"], max(t, key=lambda r: r["modifiedAt"])["value"] == int(sys.argv[2]))' "$work/messages" $last)"
echo "each change of M1's temperature once (20, 21, 101-103, the updates from 200 on): $([ "$(sql "SELECT count(*) FROM concord_changes WHERE \"attr\" = 'temperature' AND \"entityId\" = 'urn:ngsi-ld:Machine:M1'")" = $((5 + last - 199)) ] && echo yes || echo no)"
echo "the changes of the hour, each change once, the late ones too: $([ "$(sql "SELECT sum(\"changes\") FROM concord_changes_hourly")" = "$(sql "SELECT count(*) FROM concord_changes WHERE \"attr\" IS NOT NULL")" ] && echo yes || echo no)"
echo
echo


echo "03. A record put on the topic a second time, then an update - the record once in concord_changes"
echo "================================================================================================="
changes=$(sql "SELECT count(*) FROM concord_changes")
key=$(head -1 "$work/messages" | python3 -I -c 'import json, sys; print(json.load(sys.stdin)["key"])')
copies=$(sql "SELECT count(*) FROM $records WHERE \"key\" = '$key'")      # after the gap, already 2: see doc/records.md
head -1 "$work/messages" | docker exec -i $kc /opt/kafka/bin/kafka-console-producer.sh --bootstrap-server localhost:9092 --topic $topic 2> /dev/null
echo "the record once more in the records: $([ "$(sqlUntil 30 "SELECT count(*) FROM $records WHERE \"key\" = '$key'" $((copies + 1)))" = $((copies + 1)) ] && echo yes || echo no)"
#
# concord_changes trails the records it is made of (Flink's: its own JDBC sink, flushed each second): an update after
# the record, on the topic's one partition after it - when concord_changes has the update's row (by its key, read from
# the topic), the record has been through
#
temp 300
for i in $(seq 1 10); do          # a new consumer takes seconds to get its first message: 8 s each
  updateKey=$(docker exec $kc /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server localhost:9092 --topic $topic --from-beginning \
                --timeout-ms 8000 2> /dev/null | python3 -I -c '
import json, sys
for l in sys.stdin:
    if l.startswith("{"):
        r = json.loads(l)
        if r.get("entityId") == "urn:ngsi-ld:Machine:M1" and r.get("attr") == "temperature" and r.get("value") == 300: print(r["key"])' | tail -1)
  [ -n "$updateKey" ] && break
done
[ -n "$updateKey" ] || echo "the update (temperature 300) not found on the topic"
sqlUntil 30 "SELECT count(*) FROM concord_changes WHERE \"key\" = '$updateKey'" 1 > /dev/null
echo "concord_changes, changes more (the update after it): $(($(sql "SELECT count(*) FROM concord_changes") - changes))"
echo "concord_now: $(converged 3)"
echo
echo


echo "04. concord_numbers_now - the temperatures' count and average, as the broker's"
echo "=============================================================================="
numbers()      # numbers - concord_numbers_now's temperature count and average against the broker's: "True <count>" when equal
{
  python3 -I -c '
import sys
v = [float(l.split("|")[3]) for l in open(sys.argv[1]) if "|temperature|" in l]
n, avg = (sys.argv[2] or "0|0").split("|")
print(int(n) == len(v) and abs(float(avg) - sum(v) / len(v)) < 1e-9, len(v))' "$work/broker.4" \
    "$(sql "SELECT \"instances\", \"avg\" FROM concord_numbers_now WHERE \"attr\" = 'temperature'")"
}
brokerNow > "$work/broker.4"
for i in $(seq 1 30); do [ "$(numbers | cut -d' ' -f1)" = True ] && break; sleep 1; done     # Flink's: the JDBC sink's own flush
echo "count and average as the broker's, the count: $(numbers)"
echo
echo
