#
# FILE            ivmFunctions.sh - the engine side of the IVM tests (ivm_risingwave, _materialize, _feldera, _flink)
#
# Copyright 2026 Seamware
# SPDX-License-Identifier: Apache-2.0
#
# Sourced by each section of an IVM test (--INIT--, --RUN--, --TEARDOWN--) with engine set. Needs a Kafka on
# localhost:9092 in the docker container KAFKA_CONTAINER (default concord-kafka), and the engine, reaching that Kafka
# as localhost:9092:
#   risingwave    RISINGWAVE_HOST (default localhost), RISINGWAVE_PORT (4566)
#                   docker run -d --name concord-risingwave --network host risingwavelabs/risingwave:v3.1.2 single_node
#   materialize   MATERIALIZE_HOST (default localhost), MATERIALIZE_PORT (6875)
#                   docker run -d --name concord-materialize --network host materialize/materialized:v26.56.0
#   feldera       FELDERA_URL (default http://localhost:8080)
#                   docker run -d --name concord-feldera --network host images.feldera.com/feldera/pipeline-manager:0.400.0
#   flink         a Flink with the Kafka and JDBC connectors (its jobmanager's container FLINK_CONTAINER, default
#                 concord-flink-jobmanager; REST FLINK_URL, http://localhost:8081) and the PostgreSQL its views go to
#                 (POSTGRES_HOST, localhost; POSTGRES_PORT, 5433; user and password postgres) - doc/testing.md
#
# ivmSetup (--INIT--) makes the test's topic and, in the engine, a database of its own (Feldera: a pipeline of its
# own) with the views of doc/ivm/<engine>.sql - the file as the documentation gives it (Feldera's: with this test's
# topic in its connector; Flink's: with this test's topic and database, and a table of the test's own,
# concord_test_records, the key of each record the job read - Flink keeps no concord_records). The names go to
# /tmp/concordTest/ivm-<engine>.names, for the next sections; ivmCleanup (--TEARDOWN--) removes what ivmSetup made.
# The test's own queries are plain SQL, a column each, for every engine to answer the same way (Flink's: PostgreSQL's).
#
names=/tmp/concordTest/ivm-$engine.names
work=/tmp/concordTest/ivm-$engine.work            # the engine's files: the programs as sent, their answers
kc=${KAFKA_CONTAINER:-concord-kafka}
case $engine in
  risingwave)  dbHost=${RISINGWAVE_HOST:-localhost};  dbPort=${RISINGWAVE_PORT:-4566};  dbUser=root;        adminDb=dev; dropCascade="";         pgOptions="";;
  flink)       dbHost=${POSTGRES_HOST:-localhost};    dbPort=${POSTGRES_PORT:-5433};    dbUser=postgres;    adminDb=postgres; dropCascade=" WITH (FORCE)"; pgOptions="";
               flinkContainer=${FLINK_CONTAINER:-concord-flink-jobmanager}; flinkUrl=${FLINK_URL:-http://localhost:8081};;
  materialize) dbHost=${MATERIALIZE_HOST:-localhost}; dbPort=${MATERIALIZE_PORT:-6875}; dbUser=materialize; adminDb=materialize; dropCascade=" CASCADE"; pgOptions="-c welcome_message=off";;
  feldera)     felderaUrl=${FELDERA_URL:-http://localhost:8080}/v0;;
esac
records=concord_records; [ "$engine" = flink ] && records=concord_test_records
[ -f $names ] && source $names                    # topic, db, flinkJob: as ivmSetup made them

ivm()    { PGOPTIONS="$pgOptions" PGPASSWORD=postgres psql -h "$dbHost" -p "$dbPort" -U $dbUser -d "$1" -v ON_ERROR_STOP=1 -tA "${@:2}"; }

#
# sql <query> - the rows, a line each, the columns separated by |: as psql -tA gives them (NULL empty, a boolean t or
# f, JSON as text). Feldera: its ad-hoc query, as JSON lines, written that way
#
sql()
{
  if [ "$engine" != feldera ]; then ivm $db -c "$1"; return; fi
  curl -s -G "$felderaUrl/pipelines/$db/query" --data-urlencode "sql=$1" --data-urlencode format=json | python3 -I -c '
import json, sys
def text(v):
    return "" if v is None else ("t" if v else "f") if isinstance(v, bool) else v if isinstance(v, str) else json.dumps(v)
for line in sys.stdin.read().splitlines():
    if not line.strip():
        continue
    row = json.loads(line)
    if "error_code" in row:
        sys.exit("feldera: " + row.get("message", line))
    print("|".join(text(v) for v in row.values()))'
}

#
# feldera <what> - the pipeline's status member: program_status, deployment_status, storage_status
#
feldera() { curl -s "$felderaUrl/pipelines/$db" | python3 -I -c 'import json, sys; print(json.load(sys.stdin).get(sys.argv[1]))' "$1"; }

#
# felderaUntil <seconds> <what> <value> - until the pipeline's status member has the value; the last one
#
felderaUntil()
{
  local end=$((SECONDS + $1)) got=""
  while [ $SECONDS -lt $end ]; do
    got=$(feldera "$2")
    [ "$got" = "$3" ] && break
    case "$got" in *Error*) break;; esac
    sleep 1
  done
  echo "$got"
}

#
# sqlUntil <seconds> <sql> <expected> - until the query gives the expected answer; the last answer
#
sqlUntil()
{
  local end=$((SECONDS + $1)) got=""
  while [ $SECONDS -lt $end ]; do
    got=$(sql "$2")
    [ "$got" = "$3" ] && break
    sleep 1
  done
  echo "$got"
}

#
# now - concord_now, one line an attribute instance: entity|attr|datasetId|value (a Relationship: its object), sorted;
# the value as JSON with sorted keys (each engine renders a JSONB its own way)
#
now()
{
  sql "SELECT \"entityId\", \"attr\", COALESCE(\"datasetId\", ''), COALESCE(\"value\", \"object\") FROM concord_now" | python3 -I -c '
import json, sys
for line in sys.stdin.read().splitlines():
    f = line.split("|", 3)
    print("|".join(f[:3] + [json.dumps(json.loads(f[3]), sort_keys=True)]))' | sort
}

#
# brokerNow - the broker's entities, as now() gives concord_now
#
brokerNow()
{
  curl -s "http://localhost:${BROKER_PORT:-2036}/ngsi-ld/v1/entities?type=Machine&limit=1000" | python3 -I -c '
import json, sys
lines = []
for e in json.load(sys.stdin):
    for name, attr in e.items():
        if name in ("id", "type", "@context", "scope", "createdAt", "modifiedAt", "expiresAt"):
            continue
        for inst in (attr if isinstance(attr, list) else [attr]):
            v = inst.get("object", inst.get("value"))
            lines.append("|".join([e["id"], name, inst.get("datasetId", ""), json.dumps(v, sort_keys=True)]))
print("\n".join(sorted(lines)))'
}

#
# converged <what> - until concord_now is the broker's entities (at most 30 s): "equal", or the difference
#
converged()
{
  local end=$((SECONDS + 30))
  brokerNow > "$work/broker.$1"
  while [ $SECONDS -lt $end ]; do
    now > "$work/now.$1"
    cmp -s "$work/broker.$1" "$work/now.$1" && { echo equal; return; }
    sleep 1
  done
  diff "$work/broker.$1" "$work/now.$1" | tr '\n' ' '; echo
}

#
# ivmSetup - the topic, and the engine's database (pipeline, job) with doc/ivm/<engine>.sql; on stderr what failed
#
ivmSetup()
{
  local stamp end
  stamp=$(date +%s%N)
  topic=concord.ivm.$engine.$stamp
  db=concord_ivm_${engine}_$stamp
  flinkJob=
  \rm -rf "$work"; mkdir -p "$work"
  echo "topic=$topic db=$db" > $names

  docker exec $kc /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --create --if-not-exists --topic $topic > "$work/topic.out" 2>&1 \
    || { echo "ivmSetup: no topic $topic" >&2; return 1; }      # the engine's source needs it (concord's first record would make it)

  if [ "$engine" = feldera ]; then
    #
    # The program, the topic its connector names this test's; the pipeline made, compiled, started
    #
    python3 -I -c 'import json, sys; print(json.dumps({"name": sys.argv[2], "program_code": open(sys.argv[1]).read().replace("\"concord.records\"", "\"" + sys.argv[3] + "\"")}))' \
      "$REPO_ROOT/doc/ivm/feldera.sql" $db $topic > "$work/feldera.json"
    curl -sf -X PUT "$felderaUrl/pipelines/$db" -H 'Content-Type: application/json' --data-binary @"$work/feldera.json" > "$work/feldera.out" \
      || { echo "ivmSetup: no feldera at $felderaUrl" >&2; return 1; }
    [ "$(felderaUntil 600 program_status Success)" = Success ] \
      || { curl -s "$felderaUrl/pipelines/$db" > "$work/feldera.out"; echo "ivmSetup: doc/ivm/feldera.sql does not compile ($work/feldera.out)" >&2; return 1; }
    curl -s -X POST "$felderaUrl/pipelines/$db/start" > /dev/null
    [ "$(felderaUntil 120 deployment_status Running)" = Running ] || { echo "ivmSetup: the feldera pipeline is not running" >&2; return 1; }
  elif [ "$engine" = flink ]; then
    #
    # The PostgreSQL tables; the program with this test's topic, consumer group and database, and the test's own sink in
    # the same job; submitted, until the job runs
    #
    ivm $adminDb -c "CREATE DATABASE $db" > /dev/null || { echo "ivmSetup: no PostgreSQL at $dbHost:$dbPort" >&2; return 1; }
    ivm $db -f "$REPO_ROOT/doc/ivm/flink-postgres.sql" > "$work/flink-postgres.out" 2>&1 \
      || { cat "$work/flink-postgres.out" >&2; echo "ivmSetup: doc/ivm/flink-postgres.sql" >&2; return 1; }
    ivm $db -c 'CREATE TABLE concord_test_records ("key" TEXT)' > /dev/null
    python3 -I - "$REPO_ROOT/doc/ivm/flink.sql" "$work/flink.sql" $topic $db "$dbPort" <<'PYEOF'
import sys
src, dst, topic, db, port = sys.argv[1:]
s = open(src).read()
for old, new in [("'concord.records'", "'" + topic + "'"), ("'concord-flink'", "'" + db + "'"),
                 ("jdbc:postgresql://localhost:5432/concord?", "jdbc:postgresql://localhost:" + port + "/" + db + "?")]:
    if old not in s:
        sys.exit("flink.sql: no " + old)
    s = s.replace(old, new)
table = ("CREATE TEMPORARY TABLE pg_concord_test_records (`key` STRING) WITH ('connector' = 'jdbc', "
         "'url' = 'jdbc:postgresql://localhost:" + port + "/" + db + "', 'username' = 'postgres', 'password' = 'postgres', "
         "'table-name' = 'concord_test_records');\n\n")
s = s.replace("EXECUTE STATEMENT SET\nBEGIN\n", table + "EXECUTE STATEMENT SET\nBEGIN\n"
              "INSERT INTO pg_concord_test_records SELECT `key` FROM concord_records;\n")
open(dst, "w").write(s)
PYEOF
    [ -f "$work/flink.sql" ] || { echo "ivmSetup: doc/ivm/flink.sql is not as the test knows it" >&2; return 1; }
    docker cp "$work/flink.sql" "$flinkContainer:/tmp/$db.sql" > /dev/null
    docker exec "$flinkContainer" bin/sql-client.sh -f "/tmp/$db.sql" > "$work/flink.out" 2>&1
    flinkJob=$(command grep -o 'Job ID: [0-9a-f]*' "$work/flink.out" | tail -1 | cut -d' ' -f3)
    [ -n "$flinkJob" ] || { echo "ivmSetup: doc/ivm/flink.sql made no job ($work/flink.out)" >&2; return 1; }
    echo "flinkJob=$flinkJob" >> $names
    end=$((SECONDS + 60))
    until curl -s "$flinkUrl/jobs/$flinkJob" | command grep -q '"state":"RUNNING"' || [ $SECONDS -ge $end ]; do sleep 1; done
    curl -s "$flinkUrl/jobs/$flinkJob" | command grep -q '"state":"RUNNING"' || { echo "ivmSetup: the flink job is not running" >&2; return 1; }
  else
    ivm $adminDb -c "CREATE DATABASE $db" > /dev/null || { echo "ivmSetup: no $engine at $dbHost:$dbPort" >&2; return 1; }
    ivm $db -v topic=$topic -v kafka=localhost:9092 -f "$REPO_ROOT/doc/ivm/$engine.sql" > "$work/$engine.out" 2>&1 \
      || { cat "$work/$engine.out" >&2; echo "ivmSetup: doc/ivm/$engine.sql" >&2; return 1; }
  fi
  return 0
}

#
# ivmCleanup - what ivmSetup made: the job, the pipeline or the database, the topic
#
ivmCleanup()
{
  [ -f $names ] || return 0
  [ -n "${flinkJob:-}" ] && curl -s -X PATCH "$flinkUrl/jobs/$flinkJob?mode=cancel" > /dev/null
  if [ "$engine" = feldera ]; then
    curl -s -X POST "$felderaUrl/pipelines/$db/stop?force=true" > /dev/null; felderaUntil 60 deployment_status Stopped > /dev/null
    curl -s -X POST "$felderaUrl/pipelines/$db/clear" > /dev/null;           felderaUntil 60 storage_status Cleared > /dev/null
    curl -s -X DELETE "$felderaUrl/pipelines/$db" > /dev/null
  else
    ivm $adminDb -c "DROP DATABASE IF EXISTS $db$dropCascade" > /dev/null 2>&1
  fi
  docker exec $kc /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --delete --topic $topic > /dev/null 2>&1
  \rm -f $names
  return 0
}
