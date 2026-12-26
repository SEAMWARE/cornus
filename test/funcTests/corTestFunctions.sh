#
# FILE            corTestFunctions.sh - concord's verbs for corTest (sourced before each test)
#
# Copyright 2026 Seamware
# SPDX-License-Identifier: Apache-2.0
#
# The tests are test/funcTests/cases/*.test: `corTest` runs them, `corTest --vt` runs them with concord under
# valgrind (test/concordRun reads the variables corTest sets).
#

#
# -----------------------------------------------------------------------------
#
# The verbs of the native tests: a test starts the broker and its concords in --INIT--, makes its requests and
# prints what they gave in --RUN-- (compared to --EXPECT--), and stops them in --TEARDOWN--. The three sections are
# three scripts: what one starts the next finds by the pid files under /tmp/concordTest.
#
# Ports: the broker BROKER_PORT (2036); a concord the port its test gives.
#

#
# brokerStart [coraine options] - coraine on BROKER_PORT (default options: -db ramDB, nothing kept), until it
# answers. It runs from a copy named coraine-e2e: a "killall coraine" (a coraine rebuild) does not reach it. In CI
# "coraine" is .github/scripts/coraine, its image.
#
brokerStart()
{
  local dir=/tmp/concordTest
  mkdir -p "$dir"
  pidStop "$dir/broker.pid" "the broker of an earlier test" || return 1     # left by a run that was killed
  \cp "$(command -v coraine)" "$dir/coraine-e2e" || return 1
  [ $# = 0 ] && set -- -db ramDB
  "$dir/coraine-e2e" -p "${BROKER_PORT:-2036}" "$@" > "$dir/coraine.broker.log" 2>&1 &
  echo $! > "$dir/broker.pid"
  "$REPO_ROOT/test/httpWait" "http://localhost:${BROKER_PORT:-2036}/ngsi-ld/v1/types"
}

#
# brokerStop - the broker brokerStart started, until it is gone (at most 30 s)
#
brokerStop()
{
  pidStop /tmp/concordTest/broker.pid broker
}

#
# pidStop <pid file> <what> - SIGTERM to the process, until it is gone (at most 30 s; 120 s under valgrind)
#
pidStop()
{
  [ -f "$1" ] || return 0
  local pid i
  pid=$(cat "$1")
  kill -TERM "$pid" 2> /dev/null
  for i in $(seq 1 1200); do kill -0 "$pid" 2> /dev/null || { \rm -f "$1"; return 0; }; sleep 0.1; done
  echo "$2 (pid $pid) still running 120 s after SIGTERM" >&2
  return 1
}

#
# concordStart <name> <port> [options] - a concord on <port>, its files in /tmp/concordTest/<name> (journal/, concord.log,
# records.jsonl), until it is ready (test/concordWait: its subscriptions made, or the broker found not answering).
# Given: --port, --logDir, --pluginDir. Unless the options name them: --journalDir (<dir>/journal), --brokerUrl (the
# broker on BROKER_PORT), --notifyUrl (http://localhost:<port>) and the sink (--sinks jsonl --jsonlFile
# <dir>/records.jsonl). Under corTest --vt it runs under valgrind (test/concordRun).
#
concordStart()
{
  pidStop "/tmp/concordTest/$1/concord.pid" "concord $1 of an earlier test" || return 1   # left by a run that was killed
  \rm -rf "/tmp/concordTest/$1"
  concordRestart "$@"
}

#
# concordRestart <name> <port> [options] - concordStart, on what the concord <name> left: its journal, its records
#
concordRestart()
{
  local name=$1 port=$2; shift 2
  local dir=/tmp/concordTest/$name
  local opts=" $* "
  mkdir -p "$dir"
  [[ "$opts" == *" --journalDir "* ]] || set -- "$@" --journalDir "$dir/journal"
  [[ "$opts" == *" --brokerUrl "* ]]  || set -- "$@" --brokerUrl "http://localhost:${BROKER_PORT:-2036}"
  [[ "$opts" == *" --notifyUrl "* ]]  || set -- "$@" --notifyUrl "http://localhost:$port"
  [[ "$opts" == *" --sinks "* ]]      || set -- "$@" --sinks jsonl --jsonlFile "$dir/records.jsonl"
  "$REPO_ROOT/test/concordRun" --port "$port" --logDir "$dir" --pluginDir "$REPO_ROOT/sinks" "$@" >> "$dir/concord.out" 2>&1 &
  echo $! > "$dir/concord.pid"
  "$REPO_ROOT/test/concordWait" "$port" "$dir"
}

#
# caughtUp <port> [journalDir] - until every sink of the concord on <port> has written all of its journal (/health: each
# sink's "behind" 0; at most 60 s); says so if not. With journalDir, also until each sink's cursor is saved there:
# /health has a sink's cursor once its batch is written, the file (cursor.<sink>, written as cursor.<sink>.tmp and
# renamed) a moment later
#
caughtUp()
{
  local i
  for i in $(seq 1 600); do
    curl -s "http://localhost:$1/health" | python3 -I -c '
import json, os, sys
s = json.load(sys.stdin)["sinks"]
def saved(x):
    try: return int(open(os.path.join(sys.argv[1], "cursor." + x["name"])).read()) == x["cursor"]
    except (OSError, ValueError): return False
sys.exit(not s or any(x["behind"] or (sys.argv[1] and not saved(x)) for x in s))' "${2:-}" 2> /dev/null && return 0
    sleep 0.1
  done
  echo "caughtUp: the sinks of the concord on port $1 still behind${2:+, or their cursors not saved in $2,} after 60 s"
}

#
# concordStop <name> - the concord concordStart started, until it is gone. Under --vt: a concord that wrote no
# valgrind report did not run under valgrind - said, and the teardown fails (corTest judges only the reports it finds)
#
concordStop()
{
  pidStop "/tmp/concordTest/$1/concord.pid" "concord $1" || return 1
  if [ "${COR_VALGRIND:-0}" = 1 ] && ! ls "${COR_VALGRIND_LOG}".*.vg > /dev/null 2>&1; then
    echo "no valgrind report (${COR_VALGRIND_LOG}.*.vg): concord $1 did not run under valgrind" >&2
    return 1
  fi
}

#
# req <method> <path> [body] - a request to the broker's NGSI-LD API (/ngsi-ld/v1<path>); prints its status code
#
req()
{
  curl -s -o /dev/null -w '%{http_code}\n' -X "$1" "http://localhost:${BROKER_PORT:-2036}/ngsi-ld/v1$2" \
       -H 'Content-Type: application/json' ${3:+-d "$3"}
}

#
# notify <port> <path> <data> - a notification posted to a concord directly, as a broker would (<path>: /notify/broker,
# or /notify/broker/v2), its data member <data> (a JSON array's members); prints its status code
#
notify()
{
  curl -s -o /dev/null -w '%{http_code}\n' -X POST "http://localhost:$1$2" -H 'Content-Type: application/json' \
       -d "{\"id\":\"urn:x:n\",\"type\":\"Notification\",\"subscriptionId\":\"urn:x:s\",\"notifiedAt\":\"2026-12-22T10:00:00Z\",\"data\":[$3]}"
}

#
# recordsWait <name> <n> - until concord <name>'s records.jsonl has <n> records (at most 60 s); says so if not
#
recordsWait()
{
  local file=/tmp/concordTest/$1/records.jsonl i n=0
  for i in $(seq 1 600); do
    n=$( [ -f "$file" ] && wc -l < "$file" || echo 0)
    [ "$n" -ge "$2" ] && return 0
    sleep 0.1
  done
  echo "recordsWait: $1 has $n records after 60 s, not $2"
}

#
# records <name> [first] - concord <name>'s records from the <first> (default 1), as written: a member a line, its
# value compact; a name given twice in an object stays twice
#
records()
{
  tail -n +"${2:-1}" "/tmp/concordTest/$1/records.jsonl" | python3 -I -c '
import json, sys
class Pairs(list): pass
def dump(n):
    if isinstance(n, Pairs): return "{" + ",".join(json.dumps(k) + ":" + dump(v) for k, v in n) + "}"
    if isinstance(n, list):  return "[" + ",".join(dump(v) for v in n) + "]"
    return json.dumps(n)
for line in sys.stdin:
    r = json.loads(line, object_pairs_hook=Pairs)
    print("{")
    for i, (k, v) in enumerate(r):
        print("  " + json.dumps(k) + ": " + dump(v) + ("," if i < len(r) - 1 else ""))
    print("}")'
}

#
# kafkaConsume <topic> - the topic's messages, "<key><TAB><value>" a line (the Kafka of KAFKA_CONTAINER, default
# concord-kafka; what it has within 4 s)
#
kafkaConsume()
{
  docker exec "${KAFKA_CONTAINER:-concord-kafka}" /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server localhost:9092 \
    --topic "$1" --from-beginning --timeout-ms 4000 --formatter-property print.key=true 2> /dev/null | command grep "^urn:"
}

#
# orionStart - Orion (ORION_IMAGE, default fiware/orion:4.5.0) and its mongo (mongo:8.2) in Docker, the containers
# concord-e2e-orion and concord-e2e-mongo on the network concord-e2e; Orion on port 21036 (below the ephemeral range,
# 32768-60999, where an outgoing connection may hold a port), until it answers. It reaches a concord on this machine
# through host.docker.internal.
#
orionStart()
{
  local log=/tmp/concordTest/orion.docker.log      # docker's pull progress goes to stderr: kept here, shown on a failure
  orionStop
  mkdir -p /tmp/concordTest
  docker network create concord-e2e > "$log" 2>&1
  if ! docker run -d --name concord-e2e-mongo --network concord-e2e mongo:8.2 >> "$log" 2>&1 ||
     ! docker run -d --name concord-e2e-orion --network concord-e2e --add-host=host.docker.internal:host-gateway -p 21036:1026 \
         "${ORION_IMAGE:-fiware/orion:4.5.0}" -dbURI mongodb://concord-e2e-mongo >> "$log" 2>&1
  then
    echo "orionStart: a container did not start (port 21036 in use?):" >&2
    cat "$log" >&2
    return 1
  fi
  "$REPO_ROOT/test/httpWait" http://localhost:21036/version
}

#
# orionStop - Orion's containers and network, if there
#
orionStop()
{
  docker rm -f concord-e2e-orion concord-e2e-mongo > /dev/null 2>&1
  docker network rm concord-e2e > /dev/null 2>&1
  return 0
}

#
# lineWait <name> <pattern> - until a record of concord <name> matches <pattern> (grep -e; at most 60 s); says so if not
#
lineWait()
{
  local i
  for i in $(seq 1 600); do
    command grep -q -e "$2" "/tmp/concordTest/$1/records.jsonl" 2> /dev/null && return 0
    sleep 0.1
  done
  echo "lineWait: no record of $1 matches $2 after 60 s"
}
