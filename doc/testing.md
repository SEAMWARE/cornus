# Testing

concord's tests run the real thing: a broker, concord, the sinks, and checks on what ends up in them. Each starts a
throwaway [coraine](https://coraine.readthedocs.io) with its in-memory store, from a copy of the binary named
`coraine-e2e` (so that a `killall coraine` on the machine does not take it), on port 2036, and concord on 18668.

    make test                         # all of them: corTest, on the PATH (SEAMWARE-cor/corTest)
    make valgrind                     # all of them, concord under valgrind: corTest --vt
    corTest test/funcTests/cases/keys.test   # one

The suite runs beside others - coraine's, the ETSI suite - on the same machine: its own ports (the broker 2036,
concord 18668 and up, Orion 21036) and its own files (`/tmp/concordTest`; corTest's follow file
`/tmp/sTest.concord.out`, log `/tmp/corTest.concord.log` and valgrind reports, set in
`test/funcTests/corTestParams.sh`). corTest kills only what an earlier run of the same repo left; `make test` sets
`COR_TEST_NO_REAP=on` all the same, as a corTest from before that killed what coraine's suite runs, whoever started
it. A test stops what an earlier, killed run of its own left (its pid files under `/tmp/concordTest`).

[corTest](https://github.com/SEAMWARE-cor/corTest) runs the tests of `test/funcTests/cases`, `<name>.test` each: a test
starts the broker and its concords (`--INIT--`), makes its requests and prints what they gave - status codes, the
records concord wrote, what it found checking them (`--RUN--`) - and corTest compares that to `--EXPECT--` (the
broker's times and the keys made of them as `REGEX()`); a failure shows the difference. The verbs are in
`test/funcTests/corTestFunctions.sh`; a concord's files are in `/tmp/concordTest/<name>/`. Tests that run the same
steps against several brokers or engines share them: `test/funcTests/v2Steps.sh` (coraine, Orion), `ivmSteps.sh` with
`ivmFunctions.sh` (the four IVM engines), `guaranteesHelpers.sh`.

**Under valgrind** (`corTest --vt`), every concord a test starts runs in valgrind (`test/concordRun`), and is stopped
with SIGTERM: a definite or indirect leak, or a memory error (an invalid read or write, an uninitialised value, a
bad free) fails the test - its report is `/tmp/corValgrind.concord.<test>.<pid>.vg`. `test/valgrind.supp` holds what is not
concord's, each entry with the reason. A test goes on once its concord is ready (`test/concordWait`): `/health`
answers and the log says how the subscriptions went, made or the broker not answering - under valgrind a start
takes seconds (loading DuckDB, 8 s on a CI runner), and a change made before the subscription is not notified.
The broker, and the relay of `guarantees_broker.test`, are waited for the same way, up to 120 s (`test/httpWait`): from its
image the broker is a container that docker starts first, which on a busy CI runner took more than 5 s.

| test | what it forces and checks |
|---|---|
| `guarantees_sink.test` | **01** a create: a record per attribute. **02** an update: only the changed attribute. **03** the sink down while updates come: nothing written; back, exactly the records missed, none twice; `/health` shows the failures and the backlog, then neither. **04** concord stopped, a change made, started: nothing written again, a gap, then every attribute. |
| `guarantees_journal.test` | **01** a torn journal tail: cut, and the journal goes on. **02** the journal full: 503, and one gap when there is room again (from the refusal, and from the broker's `lastFailure`: either makes it). |
| `guarantees_broker.test` | **01** the broker down: no gap; back without the subscription: made again, one gap. **02** concord started before the broker: it runs, subscribes when the broker comes, one gap. **03** the broker cannot reach concord (a relay in between, stopped): the failure seen at the next check, and a gap before the next change. |
| `fill.test` | against a coraine that keeps history (`--database corDB --troe corDB`): **1** concord stopped while three updates, an attribute deletion and an entity creation happen: the gap, then each of them, then one `gapFilled` with the gap's times; the change that closed the gap written once; an attribute with a sub-attribute, updated through NGSI-LD and NGSIv2 in the gap (`--apiPlugins ngsiv2`): filled with its sub-attribute, `createdAt` and `modifiedAt` once in it; the deleted attribute's record with the times of its value before; an entity with a Scope of two: `scope` `/a,/b` on its records, no `scope` attribute **2** 25 entities and 150 updates of one attribute in a gap: more than one page of entities and of instances, every change filled **3** concord stopped in the middle of a fill (`--testFillDelay`): kept in `fills`, filled at the next start **4** `--noGapFill`: a gap, no fill **5** a broker without history (422): the gap not filled, the log says why |
| `keys.test` | two concord instances (two sources) on one broker: the same changes with the same times, no key in common |
| `stop.test` | SIGTERM while four clients post notifications, each journal write held 300 ms (some answered 200, some 503): nothing in the history after a restart that was not answered 200 (a notification kept but left unanswered fails this), and every 200 in it; a second concord on the same journal directory does not start |
| `order.test` | notifications posted out of order, no broker: a change that arrives after a newer one is written; the newer again writes nothing |
| `subattrs.test` | a name given twice in a sub-attribute or an NGSIv2 metadata, no broker: `subAttrs` keeps the first, nested objects too |
| `v2.test`, `v2_orion.test` | NGSIv2 subscriptions, against coraine (its `ngsiv2` plugin) and Orion (Docker), the same steps (`test/funcTests/v2Steps.sh`): a record per attribute, the service path in each, a Relationship's target, a geo:json's geometry, the metadata; an update; the same id in another service path (Orion); an attribute deleted (coraine: a record; Orion: none, as [documented](brokers.md#ngsiv2)); an entity deleted; a restart finds both subscriptions by their description, one gap; a subscription deleted, one set inactive: back, a gap each; the same notification in two service paths and for two types: a record each, three keys (a key or the change cache without the service path fails this); deletions with the builtin `dateDeleted`: `deletedAt` is the broker's time |
| `v2_fill.test` | an NGSIv2 and an NGSI-LD gap filled from coraine's history (`--troe corDB --apiPlugins ngsiv2`), two concords, each with an NGSI-LD and an NGSIv2 selection of the same entities: one running all along, one stopped during the changes. Each change of the gap - an attribute of each NGSIv2 kind, with metadata; updates; attribute deletions; entities in four service paths, one created before the gap; an entity moved to another Scope, updated and deleted; an entity deleted; an entity and an attribute instance expired (`expiresAt`), read after it: a deletion each, once an API; `expiresAt` and `entityExpiresAt` on the NGSI-LD records - filled as a record equal to the running one's, NGSIv2's and NGSI-LD's (the Scope of the time on each); no record more; the change that closed the gap written once; a second gap with one change an attribute (which only the NGSIv2 selection's own fill finds new) |
| `parquet.test` | the parquet sink beside jsonl: the same keys; each value in its typed column; several Relationship targets; the Scope; the day partition; parquet down while jsonl goes on, then the same rows, none twice; timestamps with time zone, the same instants as jsonl's; a stop between a batch's file and its cursor - the batch written again into the same file; a cursor that cannot be saved - no batch written until it is, so a restart writes only that one again |
| `kafka.test` | the kafka sink: messages keyed by entity; Kafka stopped while updates come, past `--kafkaFlushTimeout` and librdkafka's `message.timeout.ms` (3 s here) - the failed batch written again, none lost; a message twice is not counted (at least once). Not paused: a paused Kafka writes a request already sent once it goes on, and the records would come without concord writing them again |
| `ivm_risingwave.test`, `ivm_materialize.test`, `ivm_feldera.test`, `ivm_flink.test` | the kafka sink into an IVM engine - RisingWave, Materialize, Feldera and Flink SQL, a test each, the same steps and expected output - through its recipe as it is ([`doc/ivm/risingwave.sql`](ivm/risingwave.sql), [`doc/ivm/materialize.sql`](ivm/materialize.sql), [`doc/ivm/feldera.sql`](ivm/feldera.sql), [`doc/ivm/flink.sql`](ivm/flink.sql) with [`flink-postgres.sql`](ivm/flink-postgres.sql)): entities created, updated, an attribute deleted, an entity deleted, an attribute instance with a datasetId - `concord_now` equal to the broker's entities; a deletion ordered by its `deletedAt`; a gap filled whose records arrive after the newer change that closed it - on the topic the attribute's last record is older, `concord_now` still the broker's; the gap filled in `concord_gaps`; each change once in `concord_changes` and the hourly counts; a record put on the topic again - once in `concord_changes`; the numbers' count and average as the broker's |
| `jsonl.test` | the jsonl sink's records, member by member: an entity created with an attribute of each kind (a unit, an `observedAt`, a sub-attribute; a GeoProperty's `geometry`; a Relationship's `object`), an update, an attribute deleted, the entity deleted |

corTest leaves a test out of the run where what it needs is not here, and its first line says what it found
(`test/funcTests/corTestParams.sh`): the parquet test needs the parquet sink built; the NGSIv2 test against Orion,
Docker. The NGSIv2 test against coraine needs coraine's `ngsiv2` API plugin, and fails without it (CI runs coraine's
image `0.11.1-post-2026-12-24-e04c0a5a`, which has it; the release image 0.11.1 has not). The kafka test needs a Kafka
on `localhost:9092`:

    docker run -d --name concord-kafka -p 9092:9092 apache/kafka:latest

the IVM tests need that Kafka, `psql`, and the engine, which reaches the Kafka as `localhost:9092` - a RisingWave
(`RISINGWAVE_HOST`, `RISINGWAVE_PORT`; default `localhost:4566`), a Materialize (`MATERIALIZE_HOST`, `MATERIALIZE_PORT`;
default `localhost:6875`), a Feldera (`FELDERA_URL`; default `http://localhost:8080`), a Flink with the jars of
[`doc/ivm/flink-jars.sh`](ivm/flink-jars.sh) (`FLINK_URL`, default `http://localhost:8081`; its job manager's container
`FLINK_CONTAINER`, default `concord-flink-jobmanager`) and the PostgreSQL its views go to (`POSTGRES_HOST`,
`POSTGRES_PORT`; default `localhost:5433`; user and password `postgres`) - as CI starts them
([`.github/workflows/ci.yml`](https://github.com/SEAMWARE/concord/blob/main/.github/workflows/ci.yml)):

    docker run -d --name concord-risingwave --network host risingwavelabs/risingwave:v3.1.2 single_node
    docker run -d --name concord-materialize --network host materialize/materialized:v26.56.0
    docker run -d --name concord-feldera --network host images.feldera.com/feldera/pipeline-manager:0.400.0

Hidden options make the failures happen on demand: `--jsonlFailWhile <file>` and `--parquetFailWhile <file>` (the
sink fails while the file exists), `--testJournalDelay <ms>` (each journal write held), `--testFillDelay <ms>` (each
gap's fill held).

## A test is proven when

- it **failed** against the code without the behaviour it tests (the change reverted, rebuilt, run);
- it **passed twice in a row** (state left behind fakes a pass);
- its output has been read against what each step claims.

Every check of the table was shown to fail that way. A pull request that changes behaviour comes with its test, and
says how it was seen to fail ([CONTRIBUTING](https://github.com/SEAMWARE/concord/blob/main/CONTRIBUTING.md)).

## CI

Every pull request builds concord (release and C17) and the image, and runs the tests against coraine's image, plain
and with concord under valgrind. The tests run in jobs side by side: each IVM engine's test with that engine alone
(`corTest --match ivm_<engine>`), and the others (`--skip-tags ivm`), each plain and under valgrind. A service that
does not come up fails its job, and so does a selection without tests, as a test would otherwise be left out of the run.
The jobs' Ubuntu packages come from a cache (keyed on the runner image and the package list), not the Ubuntu mirror,
which is now and then slow.
