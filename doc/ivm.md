# Incremental views (IVM)

An **IVM engine** (Incremental View Maintenance) keeps the result of a SQL query up to date as its input changes:
each change updates the result, nothing is computed again from the start. concord's [Kafka sink](sinks.md#kafka)
is such an input: a record per change of an attribute instance, and the deletions. With an engine reading the
topic, "the value of every attribute now", "the average temperature per machine type", "the changes per hour" are
tables that are always current, read with plain SQL.

concord does not maintain views itself. The pieces:

| piece | what it does | here |
|---|---|---|
| the broker | the entities, and their notifications to concord | any NGSI-LD or NGSIv2 broker ([Brokers](brokers.md)); coraine also fills gaps |
| concord | the notifications as records, gaps filled | `--sinks kafka` |
| Kafka | the records, kept in order of arrival | a topic (`--kafkaTopic`) |
| the IVM engine | reads the topic, keeps the views | [RisingWave](#risingwave), [Materialize](#materialize), [Feldera](#feldera), [Flink SQL](#flink-sql) (each tested) |
| the views | the SQL of what is wanted | [`ivm/risingwave.sql`](ivm/risingwave.sql), [`ivm/materialize.sql`](ivm/materialize.sql), [`ivm/feldera.sql`](ivm/feldera.sql), [`ivm/flink.sql`](ivm/flink.sql): the base views, and two examples |
| what reads the views | dashboards, applications, reports | through the engine's SQL interface (RisingWave, Materialize: the PostgreSQL protocol; Feldera: its REST API, or a connector that writes a view out); Flink writes its views into PostgreSQL tables |

## What the records give a view

What concord promises is in [The record](records.md) and [Gaps, duplicates and what "no loss" means](guarantees.md).
What a view needs from it:

- **Append only.** A record is a change; it is never changed or withdrawn later. A deletion is a record of its own.
- **An attribute instance** is named by `source`, `tenant`, `entityId`, `attr` and `datasetId` - for NGSIv2 also
  `servicePath` and `entityType` (an NGSIv2 entity is named by its service path, type and id). An NGSI-LD entity's
  type is not part of its name: a type may be added to an entity.
- **The change's time** is `modifiedAt` for an update and `deletedAt` for a deletion. A deletion has a `modifiedAt` too -
  that of the value it deleted - so a view that orders by `modifiedAt` alone puts a deletion beside the value it
  deleted, not after it.
- **Arrival is not change order.** A gap's fill comes after the notification that closed the gap, which is newer
  than the fill's changes ([Order](guarantees.md#order)); with several broker instances, a later change can arrive
  before an earlier one. On the topic, the last record of an attribute is not always its newest change.
- **Duplicates** have the same `key`: a write made again (Kafka delivers at least once), a fill's margin, the
  attributes written again after a gap with the key of their earlier record ([Duplicates](guarantees.md#duplicates)).
- **Deletions**: an attribute instance (`op` `deleted`, with `attr`); an entity (`op` `deleted`, no `attr`) - its
  attributes are gone with it, without a record each; an expiry is the deletion the broker reports
  ([Deletions](records.md#deletions)). An entity created again has newer changes than its deletion.
- **Gaps**: a `gap` record says concord may have missed changes of a tenant from `gapFrom` to `receivedAt`; a
  `gapFilled` record with the same `gapFrom`, that the gap's changes are on the topic before it. While a gap is open
  the views lack its changes.
- **Values** come in several JSON types: `value` is a number, a string, a boolean or JSON, as the attribute has it.

## What a view does with them

- **Each change once**: one record per `key` before counting changes - a duplicate is the same change.
- **The value now**: per attribute instance, the record with the newest change time; none if that record is a
  deletion, or if the entity has a deletion newer than it.
- **Not the last message**: an upsert source (Kafka's message key as the row's key, the last message wins) or a
  compacted topic gives an attribute the value that arrived last - after a gap's fill, an older one. The topic's
  message key is the entity id, for order per entity on a partition; it is not the attribute instance.
- **Time windows by the change's time, with no watermark** - or one that waits longer than the longest gap and its
  fill. A change that arrives late counts in its own window. A watermark shorter than that drops a gap's changes.

## RisingWave

Tested with RisingWave 3.1.2 (2026-12-24), one node:

```bash
docker run -d --name risingwave --network host risingwavelabs/risingwave:v3.1.2 single_node
psql -h localhost -p 4566 -d dev -U root -v topic=concord.records -v kafka=localhost:9092 -f doc/ivm/risingwave.sql
```

`kafka` is the bootstrap servers as RisingWave reaches them. The topic must exist when the source is made: Kafka makes
it at concord's first record (`auto.create.topics.enable`), or make it first. With `--kafkaTopicPerType`, make a
source per topic.

[`ivm/risingwave.sql`](ivm/risingwave.sql) makes:

| | |
|---|---|
| `concord_records` | the source: the topic as concord writes it; `value`, `object`, `geometry`, `subAttrs` as JSONB |
| `concord_changes` | each change once (one record per `key`), with `changedAt`, the change's time |
| `concord_entity_deletions` | each entity's last deletion |
| `concord_now` | each attribute instance's value now |
| `concord_gaps` | each gap, and whether it was filled (`filled`, `filledInstances`) |
| `concord_numbers_now` | example: per entity type and attribute, the count, average, minimum and maximum of the numbers now |
| `concord_changes_hourly` | example: per hour (by `changedAt`), entity type and attribute, the changes |

The views over `concord_now` and `concord_changes` are the user's: the two examples show the two kinds, the values now
and the history. A number in `value` is read with `"value"::FLOAT8`, a string with `"value" #>> '{}'`.

```sql
SELECT "entityId", "value" FROM concord_now WHERE "attr" = 'temperature' AND "value"::FLOAT8 > 80;
```

What RisingWave keeps: `concord_changes` keeps every change (the history, without duplicates); `concord_now` a row
per attribute instance. Both are kept in RisingWave's own storage and grow with what concord writes.

[The IVM tests](testing.md) run the file as it is here: entities created, updated and deleted, an attribute
instance with a datasetId, a gap filled whose records arrive after a newer change, a record put on the topic twice -
and `concord_now` must equal the broker's entities after each.

## Materialize

Tested with Materialize v26.56.0 (2026-12-25), its one-container image:

```bash
docker run -d --name materialize --network host materialize/materialized:v26.56.0
psql -h localhost -p 6875 -d materialize -U materialize -v topic=concord.records -v kafka=localhost:9092 -f doc/ivm/materialize.sql
```

`kafka` is the bootstrap servers as Materialize reaches them, without TLS or SASL (`SECURITY PROTOCOL = 'PLAINTEXT'`
in the file's connection: change it for a Kafka that needs them). The topic must exist when the source is made, as
for RisingWave.

[`ivm/materialize.sql`](ivm/materialize.sql) makes the same views as RisingWave's file, with the same columns:

| | |
|---|---|
| `concord_kafka` | the connection to Kafka |
| `concord_source` | the source: the topic as it comes, one JSONB column (`data`) a record |
| `concord_records` | a view (not kept) of the source: the topic as concord writes it, in columns |
| `concord_changes`, `concord_entity_deletions`, `concord_now`, `concord_gaps` | as RisingWave's |
| `concord_numbers_now`, `concord_changes_hourly` | the two examples, as RisingWave's |

Where the SQL differs: a JSON source gives Materialize one JSONB column, which `concord_records` takes apart; the
newest record of a group is `DISTINCT ON`, which Materialize keeps incrementally; the hour is `date_trunc('hour', ...)`.

What Materialize keeps: each materialized view in its storage, `concord_changes` the history without duplicates,
`concord_now` a row per attribute instance. A view read often, with a low latency, gets an index too (`CREATE INDEX
ON concord_now ("entityId")`): the index is kept in memory.

[Its IVM test](testing.md) runs it as RisingWave's.

## Feldera

Tested with Feldera 0.400.0 (2026-12-25), its pipeline manager's image:

```bash
docker run -d --name feldera --network host images.feldera.com/feldera/pipeline-manager:0.400.0
```

A Feldera program is a pipeline's, made and started through the REST API (or the web console on port 8080, or the
`fda` command); the topic and the bootstrap servers are in the connector of `concord_records` in
[`ivm/feldera.sql`](ivm/feldera.sql) (`concord.records`, `localhost:9092`: change them there):

```bash
python3 -c 'import json; print(json.dumps({"name": "concord", "program_code": open("doc/ivm/feldera.sql").read()}))' > /tmp/concord.json
curl -X PUT http://localhost:8080/v0/pipelines/concord -H 'Content-Type: application/json' -d @/tmp/concord.json
curl http://localhost:8080/v0/pipelines/concord              # until program_status is Success: the SQL compiled
curl -X POST http://localhost:8080/v0/pipelines/concord/start
curl -G http://localhost:8080/v0/pipelines/concord/query --data-urlencode 'sql=SELECT * FROM concord_now' --data-urlencode format=json
```

[`ivm/feldera.sql`](ivm/feldera.sql) makes the same tables and views as RisingWave's file, with the same columns
(`concord_changes` has `v2Type` as well): `concord_records` is a table whose connector reads the topic, the rest
materialized views. Where it differs: `value`, `object`, `geometry` and `subAttrs` are `VARIANT` (`TYPEOF("value")`
gives the JSON's type, `CAST("value" AS DOUBLE)` a number); the times are `TIMESTAMP`, without a zone - concord's are
in UTC; the hour is `FLOOR("changedAt" TO HOUR)`. No `LATENESS` is declared: a change that arrives late is counted,
and Feldera keeps all it needs for that.

What reads the views: an ad-hoc query (`/query`, as above; it runs in another SQL engine, DataFusion, over the
materialized views - plain SQL, without Feldera's own functions), or an output connector that writes a view's changes
out (Kafka, a database, a lake). What Feldera keeps: `concord_records` and each materialized view in its storage.

[Its IVM test](testing.md) runs it as RisingWave's, with the test's topic in the connector.

## Flink SQL

Tested with Flink 2.2.2 and PostgreSQL 17 (2026-12-25). Flink keeps the views' state, not their rows: a job writes
each view into a PostgreSQL table, by the table's primary key - a row that changes is updated, a row that leaves the
view is deleted - and what reads the views reads PostgreSQL.

```bash
doc/ivm/flink-jars.sh flink-lib          # the Kafka and JDBC connectors, PostgreSQL's driver, OpenLineage (JDBC needs it)
docker run -d --name postgres --network host -e POSTGRES_PASSWORD=postgres postgres:17
psql -h localhost -U postgres -c 'CREATE DATABASE concord'
psql -h localhost -U postgres -d concord -f doc/ivm/flink-postgres.sql
P=$(printf 'jobmanager.rpc.address: localhost\ntaskmanager.numberOfTaskSlots: 8')
for role in jobmanager taskmanager; do
  docker run -d --name flink-$role --network host -e FLINK_PROPERTIES="$P" \
    $(for j in $PWD/flink-lib/*.jar; do echo -v $j:/opt/flink/lib/$(basename $j):ro; done) flink:2.2.2-java17 $role
done
docker cp doc/ivm/flink.sql flink-jobmanager:/tmp/concord.sql
docker exec flink-jobmanager bin/sql-client.sh -f /tmp/concord.sql      # submits the job
```

The topic, the bootstrap servers and the PostgreSQL database are in [`ivm/flink.sql`](ivm/flink.sql)
(`concord.records`, `localhost:9092`, `jdbc:postgresql://localhost:5432/concord`, `postgres`/`postgres`): change them
there.

[`ivm/flink-postgres.sql`](ivm/flink-postgres.sql) makes the tables and, over them, views with the other recipes'
names and columns: `concord_changes`, `concord_now`, `concord_gaps`, `concord_numbers_now`, `concord_changes_hourly`.
Where they differ:

- Flink's JDBC connector does not quote the column names it writes, so each table (`concord_now_rows`, ...) has
  PostgreSQL's lowercase names; its view gives them concord's (`"entityId"`).
- A primary key's columns cannot be NULL: where a part of a name is NULL in concord's records (`tenant`,
  `servicePath`, `datasetId`, NGSI-LD's `v2Type`), it is `''` in `concord_now`, `concord_gaps` and the examples.
- The times are `TIMESTAMP` in UTC, as concord writes them, without a zone.
- `concord_entity_deletions` is in Flink only, as a step of `concord_now`.

[`ivm/flink.sql`](ivm/flink.sql) reads the topic with the `raw` format: Flink's `json` format gives a member that is
a number in one record and a string in another without its JSON type (a string without its quotes), and refuses
`VARIANT`. Each record is taken apart with Flink's JSON functions; `value`, `object`, `geometry` and `subAttrs` are
JSON text, `jsonb` in PostgreSQL (`stringtype=unspecified` in the JDBC URL lets PostgreSQL take the text into its
`jsonb` columns). The views are Flink views, and one job - `EXECUTE STATEMENT SET` - writes the five tables.

What Flink keeps: each view's state (the changes once, by key; the newest change of each attribute instance; the
aggregates), in its state backend; checkpoints every 10 s (`execution.checkpointing.interval`). No watermark: a
change that arrives late is counted.

[Its IVM test](testing.md) runs it as the others, with the test's topic and database, and a table of its own
written by the same job: the key of each record the job read (Flink keeps no `concord_records`). What [a view does](#what-a-view-does-with-them) holds for each.
