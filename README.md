# kafka-mongo-lab

A small event pipeline for practice: a producer sends experiment events (exposures and conversions)
to Kafka, and a consumer stores them in MongoDB with deduplication and per-minute rollups. Kafka is
provided by Redpanda, which speaks the Kafka protocol.

```
producer  -->  Kafka topic "events" (3 partitions)  -->  consumer  -->  MongoDB
```

Task notes and answers are in [Lab.md](Lab.md).

## Requirements

- Docker with Docker Compose
- Node.js and npm

## Setup

Start Redpanda (Kafka on `localhost:9092`) and MongoDB (`localhost:27017`):

```sh
docker compose up -d
```

MongoDB runs as a one-member replica set (`rs0`), because the consumer writes each event and its rollup in one
transaction, and MongoDB only supports transactions on a replica set. The `mongo-init` service runs `rs.initiate`
once and exits; `docker compose ps` shows it as exited (0) when it's done. Start the consumer after that.

Create the topic with 3 partitions (only needed once):

```sh
docker compose exec redpanda rpk topic create events -p 3
```

Install dependencies:

```sh
npm install
```

## Running

Start the consumer (reads from `events` and writes to MongoDB). Stop it with Ctrl+C:

```sh
npx tsx index.ts c
```

In another terminal, run the producer (sends a batch of events, including duplicates and late events). The optional
number is how many events to send (default 100). At the end it prints the conversion rates the query should return:

```sh
npx tsx index.ts p 1000
```

Compute each variant's conversion rate for a tenant, experiment and time range (ISO 8601, UTC):

```sh
npx tsx index.ts a acme exp-1 2026-12-10T02:00:00.000Z 2026-12-10T03:00:00.000Z
```

## Inspecting the data

Data is stored in the `acmetest` database, in two collections:

- `OptimizeEvents`: one document per unique event, with `_id` set to the event id
- `RollupEventCountPerMinute`: exposure and conversion counts per tenant, experiment, variant and minute

```sh
docker compose exec mongo mongosh acmetest
```

```js
db.OptimizeEvents.countDocuments();
db.RollupEventCountPerMinute.find();
```

To inspect the topic and the consumer group:

```sh
docker compose exec redpanda rpk topic describe events
docker compose exec redpanda rpk group describe mongodb-test-2
```

## Formatting

```sh
npm run format        # format all files
npm run format:check  # list files that are not formatted
```

## Stopping

```sh
docker compose stop   # stop the containers and keep the data
docker compose down   # remove the containers; the topic and MongoDB data start empty next time
                      # (mongo-init sets up the replica set again on the next `up`)
```

Settings such as broker address, topic, consumer group and database name are in
`src/constants.ts`.
