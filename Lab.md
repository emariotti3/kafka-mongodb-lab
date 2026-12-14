## Task 1

### Assignment

Topic. Create events with 3 partitions (docker compose exec redpanda rpk topic create events -p 3).
Describe it and note the partitions.

### Answers

- 3 partitions noted. Partition IDs are 1, 2 and 3
- 1 topic called 'events'

## Task 2

### Assignment

Producer. Send 10,000 events keyed by userId. Make about 5% exact duplicates (same eventId)
and about 5% late events (ts up to 10 minutes old). Write down why keying by userId matters.

### Answers

DONE.
messages with the same user id (key) are assigned to the same partition
duplicate messages with the same event id are still logged as separate messages
partition counts are not necessarily uniform or the same

## Task 3

### Assignment

Consumer group. Run a consumer (group `conversion-rollup`) that only logs partition, key and eventId.
Start a second copy, then stop one, and watch the partitions move.

### Answers

- 1 copy gets all 3 partitions. A 2nd copy triggers a **rebalance**, each copy gets a share (e.g. p0+p2 and p1).
- Stop one copy: the other takes over its partitions after a rebalance.
- A partition goes to at most one consumer per group, so a 4th consumer with 3 partitions sits idle.
  Partition count caps parallelism.
- Run `rpk group describe conversion-rollup` to see members, assigned partitions and LAG.

## Task 4

Step 4: the idempotent write to Mongo (the main part)

- Connect one MongoClient at startup. Use the database lab and the collection events.
- In eachMessage, upsert with _id: eventId and $setOnInsert for the event fields. Keep the await inside the handler, so the offset is committed after the write.
- Use a new group id so the consumer re-reads from the start.
- Verify: docker compose exec mongo mongosh, then use lab and db.events.countDocuments(). The count should equal the number of unique eventIds, not the number of messages.
- Run it a second time with the same data. The count should stay the same. That proves idempotence.

### Answers

DONE. 1,050 messages in Kafka (1,000 unique + 50 duplicates) -> 1,000 documents in Mongo. Replaying
with a new group leaves the count unchanged: idempotence proven.

## Task 5

Rollup DONE: updateOrInsertOptimizeEvent calls updatePerMinuteCount.

Dedup is already done beforehand during upsert using _id. MongoDB will return an upsertedCount with > 0 if the
document has been inserted and 0 if it's been updated only. That allows us to call the updatePerMinuteCount,
grouped by tenantId, experimentId, variant, minute and increment the counters.

The $inc operator, in upsert, sets the counter to 1 (the increment value) if the document doesn't exist. If it does exist
it increments the counter by whatever the increment value is (in this case 1). Late events will be processed with the
appropriate time stamp.

## Task 6

Query result and running explain on execution stats

1. With NO compound Index:

```
Arguments: [
  'a',
  'acme',
  'exp-1',
  '2026-12-10T02:51:58.404Z',
  '2026-12-10T03:01:58.251Z'
]

Mongo Client: query results are 

[
  {
    variant: 'A',
    convertedUsers: 2,
    exposedUsers: 9,
    conversionRate: 0.2222222222222222
  },
  {
    variant: 'B',
    convertedUsers: 8,
    exposedUsers: 1,
    conversionRate: 8
  }
]

```

Full `explain("executionStats")` output: [docs/explain/1-no-index.json](docs/explain/1-no-index.json)

2. With compound Index: { tenantId: 1, experimentId: 1 }

Same results and arguments as in the previous item. Full explain output:
[docs/explain/2-index-tenant-experiment.json](docs/explain/2-index-tenant-experiment.json)

3. With compound Index: { tenantId: 1, experimentId: 1, ts: 1 }

Full explain output: [docs/explain/3-index-tenant-experiment-ts.json](docs/explain/3-index-tenant-experiment-ts.json)


Comparison

| Index | Stage | Keys examined | Docs examined | Returned |
|---|---|---|---|---|
| none | `COLLSCAN` | 0 | 200 | 27 |
| `{tenantId, experimentId}` | `IXSCAN` → `FETCH` + `ts` filter | 200 | 200 | 27 |
| `{tenantId, experimentId, ts}` | `IXSCAN` with `ts` bounds → `FETCH` | 27 | 27 | 27 |

MongoDB compound index uses B-Trees to optimize search.

ESR (Equality, Sort, Range) rule: is a database compound-index guideline that orders index keys as Equality fields 
first, Sort fields next, and Range fields last so queries can filter and return already-sorted results efficiently.

1. Equality fields first, in any order among themselves. They narrow the index to one block.
2. Sort fields next, in the same order and direction as your sort(). Reversing every direction also works, but mixing them doesn't.
3. Range fields last.


### Assignment

Query and index. Write an aggregation for the scenario question: for one tenant and experiment and a time range, each
variant's number of unique converting users divided by its number of unique exposed users. Run
`explain("executionStats")` with no index and note `COLLSCAN` and the documents examined. Add a compound index and
compare. Try the order `tenantId, experimentId, ts`, and think about why the tenant goes first.

### Answers

**Aggregation: done** (`calculateConversionRate` in `src/db/mongoClient.ts`). Pipeline:

1. `$match` on `tenantId`, `experimentId` and `ts` in `[start, end)`. Tenant and experiment are filters, not groups.
2. `$group` by variant + `userId` -> one row per user, with `$sum` of 1/0 per event type (`exposedCount`,
   `convertedCount`). This is what makes it count **users, not events**.
3. `$group` by variant (keys are now inside `_id`, so `'$_id.variant'`) -> `exposedUsers`, `convertedUsers` = number
   of users with a count > 0.
4. `$project` -> computes `conversionRate` (0 if no exposed users), moves `variant` out of `_id`, `_id: 0`.

**Result** (tenant `acme`, experiment `exp-1`, 2026-12-10 02:02 to 03:02 UTC):

```js
[
    { variant: 'B', convertedUsers: 25, exposedUsers: 1, conversionRate: 25 },
    { variant: 'A', convertedUsers: 2, exposedUsers: 25, conversionRate: 0.08 },
];
```

The query is correct: these are exactly the numbers the test data produces.

- Main loop: user index and event type both follow `i % 2`, so variant A users only get exposures and variant B users
  only get conversions -> A exposed = 25, B converted = 25.
- The 5 late events use `i % 3` and break the pattern: user-2 and user-4 (A) convert -> A converted = 2; user-3 (B) is
  exposed -> B exposed = 1.
- B's rate of 25 (2500%) is impossible in reality. It happens because the query counts **every** converting user,
  including the 24 B users who were never exposed (the "literal" rule).
- With the "converted **and** exposed" rule: B = 1/1 = 1.0, A = 2/25 = 0.08.

**Things learnt / gotchas**

- In `$group`, every field except `_id` must be an accumulator (`$sum`, `$max`, `$first`, ...). Group keys come out
  nested inside `_id`, not as top-level fields (unlike SQL `GROUP BY`).
- A `$group` can't use its own outputs. Per-row calculations (the division) go in a later `$project` / `$addFields`.
- "Has at least one" per user: `$sum` of 1/0 and check `> 0`, or `$max` of a boolean, or `$addToSet` of the type.
- `$project` keeps `_id` unless you set `_id: 0`.
- `aggregate()` returns a lazy cursor: nothing runs until `toArray()`. Use `return await` inside `try` so errors are
  caught.
- `ts` is stored as a number (epoch ms). In Compass, `ISODate(...)` never matches a number: use epoch ms in the filter.
  Storing `ts` as a BSON Date would make this readable and allow date operators.
- Conversion rate design: a conversion should only count after the user's first exposure. Options are filtering both
  events by the range, choosing users by first exposure in the range plus an attribution window, or the whole
  experiment lifetime.

### To do next

- [ ] Choose the converter rule: count a user as converted only if both counts are > 0 (and update the comment).
- [x] Fix the producer so a user's event type does not follow their variant (`i % 2`), then check the rates against a
      hand calculation. (The producer now prints the expected result for each batch.)
- [ ] Add the `query.ts` run command to the README.
- [x] Index part: `explain("executionStats")` without an index (expect `COLLSCAN`), add the index on
      `{ tenantId: 1, experimentId: 1, ts: 1 }`, compare documents examined and time. Why does the tenant go first?
- [ ] Then Task 7 (failure experiments) and Task 8 (validation with Zod), both optional.

## Task 7

Failure experiments: what happens when the consumer crashes, Mongo goes away, or a consumer is killed mid-batch.

### Assignment

**The invariant.** Every unique event is counted exactly once in the rollup. In mongosh (`use acmetest`):

```js
db.OptimizeEvents.countDocuments()
db.RollupEventCountPerMinute.aggregate([
  { $group: { _id: null, exposures: { $sum: "$exposures" }, conversions: { $sum: "$conversions" } } }
])
```

`exposures + conversions` must equal the number of documents. Check it after every experiment. For a clean start:
`db.OptimizeEvents.deleteMany({})`, `db.RollupEventCountPerMinute.deleteMany({})` and a new consumer group id
(or `rpk group delete <group>`).

**Fault injection.** Add an environment variable that makes the consumer exit on purpose, so you can choose where
it dies. For example `CRASH_AT=after-event` (after the event upsert, before the rollup `$inc`) and
`CRASH_AT=after-rollup` (after both writes, before kafkajs commits the offset), with `CRASH_AFTER_N=200` to die on
the 200th message. Use `process.exit(1)`: a crash doesn't get to run cleanup.

1. **Baseline.** Produce 1,000 events, consume them, check the invariant. It should hold.
2. **Crash after the event write, before the rollup.** Run with `CRASH_AT=after-event`, restart without it, and
   check the invariant. Explain the exact sequence that breaks it. (Hint: what is `upsertedCount` the second time
   that message arrives?)
3. **Fix it.** Pick one and implement it, then repeat experiment 2:
   - **A transaction** around both writes. Mongo transactions need a replica set: change the `mongo` service's
     command to `--replSet rs0`, restart it, run `rs.initiate()` once in mongosh, and connect with
     `mongodb://localhost:27017/?replicaSet=rs0&directConnection=true`. Then use `session.withTransaction(...)`.
   - **Without a transaction:** make the rollup recomputable from `OptimizeEvents` (it's a derived view, so it can
     always be rebuilt), or store something on the event that says "already counted" and think hard about the window
     that is still left.

   Write down what each option costs.
4. **Crash after both writes, before the commit.** Run with `CRASH_AT=after-rollup`. How many messages are
   redelivered after the restart? Look up kafkajs `autoCommitInterval` and `autoCommitThreshold`, and explain the
   number. Does the invariant hold? Why does the event dedup alone protect you here, but not in experiment 2?
5. **Swallowed errors.** Find every `catch` in the consumer path that logs and carries on. For each one: if it
   fires, is the offset still committed? Test it: `docker compose stop mongo` while the consumer runs, wait 10 s,
   `docker compose start mongo`. Is anything lost? Then change the code so a failed write **throws**. kafkajs
   doesn't commit and retries. What does it do after the retries run out (`restartOnFailure`)?
6. **Kill one consumer of two.** Start two consumers, produce 5,000 events, and `kill -9` one of them halfway
   through. Watch the rebalance (`rpk group describe <group>`), then check the invariant. How long did its
   partitions pause, and what decides that (`sessionTimeout`, `heartbeatInterval`)?
7. **Replay everything.** Reset the group to the beginning
   (`rpk group seek <group> --to start --topics events`, with the consumers stopped) and consume again. The counts
   must not change. Why is this the property that makes backfills safe?

### Answers

**Where the offset commit happens.** Nowhere in my code: kafkajs auto-commits (`autoCommit: true`). When
`eachMessage` returns, the message counts as processed, and kafkajs commits the offsets after each batch. If
`eachMessage` **throws**, the offset is not committed and the message comes back. So "crash before the commit" means
anywhere inside `eachMessage`. To commit by hand: `autoCommit: false` and
`commitOffsets([{ topic, partition, offset: (Number(message.offset) + 1).toString() }])`. The **+1** is because the
committed offset is the next message to read.

**Experiment 2: crash between the event write and the rollup.**

- The bug: the event upsert and the rollup `$inc` were two separate writes. Crash after the first one, and the
  message is redelivered, but now `upsertedCount` is 0 (the event already exists), so the rollup is never
  incremented. A permanent undercount, and nothing reports it.
- Fix: both writes in **one Mongo transaction** (`session.withTransaction`). A crash in between rolls back both, so
  the redelivered message starts from scratch.
- Gotchas I hit:
  - Every operation must get `{ session }`, or it runs **outside** the transaction. With no operation inside it, the
    transaction does nothing and doesn't complain.
  - Transactions need a **replica set**. A standalone Mongo rejects them (but only once an operation actually uses
    the session).
  - A `catch` that logs and carries on inside the callback makes `withTransaction` **commit** half the work. Errors
    must be rethrown so the transaction aborts.
  - `withTransaction` retries the callback on temporary errors (for example a write conflict when two consumers
    `$inc` the same rollup document), so the callback must be safe to run twice.
  - Concurrent upserts with the same filter can create two rollup documents: add a unique index on
    `{ tenantId, experimentId, variant, minute }`.
- Numbers, without and with the transaction (invariant: `exposures + conversions === countDocuments()`):
  - without: TODO
  - with: TODO

**Turning Mongo into a replica set (local).**

- `--replSet rs0` starts Mongo in replica-set mode but **unconfigured**: no primary, no writes.
- `rs.initiate(...)` creates the config: the members (here only itself). It elects itself primary. The config is
  stored in Mongo's data, so it survives restarts but **not** `docker compose down` (no named volume, so the data is
  gone).
- `?replicaSet=rs0` in the URL makes the driver look for that set and its primary.
- I run `rs.initiate` from a one-off **`mongo-init`** service: Compose has no "run this after the other service is
  up", `depends_on` only orders the start, and `restart: on-failure` retries until Mongo is ready. It's a client that
  runs once and exits, not a second server. One member means no failover: it's a replica set only because
  transactions need one.

**Experiment 5: Mongo down while the consumer runs.**

- **Swallowed errors lose data.** A `catch` that only logs makes `eachMessage` return normally, kafkajs commits the
  offset, and the event is gone. Write errors must propagate out of `eachMessage`: then kafkajs doesn't commit and
  retries.
- **kafkajs retries**: 5 times (about 0.3, 0.6, 1.2, 2.4, 4.8 s), then crashes with `KafkaJSNumberOfRetriesExceeded`
  and restarts the consumer (if the error counts as retriable). The offset was never committed, so nothing is lost.
- **"Topology is closed"** is not "Mongo is down". The driver closes the client for good when its **first**
  `connect()` fails. My consumer had started while Mongo was down, `consumer.connect()` swallowed the error, and it
  went on consuming with a client that could never work: every restart failed again. A connected client survives a
  `docker stop` / `docker start` fine (reproduced both cases). Fix: **fail fast at startup**. Don't catch the connect
  error. Let the process exit and a supervisor restart it.
- **The session timeout.** Kafka removes a consumer it hasn't heard from in `sessionTimeout` (30 s). kafkajs only
  sends heartbeats **between** messages, never while `eachMessage` is running. The Mongo driver waited up to 30 s for
  a server (`serverSelectionTimeoutMS`) before failing. So one stuck message = 30 s of silence = removed from the
  group ("The coordinator is not aware of this member"). After that, its commits are rejected and those messages are
  read again.
- Fix: `serverSelectionTimeoutMS: 5000`. Each attempt fails within 5 s, kafkajs heartbeats between retries, the
  consumer stays in the group and recovers by itself if Mongo returns within the retry budget. **Rule: the longest
  time one message can take to fail must be well under `sessionTimeout`.** If processing is legitimately long, use
  `eachBatch` and call `heartbeat()`.
- The Java client splits this in two: a background thread sends heartbeats (`session.timeout.ms` only catches dead
  processes), and slow processing is caught by `max.poll.interval.ms` (5 min). kafkajs has one setting for both.
- To time the outage: start the consumer with Mongo up and let it catch up, **then** stop Mongo, **then** produce.

**Why idempotency is what saves all of this.** Kafka is at-least-once: crashes before the commit, rejected commits
after a removal from the group, and replays all redeliver messages. Without idempotent writes every redelivery is a
duplicate (a second event document, a double `$inc`). It's worse after a removal from the group: the partition can go
to another consumer while the old one is still finishing its message, so **two consumers process the same messages at
the same time**. That's why the dedup lives in the database (unique `_id = eventId`, the transaction), not in the
consumer's memory. At-least-once delivery + idempotent writes = effectively once.


## Task 8

Validate every message at the boundary, and decide what happens to bad ones.

### Assignment

1. **The poison pill, before any fix.** With the consumer running, send a broken message by hand:
   `docker compose exec redpanda rpk topic produce events -k user-1`, type `not json`, press Enter, then Ctrl+D.
   What does the consumer do? Run `rpk group describe <group>`: what happens to the LAG of that one partition while
   the others keep moving? Explain why one bad message blocks every message behind it on its partition.
2. **A Zod schema.** `npm i zod`. Write a schema for `OptimizeEvent` and derive the TypeScript type from it with
   `z.infer`, so the type and the check can't drift apart. Decide the rules:
   - `eventId` a UUID, `tenantId` / `experimentId` / `userId` non-empty
   - `variant` only `A` or `B`, `type` only `exposure` or `conversion`
   - `ts` an integer in epoch ms, not more than 5 minutes in the future (clock skew), not older than 7 days
   - Should the message key match `userId`? What breaks in partitioning if it doesn't?
3. **Parse, don't just check.** In the consumer: `JSON.parse` inside a `try`, then `schema.safeParse`. Only a parsed
   value reaches Mongo.
4. **What happens to bad events.** Create a dead-letter topic: `rpk topic create events-dlq -p 1`. Invalid messages
   go there with headers for the reason, the original partition and the offset. Then the consumer moves on, so the
   offset is committed. Send each of these with `rpk` and check where it ends up:
   - `not json`
   - a valid event with `"variant": "C"`
   - `ts` as an ISO string instead of a number
   - `ts` one year in the future
   - a valid event with an extra field `"device": "ios"`
5. **Permanent vs transient.** A bad message will never succeed, so retrying it is pointless: dead-letter it. Mongo
   being down will succeed later, so it must **not** go to the DLQ: throw and retry (Task 7.5). Make sure your code
   tells the two apart. What would go wrong if Mongo errors were sent to the DLQ?
6. **The extra field, and DDIA chapter 4.** Zod objects drop unknown keys by default; `.strict()` rejects them and
   `.passthrough()` keeps them. A new producer adds `device`, and your old consumer is still running. Which mode gives
   you **forward compatibility**? Which one would lose the new data if the consumer wrote the event back somewhere?
7. **Replay from the DLQ.** Fix one class of bad events (say, `ts` sent as an ISO string: convert it). How would you
   push the DLQ messages back through the pipeline safely? Why does idempotency (Task 4) make this easy?
8. **Validate on the way in too?** The producer is your ingestion API. What should it reject with a 400 before
   anything reaches Kafka, and why does the consumer still validate anyway?

### Answers


## Task 9

Run the pipeline on Kubernetes, and let Kubernetes do what Tasks 7 and 8 kept asking for: restart crashed consumers,
stop them gracefully, and scale them.

You've never used Kubernetes, so each step names the concept it teaches. Use **kind** (Kubernetes in Docker):
`brew install kind kubectl`, then `kind create cluster --name lab`. Docker has about 3.8 GB in total: stop Pinot
first (`docker stop pinot-quickstart`) and stop this lab's Compose services (`docker compose stop`), because
Redpanda and Mongo will run inside the cluster now.

### Assignment

1. **The vocabulary.** One line each, in your words: cluster, node, Pod, Deployment, ReplicaSet, Service,
   StatefulSet, Job, ConfigMap, Secret, namespace. Which one replaces `docker compose up`?
2. **Package the consumer.** Write a `Dockerfile` (base `node:24-slim`, `npm ci`, run with `npx tsx index.ts c`).
   Build it and load it into kind: `kind load docker-image kafka-mongo-consumer:dev --name lab` (kind can't see your
   local images otherwise).
3. **Config, not constants.** Move `KAFKA_BROKER_1_ADDR`, `MONGODB_URL` and the group id into environment variables
   with defaults, and supply them from a ConfigMap. What would go in a Secret instead?
4. **Redpanda and Mongo in the cluster.** One replica each, as a StatefulSet with a Service. Watch out for:
   - Kafka's **advertised address**: today it's `localhost:9092`, which inside a Pod means the Pod itself. Advertise
     the Service name instead (`redpanda:9092`). Explain why a Kafka client needs this at all (the broker tells
     clients where to reconnect).
   - The Mongo replica set member host: same problem, same fix. Run `rs.initiate` as a **Job**. That's
     Kubernetes' version of the `mongo-init` service.
   - Why a StatefulSet and not a Deployment for these two? (Stable names and their own volume per replica.)
5. **The consumer as a Deployment** with 1 replica. Check: `kubectl get pods`, `kubectl logs -f deploy/consumer`.
   Run the producer as a Job and check the invariant from Task 7.
6. **Crash and restart.** Repeat Task 7 experiment 2 (`CRASH_AT=after-event`): this time nothing restarts it by hand.
   What do `RESTARTS` and `CrashLoopBackOff` mean in `kubectl get pods`? Then start the consumer while Mongo is down
   (`kubectl scale statefulset mongo --replicas=0`): with the fail-fast fix, what does Kubernetes do, and what
   happens once Mongo is back?
7. **Graceful shutdown.** `kubectl delete pod <consumer-pod>` sends **SIGTERM**, waits
   `terminationGracePeriodSeconds` (30 s), then SIGKILL. Your handler only listens for SIGINT (Ctrl+C). Add SIGTERM,
   make sure it stops the Kafka consumer before closing Mongo, and show in the logs that the in-flight message
   finishes and its offset is committed.
8. **Probes.** Add a **readiness** and a **liveness** probe to the consumer. A consumer has no HTTP server, so decide
   what to check (a tiny `/health` endpoint, or a file the consumer touches after each batch). Answer: what's the
   difference between the two, and what would a liveness probe have done about the "Topology is closed" consumer
   that looked alive but could never write?
9. **Scale.** `kubectl scale deploy/consumer --replicas=3`, then 4. Watch `rpk group describe` (via
   `kubectl exec`). Why does the 4th Pod sit idle? Tie it to Task 3: partitions cap parallelism.
10. **Rolling update.** Change something visible (a log line), build `:v2`, load it, `kubectl set image`, and watch
    `kubectl rollout status`. Each Pod that's replaced triggers a rebalance: count them in the logs. Why does a
    rolling update of consumers cause several rebalances, and what do cooperative rebalancing and static group
    membership change? (This is DDIA chapter 4's rolling update, seen from Kafka's side.)

### Answers


## Lab summary (Kafka + Mongo)

**What I built:** a producer (keyed by `userId`, ~5% duplicates, ~5% late events) -> topic `events` (3 partitions) ->
consumer group -> idempotent upsert into MongoDB (`_id = eventId`).

**What I gained:**

- Hands-on with partitions, keys, consumer groups, rebalancing and committed offsets.
- Saw at-least-once delivery in practice: Kafka keeps duplicates, so the _consumer_ must be idempotent.
- Pattern: write first, commit after, upsert on a unique id. A crash or replay becomes a no-op.
- Debugging: `consumer.run()` doesn't block, offsets are per group, rebalance takes up to the session timeout.
- Done since: rollup counters with `$inc` only when `upsertedCount` (Task 5), conversion rate aggregation (Task 6).
- Since then: compound index + `explain` (Task 6), producer fixed so rates are checkable, failure experiments with a
  Mongo transaction, fail-fast startup and timeouts that fit the session timeout (Task 7).
- Not done yet: the rest of Task 7, validation (Task 8), Kubernetes (Task 9).

## Where to set the starting offset (kafkajs)

Where a consumer starts reading is decided in this order:

1. **Committed offset of the group**, if one exists. Always wins.
2. **`subscribe({ topic, fromBeginning: true })`**: only used when the group has NO committed offset.
   `false` (default) starts at the end (new messages only).
3. **`consumer.seek({ topic, partition, offset: '42' })`**: jump to a specific offset for one partition. Call it
   after `consumer.run()` has started (or in the `GROUP_JOIN` event). The offset is a string.
4. **Reset the group from outside** (consumers stopped): `rpk group seek <group> --to start|end` or
   `--to <offset>`, or the kafkajs admin client (`admin.setOffsets`, `admin.resetOffsets`).
5. **Time-based:** `admin.fetchTopicOffsetsByTimestamp(topic, timestamp)` gives the offsets for a point in time,
   then use `seek` or `setOffsets`.

- Offsets are committed automatically after `eachMessage` finishes. For manual control: `run({ autoCommit: false })`
  and call `consumer.commitOffsets([...])` yourself.
- Use a new `groupId` as the simple way to replay everything.

## Offsets and commits (to dig deeper)

**Who commits and where**

- The **consumer** sends the commit. The broker acting as **group coordinator** stores it in the internal topic
  `__consumer_offsets` (seen in `rpk group describe`: `COORDINATOR-PARTITION __consumer_offsets/2`).
- Stored per **group + topic + partition**. Different groups never affect each other.
- Committed value = the **next offset to read** (last processed + 1).
- kafkajs commits automatically after `eachMessage` resolves. Manual: `run({ autoCommit: false })` +
  `consumer.commitOffsets([{ topic, partition, offset }])` (remember: commit last processed + 1).

**Terms that get mixed up**

| Term                            | Meaning                                                                                       |
| ------------------------------- | --------------------------------------------------------------------------------------------- |
| Offset                          | Position of a message inside ONE partition (0, 1, 2, ...). Not global across partitions.      |
| Committed offset                | What the group has saved on the broker. Where it resumes after a restart or rebalance.        |
| Current position                | Where the running consumer will fetch next (in memory). Can be ahead of the committed offset. |
| Log end offset / high watermark | Offset after the newest message in the partition.                                             |
| Lag                             | Log end offset minus committed offset, per partition. 0 = caught up.                          |
| Auto commit                     | The client commits for you after your handler finishes.                                       |
| Manual commit                   | You decide when (e.g. only after a batch is written).                                         |

**Seek vs commit**

- `consumer.seek()` changes the **current position** only. Nothing is written to `__consumer_offsets`.
- The committed offset changes on the next commit, after a message from the new position is processed.
- Crash before that commit: the old committed offset is still stored, so the seek is lost.
- `rpk group seek` and `admin.setOffsets` write the committed offset **directly**. Stop the group's consumers first,
  or a running member will overwrite the reset with its own commit.

**Commit timing and guarantees**

- Write first, commit after: crash in between = redelivery (**at-least-once**). Needs an idempotent consumer.
- Commit first, write after: crash in between = lost message (**at-most-once**).
- A rebalance or restart always resumes from the **committed** offset, not the current position.
- Exactly-once is not the default. In practice: at-least-once + idempotent writes.

## Things learnt / gotchas

**Kafka**

- 1 topic (`events`) with 3 partitions. Partition ids are **0, 1, 2** (not 1, 2, 3). Messages go to exactly one partition.
- Key = userId -> hash -> partition, so one user's events stay in order on one partition.
- Duplicates are separate messages in Kafka. Kafka does not dedupe, the consumer must.
- `consumer.run()` does NOT block. Don't shut down in a `finally` right after it, or the consumer stops immediately.
- Offsets are stored per consumer group. A group with committed offsets resumes there and ignores
  `fromBeginning`. To replay: new `groupId`, or `rpk group seek <group> --to start` (consumers stopped).
- A dead consumer is only noticed after the session timeout (kafkajs default 30s). Then a rebalance happens and the
  new owner resumes from the last committed offset: nothing lost. Graceful `disconnect()` leaves the group right away.
- "member needs to have a valid member id" log on first join is harmless (kafkajs retries).
- Producer: one long-lived instance per process, connect once, disconnect on shutdown. No pool needed.
  Mongo `MongoClient` is already a pool: one per process.
- "Late" events = old `ts` on arrival. Kafka has no delayed delivery.

**Pattern to explain (at-least-once + idempotent consumer)**

- Write to Mongo first, commit offset after (await inside `eachMessage`). A crash in between causes a redelivery.
- Upsert with `_id = eventId` and `$setOnInsert` makes the redelivery harmless.
- Two layers of dedup: by `eventId` (storage), by `userId` (conversion rate counts unique users).

**Failures (Task 7)**

- Never log-and-continue on a write error inside `eachMessage`: the offset gets committed and the event is lost.
- Two writes that must agree (event + rollup) need one transaction, or a rollup that can be rebuilt from the events.
- Fail fast at startup if Mongo isn't reachable. "Topology is closed" = the client's first connect failed, and it
  never recovers.
- One message must fail faster than `sessionTimeout` (30 s), or Kafka removes the consumer from the group. Mongo:
  `serverSelectionTimeoutMS: 5000`.

**Debug / useful commands**

- `rpk topic create events -p 3`, `rpk topic consume events -n 10`, `rpk group describe <group>`
- Check Docker has memory and the other containers are stopped: `docker ps`.

## Core definitions

• _Events (Records / Messages)_ : the fundamental unit of data representing something that happened.
Each event includes an optional key, a value (payload), a timestamp, and optional headers.

• _Topics_: named categories or feeds where events are published and stored in an append-only log

• _Partitions_: ordered, immutable logs that split a topic across multiple machines for parallelism,
scalability, and ordering. Events with the same key go to the same partition so their order is preserved.

• _Offsets_: A unique sequential ID assigned to each event within a _partition_. Consumers track offsets to know
what they have read and resume after restarts.

### Architecture & Clients

• _Brokers & Clusters_: A broker is a Kafka server instance that stores partitions and serves client reads and writes.
Multiple brokers form a _cluster_ for **high availability** and fault tolerance.

• _Replication_: Partitions are copied across multiple brokers. One replica acts as the leader for reads and writes,
while followers replicate data in case the leader fails.

• _Producers_: Client applications that write events to Kafka topics.

• _Consumers & Consumer Groups_: Consumers read events from topics. A consumer group lets multiple consumer
instances share the workload of a topic, with each partition assigned to one consumer in that group at a time

• _ZooKeeper_: Manages and coordinates Kafka brokers, handling configuration, synchronization and leader election.

**Retention & Processing**

• _Log Retention_: Unlike traditional queues that delete messages immediately after consumption, Kafka retains
events on disk based on configured policies (such as time or size) so consumers can replay data.

• _Key Ecosystem Tools_: Alongside core clients, Kafka commonly pairs with Kafka Connect (for integrating external
databases and systems), Kafka Streams (for building real-time stream processing apps), and KRaft (for internal metadata
and broker coordination)
