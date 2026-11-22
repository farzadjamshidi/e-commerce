# Interview practice

Questions an interviewer is likely to ask about event-driven systems and Kafka, answered from this project.

**How to practise:** read the question, answer aloud without looking, then compare. Aim for the short answer in about
30 seconds; give the long one only when asked to go deeper. Every claim below was measured or tested in this project;
the README section is named, so the numbers can be checked.

Each question has:

- **What they test:** what the interviewer is really listening for.
- **Short answer:** the first 30 seconds.
- **Deeper:** details and evidence, for follow-ups.
- **Follow-ups:** what usually comes next.
- **Traps:** common wrong answers.

---

## Part 1: the core of the system

### 1. Walk me through a system you built.

**What they test:** whether you can explain a design top-down, name the trade-offs and stop before drowning them in
detail.

**Short answer:**

> An order system with three services, order, inventory and payment, each with its own Postgres database. They talk
> only through Kafka. An order is a saga: order-service orchestrates it, sending commands to reserve stock and charge
> the payment, and compensating with a release or a refund when a step fails or times out. Every service publishes
> through a transactional outbox, read from the database log by Debezium, and every consumer is idempotent through an
> inbox table. The API answers 202 with PENDING, and the browser gets the final status over Server-Sent Events.

**Deeper,** in the order an interviewer usually pulls on it:

1. **Why asynchronous:** stock and payment are separate services that can be slow or down. A synchronous chain would
   make the order API as unavailable as the weakest service. With Kafka between them, an outage becomes a delay.
   Tested: a broker killed under load, 100 of 100 orders confirmed (Kubernetes 11).
2. **Why a saga:** no transaction spans three databases. Each step commits locally, and a failure is undone by a new
   business action, not a rollback.
3. **Why orchestration:** built both ways and measured; see question 4.
4. **Reliability:** outbox, inbox, a state machine, blocking retries with a dead letter topic, and saga timeouts.
5. **Operations:** lag measured from the broker, alerts, tracing across services, Schema Registry, Kubernetes with
   Strimzi and KEDA.

**Follow-ups:** "What would you change at 100 times the load?" "What was the hardest bug?"

**Traps:** listing technologies instead of decisions. Say *why* each piece is there.

---

### 2. A service saves to its database and must publish an event. How do you make that reliable?

**What they test:** whether you know the dual-write problem and that "write to the DB, then send to Kafka" is broken.

**Short answer:**

> Writing to the database and then to Kafka is a dual write: if the process dies in between, one happens without the
> other. I use a transactional outbox: the event is a row in an outbox table, written in the same transaction as the
> business change. Then a separate process publishes it. I used Debezium, which reads committed rows from the
> Postgres write-ahead log, so a rolled-back change never produces an event.

**Deeper:**

- **Two ways to read the outbox:** a polling relay (`SELECT ... FOR UPDATE SKIP LOCKED`, then mark as sent) or change
  data capture. I built both. CDC needs no polling and no extra queries on the database, but adds Kafka Connect,
  replication slots and a publication to operate.
- **The row can be deleted in the same transaction.** Debezium reads the insert from the log, so the table stays
  empty.
- **It is at-least-once.** After a Kafka Connect restart, the same event id appeared twice on `orders`. Connect saves
  its position in the log only from time to time, so after a restart it can publish again what came after the last
  save. Consumers must be idempotent; see question 3.
- **What it cannot save:** rows written before the connector exists. Without a replication slot, Postgres does not
  keep that log, and with `snapshot.mode: no_data` the connector starts from now. Seen on Kubernetes: an order placed
  before the connectors existed lost its messages, and the saga's timeouts repaired it (Kubernetes 10).
- **Anything that must travel with the event goes into the same row,** including the trace context: a `traceparent`
  column became a Kafka header, so one order is one trace across services (Tracing 3).

**Follow-ups:** "Why not Kafka transactions?" They make a set of Kafka writes atomic, but they cannot include the
database commit. "What happens if Debezium is down for an hour?" The slot keeps the log, events wait and arrive late;
the risk is disk filling on the database, so slot lag needs an alert.

**Traps:** "use `@Transactional` around both" (it does not cover Kafka), or "send to Kafka first, then save" (same
problem, other order).

---

### 3. How do you make sure each message is processed exactly once?

**What they test:** whether you know that exactly-once delivery across systems is not on offer, and what you do
instead.

**Short answer:**

> Delivery is at-least-once, so I make processing idempotent. Each consumer records the message id in an inbox table
> in the same transaction as its work; a repeat is skipped. And the business rules themselves refuse repeats: a saga
> step only moves from the state that expects it, and a payment has one row per order. The result is
> effectively-once.

**Deeper:**

- **Inbox:** `INSERT ... ON CONFLICT DO NOTHING` on the message id, inside the handler's transaction. Zero rows means
  a duplicate. The offset is acknowledged only after the commit, so a crash in between means a redelivery that the
  inbox absorbs.
- **State machine:** `UPDATE order_sagas SET state = :to WHERE order_id = :id AND state = :from`. Zero rows means a
  late or repeated reply.
- **The second guard matters more than I expected.** In a test that removed each guard in turn, removing the inbox
  changed nothing, and removing the state condition sent a second `ChargePayment` (Testing 3). The inbox only catches
  a repeat with the same id; a timeout resends a compensation with a *new* id, and the state machine catches that.
- **Natural keys as a third guard:** `payments` has one row per order with `ON CONFLICT DO NOTHING`, and a primary key
  on `reservations` rejected a duplicate reservation even with the inbox removed (Testing 1).
- **Replay test:** all topics replayed from the start: 276 duplicates arrived, and the database fingerprints were
  identical before and after.

**Follow-ups:** "What about Kafka's exactly-once?" It covers read-process-write *within Kafka* (transactions with
`read_committed`). It does not cover a side effect in a database or an external API. "How long do you keep the inbox?"
Longer than any redelivery can happen; a cleanup job by age.

**Traps:** "enable idempotence on the producer". That prevents duplicates from producer retries only, not
redeliveries to a consumer.

---

### 4. Choreography or orchestration for a saga?

**What they test:** whether you can argue a trade-off with evidence instead of a preference.

**Short answer:**

> I built both and chose orchestration. Choreography was faster and had fewer messages, but the flow existed only as
> the sum of several services' listeners, and compensation logic was spread across them. Orchestration puts the whole
> flow in one state machine that can be read, tested and timed out per step. The cost is about 0.5 s per extra hop and
> one service that knows everything.

**Deeper, measured on the same machine, median of 20 orders each:**

| | Choreography | Orchestration |
|---|---|---|
| Success | 1.4 s, 3 messages | 1.9 s, 5 messages |
| Payment fails | 1.7 s, 3 messages | 3.3 s, 7 messages |
| Topics | 3 | 5 |
| Code in order-service | 268 lines | 689 lines |

- **What tipped it:** timeouts. In choreography, nobody knows which step an order is stuck on. The orchestrator knows
  the state, so each step has its own timeout and its own compensation.
- **What orchestration costs:** commands and replies double the hops, and each hop through the outbox and CDC costs
  about half a second (estimated, not measured per hop). Complexity moved into order-service rather than disappearing.
- **When I would choose choreography:** few steps, no compensation, or independent teams that only react to facts.

**Follow-ups:** "Isn't the orchestrator a single point of failure?" It is a stateless service whose state is in its
database; several instances share the reply partitions, and the timeout job is safe to run on all of them because
every step is a conditional update.

**Traps:** "orchestration is always better" or "choreography is more decoupled" without saying what each costs.

---

### 5. How do you keep events in order?

**What they test:** whether you know where Kafka gives ordering and where it does not.

**Short answer:**

> Kafka orders records only within a partition. I give every message of an order the order id as key, so all of them
> land in one partition and one consumer handles them in order. Kafka gives no order across topics, so a design that
> needs it there is wrong. And I keep retries blocking: a retry topic would let a later message pass a failing one.

**Deeper:**

- **Why it matters here:** `ReleaseStock` must never be handled before its `ReserveStock`. Both are commands to
  `inventory-commands` with the same key, so release always comes second. The same holds for `RefundPayment` after
  `ChargePayment`.
- **Across topics there is no order:** seen in the choreography version, where a reply on one topic overtook an event
  on another.
- **Retries:** blocking retry with backoff (1, 2, 4 s), then the dead letter topic, in the same partition number.
  Retry topics keep the partition moving but lose per-key order.
- **What breaks it anyway:** a message replayed by hand from the DLT. Found as a bug: a refund that arrived before its
  charge found nothing, and the late charge then took the money. Fixed by recording refunded orders, so a later charge
  is refused (Fix: a charge after its refund takes no money).
- **The cost of a hot key:** all events of one key go to one partition and one consumer.

**Follow-ups:** "What happens to ordering when you add partitions?" The key's partition changes, so old and new
records of a key can be in different partitions for a while.

**Traps:** "Kafka guarantees order" without "per partition".

---

### 6. A consumer cannot process a message. What happens?

**What they test:** retry policy, poison messages, and what a dead letter queue really means operationally. Coming
from RabbitMQ, the key difference is that Kafka has no per-message acknowledgement.

**Short answer:**

> It depends on the error. A transient one, like the database being briefly unavailable, is retried with backoff,
> blocking the partition so order is kept. A permanent one, like a malformed payload, goes straight to a dead letter
> topic, because retrying only blocks the partition. A business outcome, like no stock, is not an error at all: it is
> a reply event. And because a message in the DLT gets no reply, the saga's timeout compensates the order, so the
> customer always gets an answer.

**Deeper:**

- **Head-of-line blocking:** in RabbitMQ one message can be nacked and others continue. In Kafka the committed offset
  is one number per partition, so a stuck message holds back everything behind it. Here a failing record blocks its
  partition for about 7 s before going to the DLT.
- **`setCommitRecovered(true)`:** with manual acks, nobody commits a record that went to the DLT. If it was the last
  record in its partition, a restart would send it to the DLT again. Tested: lag 0 after a broken last record.
- **A lost reply is worse than a lost command.** `PaymentCompleted` in the DLT means money was taken and the saga does
  not know. Tested: the payment timeout refunded it and the order ended cancelled (Failure handling 2).
- **Replay from the DLT is dangerous:** a `ReserveStock` replayed after the saga gave up would reserve stock for a dead
  order. A DLT is for a person to inspect and decide, so it needs an alert. The alert fired within 9 s of a record
  arriving (Monitoring 5).
- **A bug of my own:** after switching one listener to byte values, its dead letters were written with a string
  serializer, which failed, so the record was retried forever and blocked its partition. Found by a schema test, fixed
  with one template per value type, and covered by a test since (Schemas 3).

**Follow-ups:** "How do you decide retryable or not?" By exception type: parsing and validation errors are permanent;
connection and timeout errors are transient. "What if the DLT itself is unavailable?" The record stays unrecovered and
is retried, which blocks the partition: the DLT must be as available as the main topic.

**Traps:** "retry three times then skip" with no DLT and no alert; that is silent data loss.

---

## Part 2: Kafka internals

The evidence for this part is in the README, Phase 1, steps 4 to 12, unless another section is named.

### 7. A broker dies. What happens to writes and reads?

**What they test:** whether you know replication, the ISR and leader election well enough to predict the behaviour,
including the unpleasant cases.

**Short answer:**

> Every partition has a leader and followers; the in-sync replicas are the ones that are caught up. When the leader's
> broker stops sending heartbeats, the controller removes it from the ISR and makes another in-sync replica the leader.
> With replication factor 3 and `min.insync.replicas` 2, one broker down changes nothing for clients after a few
> seconds. With two down, writes with `acks=all` are refused: Kafka picks consistency over availability.

**Deeper,** from killing brokers with `docker kill`:

- **Detection is not instant.** For about 9 s nothing changed. The controller acts after `broker.session.timeout.ms`
  without heartbeats, then fences the broker, shrinks every ISR and elects new leaders.
- **One down:** all three partitions under-replicated, which is the alert to have, and `acks=all` still worked, since
  the ISR of 2 met the minimum.
- **Two down,** in combined mode where each node is also a controller: the KRaft quorum lost its majority, so metadata
  froze. A dead broker stayed listed as leader and in the ISR, because no controller was left to change it.
- **A failed write was stored.** An `acks=all` write timed out on the client, yet it was in the leader's log, and it
  showed up after recovery. A timeout means "unknown", not "not written". Retrying it would have created a duplicate,
  which is why the producer is idempotent and consumers still deduplicate.
- **After recovery** all partitions were back in sync in about 14 s, first led by the broker that never stopped.
  Leadership moves back to the preferred replica later, or by a preferred leader election.
- **On Kubernetes, under load:** after killing the quorum leader, orders created in the next 25 s took 2.3 s on
  average and 4.0 s at most, against 2.1 s and 3.2 s before, and none was lost (Kubernetes 12). A memory limit that was too small made a second broker
  die during the failover, which took writes down for up to 18.8 s (Kubernetes 11).

**Follow-ups:** "What is unclean leader election?" Allowing a replica that is not in sync to become leader. It brings
the partition back sooner but loses the records it never got; it is off by default and should stay off for business
data. "Why 3 replicas and 2 in sync, not 2 and 2?" With 2 and 2, any single broker failure stops writes.

**Traps:** "Kafka never loses data". It can, with `acks=1`, with unclean election, or with a replication factor of 1.

---

### 8. What do `acks`, `min.insync.replicas` and the idempotent producer do?

**What they test:** whether you can trade durability against latency deliberately.

**Short answer:**

> `acks` says when the leader answers the producer: `0` never, `1` once it has written, `all` once every in-sync
> replica has it. `min.insync.replicas` is a topic setting that refuses an `acks=all` write when fewer replicas are in
> sync. Together they decide how many copies exist before a write counts. The idempotent producer adds a producer id
> and a sequence number per partition, so the broker drops a duplicate caused by a retry, and order is kept with up to
> five requests in flight.

**Deeper:**

- **Measured cost of durability:** with 200,000 records, `acks=1` without idempotence was about 35% faster than
  `acks=all` with idempotence. The price was shown in question 7: an acknowledged record can be lost if the leader
  dies before followers copy it.
- **Throughput comes from batching instead:** a 64 KB `batch.size` with `linger.ms=20` gave about twice the
  throughput of the defaults, with four times fewer requests, and kept `acks=all`.
- **`linger.ms` matters at low load:** with records 1 ms apart, `linger.ms=0` sent one record per request; 20 ms sent
  six per request, at up to 20 ms extra latency. Its default became 5 in Kafka 4.0.
- **Set idempotence explicitly.** Then a conflicting setting such as `acks=1` fails at startup with
  `Must set acks to all in order to use the idempotent producer`. Left at the default, the client turns idempotence off
  without a word.
- **What idempotence does not cover:** a producer that restarts gets a new id, and a duplicate sent by the
  application itself, like an outbox row published twice by Kafka Connect, is a new record to Kafka.

**Follow-ups:** "When would you use `acks=1`?" For data where losing a little is acceptable and latency matters, such
as metrics or click streams. "How do transactions relate?" They extend this to several partitions and to consumer
offsets, for read-process-write inside Kafka.

**Traps:** confusing `acks=all` with "all replicas". It means all replicas *currently in sync*, which can be one if
`min.insync.replicas` is not set.

---

### 9. What is the high watermark?

**What they test:** whether you understand what a consumer can see, and why a write can exist without being visible.

**Short answer:**

> The highest offset that every in-sync replica has. Consumers read only up to it, so they never see a record that
> could disappear if the leader died. The leader writes first and then waits for the followers; until they confirm,
> the record is in the leader's log but invisible.

**Deeper:** seen with two of three brokers down. A partition whose leader was still alive accepted an `acks=1` write:
the client got success, `kafka-dump-log.sh` showed the record in the leader's log, but the end offset reported to
clients stayed 0 and consumers saw nothing. A dead broker was still in the ISR and no controller could remove it, so
the high watermark could not move. After recovery the record became visible.

**Follow-ups:** "What is the log end offset?" The next offset the leader will write, ahead of the high watermark while
followers catch up. "What is `read_committed`?" A consumer setting that also hides records of transactions that are
still open or were aborted, up to the last stable offset.

**Traps:** "a consumer reads everything the leader has written".

---

### 10. How do consumer groups and rebalances work?

**What they test:** whether you know how work is shared, what a rebalance costs and how to make it cheaper. This is
where Kafka differs most from a queue.

**Short answer:**

> Consumers with the same group id share a topic's partitions; each partition goes to one member, so a group never
> has more busy members than partitions. When members join or leave, a rebalance moves partitions. The old protocol
> stopped every member; cooperative assignment moves only the partitions that change, and the new protocol from
> KIP-848 lets the broker assign them, without a group-wide barrier. Static membership avoids a rebalance when a member
> restarts quickly.

**Deeper,** from starting three instances one after another:

| | Eager (range) | Cooperative sticky | KIP-848 |
|---|---|---|---|
| Who assigns | the group leader, a client | the group leader, a client | the broker |
| A member joins | everyone gives up everything | only moving partitions are revoked | only moving partitions are revoked |
| Group-wide barrier | yes | yes, in two rounds | no |
| A slow member blocks others | yes | yes | no |

- **A crash costs 45 s by default:** after `kill -9` a restarted consumer got no partitions for 43 to 45 s, until the
  dead member's `session.timeout.ms` ran out. A clean shutdown leaves the group at once.
- **Static membership:** with `group.instance.id` the restarted instance had its partition back in 2 s, and nobody
  else was disturbed. The cost: a static member that is gone for good keeps its partitions idle until the timeout.
- **A partition is handed over only between polls.** With `max.poll.records` 500 and 200 ms per record, new pods
  added by KEDA got no partitions for over three minutes; with 20 they had them at once (Kubernetes 14).
- **Two uses of groups in one service:** order-service's saga listeners share one group, so each reply is handled
  once; its status listener uses a new group per instance, so every instance sees every event (SSE 3).

**Follow-ups:** "What triggers a rebalance besides join and leave?" Exceeding `max.poll.interval.ms`, or new
partitions. "Can you have more consumers than partitions?" Yes, and the extra ones sit idle.

**Traps:** "add consumers to go faster" without "up to the number of partitions".

---

### 11. When do you commit offsets, and what does that mean for delivery?

**What they test:** at-most-once against at-least-once, and the window in each.

**Short answer:**

> The committed offset is the next record the group will read. Committing before processing turns a crash into a lost
> message; committing after turns it into a duplicate. I commit after the database transaction, which gives
> at-least-once, and make the handler idempotent. Committing record by record keeps the redelivery window small, at
> the cost of one commit per record.

**Deeper,** from killing a consumer in the middle of a batch:

| Ack mode | Processed before the crash | Processed again after it |
|---|---|---|
| `BATCH`, Spring's default | 5 | all 5: the batch was never committed |
| `MANUAL_IMMEDIATE` | 5 | none in this run; at most one in general |

- With `BATCH` a crash redelivers everything from the last poll, up to `max.poll.records`.
- Spring sets `enable.auto.commit` to false and commits from its container; the client's own background auto-commit
  could commit records that were not processed yet.
- A record sent to the DLT must also be committed, or the next restart sends it there again: question 6.

**Follow-ups:** "Where else can offsets live?" In the same database as the result, committed in one transaction,
which makes processing exactly-once for that database.

**Traps:** "use auto-commit, it is simpler".

---

### 12. Retention or compaction?

**What they test:** whether you know a topic is a log with a lifetime, and the difference between events and state.

**Short answer:**

> Retention deletes old data by time or size; compaction keeps the latest record per key and removes older ones.
> Events, like "order paid", use retention. Current state, like "stock of sku-1 is 7", can use compaction, so a new
> consumer rebuilds the full state. A record with a null value, a tombstone, deletes a key from a compacted topic.

**Deeper:**

- **Both work on whole closed segments,** not single records, and neither runs at an exact time. Data expired after
  30 s was deleted about 5 minutes later, at the next retention check.
- **Offsets never restart:** after deletion the log simply starts at a higher offset. After compaction the offsets
  have gaps.
- **Compaction keeps at least the latest value per key, not only it:** records in the active segment are never
  compacted, so a key appeared twice.
- **A consumer behind retention loses data:** its committed offset points to deleted records, and
  `auto.offset.reset` jumps it to the earliest or latest offset. Alert on lag well before that.
- **In this project:** the saga topics use retention; the Debezium heartbeat topics, `_schemas` and the Kafka Connect
  topics are compacted.

**Follow-ups:** "Can you combine them?" `cleanup.policy=compact,delete`: latest per key, nothing older than retention.

**Traps:** compacting a topic of partial updates, which loses everything but the last change.

---

### 13. What is KRaft, and what did it replace?

**What they test:** whether your Kafka knowledge is current: since Kafka 4.0 there is no ZooKeeper.

**Short answer:**

> Kafka's cluster metadata, which brokers exist, which partitions they lead, the ISRs and the topic configs, used to
> live in ZooKeeper. With KRaft it lives in a Kafka log, `__cluster_metadata`, replicated by a Raft quorum of
> controllers. One active controller writes, the others follow, and brokers read the log. Fewer moving parts, faster
> failover and many more partitions per cluster.

**Deeper:**

- **The quorum needs a majority:** 3 controllers survive one failure, 5 survive two.
- **Combined mode couples failures:** here each node was broker and controller, so losing two of three nodes also lost
  the quorum and metadata froze (question 7). Production runs 3 or 5 dedicated controllers.
- **Seen on Kubernetes:** killing the quorum leader, broker 2 took over within 4 s (Kubernetes 11). In Strimzi,
  controllers and brokers can be separate node pools.

**Traps:** describing ZooKeeper as current. It was removed in Kafka 4.0.

---

## Part 3: running it

The evidence for this part is in the README, Monitoring 4 and 5 and Phase 1, steps 10 and 11, on `main`, and
Kubernetes 11 to 14 on the `kubernetes` branch.

### 14. What do you monitor on a Kafka consumer, and what do you alert on?

**What they test:** whether you know that no single metric is enough, and that lag has to be measured from outside
the consumer.

**Short answer:**

> Three signals that cover each other. Is the process up. Is the group falling behind, which is consumer lag measured
> from the broker. Did anything reach a dead letter topic. Lag alone misses a dead service when there is no traffic;
> "up" alone misses a live service that is stuck; and a record on a DLT shows in neither, because the consumer moved
> on and its lag is 0.

**Deeper:**

- **Lag from the broker, not the client.** The client's own lag metric disappears when the consumer dies, exactly when
  it matters. An exporter computes lag as log end offset minus committed offset, and neither needs the consumer.
  With payment killed, the client series was gone and the exporter showed a lag of 3 (Monitoring 4).
- **Lag counts records, not time.** 1000 is nothing on a busy topic and an emergency on a quiet one. The threshold
  comes from the topic's normal behaviour, and the trend matters more than one value.
- **Detection time adds up:** scrape interval, plus evaluation interval, plus the alert's `for`. With Prometheus's
  default evaluation interval of 1 minute, the alerts were still pending 80 s after the failure (Monitoring 5).
- **A DLT alert is an event.** It fires when a record arrives and clears later while the record is still there.
  Someone has to own each record until it is decided.

**Follow-ups:** "Do you alert on the number of group members?" Here it was wrong: the exporter showed 0 members for
groups using the new consumer protocol. Check a metric against reality before alerting on it. "Who sends the alert?"
Prometheus only decides that it fires; Alertmanager routes, groups and silences.

**Traps:** "We alert when lag is above zero". On a busy topic lag is never zero.

---

### 15. Lag is growing. What do you do?

**What they test:** a calm diagnosis before a fix, and knowing that adding consumers has a ceiling.

**Short answer:**

> First find out which kind of lag it is. If the consumer is dead, restart it; the work waits in the log. If it is alive
> but its committed offset does not move, it is stuck on one record, so look at its logs and the failure metrics. If
> it moves but slower than the producers, it needs more capacity: more consumers up to the partition count, or faster
> handling of each record. Above the partition count only more partitions help.

**Deeper:**

- **Per partition, not per topic.** One partition with all the lag points at a hot key or a stuck record. Lag spread
  over all partitions points at too little capacity.
- **A log makes an outage a delay.** Payment was killed with three orders in flight; the commands waited, and after
  the restart all three were confirmed (Monitoring 4). With a longer outage the saga's timeout cancelled the order
  instead, and the refund made it consistent (Monitoring 5).
- **Slow often means the database,** not CPU. Each record here is a database transaction, which is why scaling on CPU
  would see the wrong thing.

**Follow-ups:** "Can you just add partitions?" Yes, but the key to partition mapping changes, so ordering per key
breaks for keys that move, at the moment of the change. "And if one record is poison?" Retries with backoff, then a
DLT, so one record does not hold the partition (question 6).

**Traps:** adding consumers beyond the partition count. The extra ones sit idle.

---

### 16. How do you scale consumers automatically?

**What they test:** the partition limit, the right metric, and the hidden cost of large batches.

**Short answer:**

> On lag, not CPU, and never past the partition count. I used KEDA on Kubernetes: it reads the lag of the group and
> drives a HorizontalPodAutoscaler, with a target lag per replica. And the batch size matters: a new consumer gets
> partitions only when the old one finishes its current batch, so a slow consumer needs a small `max.poll.records`.

**Deeper,** from Kubernetes 13 and 14, 3000 records at 200 ms each:

| | `max.poll.records` 500 | `max.poll.records` 20 |
|---|---|---|
| 3 pods ready | +37 s | +37 s |
| all 3 have partitions | +231 s | +37 s |
| lag at 0 | +474 s | +298 s |

- **Pods were ready long before they had work.** With 500 records per poll, one batch took up to 100 s, and the
  partitions moved only between polls.
- **A fourth pod got nothing.** KEDA went to 4 replicas for 3 partitions; `maxReplicaCount` now equals the partition
  count.
- **Scaling down waits** about five minutes, the HPA's stabilization window, so a short dip does not remove pods that
  are needed again a moment later.
- **The Deployment has no `replicas` field,** or every `kubectl apply` would reset what the autoscaler chose.

**Follow-ups:** "What does a small batch cost?" More polls and more commits for the same work; it pays off only when
each record is slow. "What does scaling cost the running consumers?" A rebalance. With the cooperative or the new
KIP-848 protocol only the moving partitions stop (question 10).

**Traps:** "Scale on CPU". A consumer waiting on a database is slow with idle CPU.

---

### 17. What is `max.poll.interval.ms`, and what happens when processing is slow?

**What they test:** the difference between "dead" and "too slow", which are detected by two different timeouts.

**Short answer:**

> Two timeouts. `session.timeout.ms` is about heartbeats, sent by a background thread: miss them and the member is
> dead. `max.poll.interval.ms`, 5 minutes by default, is about progress: if the code does not call `poll` again in
> that time, the client leaves the group, its partitions go to others, and its next commit fails. So the time for one
> batch, `max.poll.records` times the time per record, must stay well below it.

**Deeper:**

- **What it looks like:** the batch is processed, the commit is rejected, another member gets the same records and
  processes them again. Duplicates, then possibly the same loop on the next member. The inbox makes the repeats
  harmless, but the work is wasted.
- **Fixes, in order:** fewer records per poll, faster handling, a longer interval. A longer interval also makes every
  rebalance wait longer for that member.
- **A crashed member is a different timeout.** After `kill -9`, the new instance waited 45 s, the default
  `session.timeout.ms`, before it got partitions. A clean shutdown sends `LeaveGroup` and the rebalance starts at once.
  Static membership brought the restart down to 2 s (Phase 1, steps 10 and 11).

**Traps:** mixing up the two timeouts, or raising `max.poll.interval.ms` to an hour to hide a slow consumer.

---

### 18. How do you size memory for Kafka brokers?

**What they test:** whether you size for failure, not for the quiet state, and know a broker uses memory outside the
heap.

**Short answer:**

> For the failover, not for normal load. When a broker dies, the survivors take over its partitions and its client
> connections, and their memory grows. I saw it happen: with a 768 MiB limit, killing one broker got a second one
> OOMKilled 8 s later. Two of three down meant `min.insync.replicas` could not be met, and writes stopped. With 1 GiB
> the same test added about a second.

**Deeper,** from Kubernetes 11 and 12:

- **Heap is the smaller part.** The heap was 384 MiB. Metaspace, thread stacks and network buffers come on top, and the
  page cache lives outside the JVM. A surviving broker peaked at 859 MiB, above the old limit.
- **What it did to orders:** created in the 25 s after the kill, 8.6 s on average and 18.8 s at most with 768 MiB;
  2.3 s and 4.0 s with 1 GiB. None lost either way.
- **Small heap, large page cache** is the usual Kafka advice: Kafka reads recent data from the operating system's
  cache, not from the heap.
- **Spread brokers over machines.** Here two brokers shared a node; losing that node would stop writes.

**Traps:** "The heap size is the memory it needs".

---

### 19. How do you deploy without downtime?

**What they test:** whether you know why a planned restart is safe and a crash is not, on both the broker and the
consumer side.

**Short answer:**

> One at a time, and only after the previous one is healthy again. A broker that is stopped cleanly moves its partition
> leadership away first, so clients barely notice; a crashed one leaves its partitions without a leader until the
> controller acts. On Kubernetes the Strimzi operator does this: a config change rolled the three brokers one by one,
> the quorum leader last, while 300 orders were placed: all confirmed, and the average time did not grow.

**Deeper:**

| Brokers | Orders created | Average | Slowest |
|---|---|---|---|
| rolling update, 1 GiB | 149 during the update | 2.1 s | 5.8 s |
| broker killed, 768 MiB | 48 in the 25 s after | 8.6 s | 18.8 s |
| broker killed, 1 GiB | 48 in the 25 s after | 2.3 s | 4.0 s |

- **Services:** a Deployment replaces a pod only after the new one is ready. A Schema Registry pod that crashed on
  start never took the old one down (Kubernetes 7).
- **Probes:** startup gives a slow JVM time, liveness restarts a hung container, readiness takes a pod out of traffic
  without restarting it.
- **Consumers:** a clean shutdown leaves the group at once. Static membership, with a stable id per instance, avoids
  the rebalance entirely on a quick restart.
- **Contracts:** the new version must read what the old one wrote and the other way round, because both run at once
  during the rollout. That is Part 4.

**Traps:** testing only the planned restart. The crash is the case that hurts, and it behaves differently.

---

### 20. Why run Kafka on Kubernetes with an operator?

**What they test:** whether you know that Kafka is stateful, and what an operator adds over plain Deployments.

**Short answer:**

> Kafka needs a stable identity and its own disk per broker, restarts in a safe order, certificates and careful
> upgrades. An operator encodes what a person would do. With Strimzi I describe the cluster, topics and connectors as
> resources, and its reconcile loop keeps the real state equal to them. Stateless services stay plain Deployments.

**Deeper:**

- **A killed broker came back** on the same node and the same volume, ready after 23 s (Kubernetes 11).
- **Desired state wins.** A topic setting changed by hand was undone after 126 s; the same change made in the
  `KafkaTopic` resource took 1 s. Topics and connectors become code reviewed in Git.
- **The cost:** about 6 GiB of memory instead of 3.5 GiB for the same system on Docker Compose, and more steps to
  start. Compose stays the tool for development.

**Follow-ups:** "Would you run Kafka on Kubernetes at all?" Often a managed service is cheaper than the people who
would run it. On Kubernetes, an operator is the minimum.

**Traps:** "A StatefulSet is enough". It gives identity and disks, not safe rolling restarts or partition-aware
operations.

---

## Part 4: change over time

The evidence for this part is in the README, Schemas 1 to 4. Questions 24 and 25 are partly general knowledge, not
tested here; they say which part.

### 21. How do you change an event without breaking its consumers?

**What they test:** whether you know the compatibility modes by what they protect, not only by name.

**Short answer:**

> A schema registry holds every version of the contract and refuses a new one that breaks the rule set for it.
> `BACKWARD` means a reader with the new schema can read old data; `FORWARD` means an old reader can read new data;
> `FULL` is both, and `_TRANSITIVE` checks against every earlier version, not only the last. For events read by other
> teams I use `FULL_TRANSITIVE`: the producer and its consumers upgrade on their own schedule, and old data stays in
> the topic.

**Deeper,** changes made in inventory only, with order-service not rebuilt:

| Change | Mode | Registry | Order |
|---|---|---|---|
| add `warehouse` with a default | `BACKWARD` | version 2 | `CONFIRMED` |
| remove `orderId` | `BACKWARD` | accepted | reply on the DLT, order cancelled by the timeout |
| remove `orderId` | `FULL_TRANSITIVE` | refused | nothing bad written |

- **`BACKWARD`, the default, protected the wrong side.** A new reader can read old data without `orderId`, so the
  removal passed. But the reader that mattered was the old order-service, which needed `orderId`.
- **Safe changes under `FULL`:** add or remove a field that has a default. Renaming is a removal plus an addition.
  Changing a type is breaking, apart from a few promotions such as `int` to `long`.
- **The consumer reads by name with the writer's schema,** found by the schema id in each message, and keeps no copy
  of it. A field added later does not break it.

**Follow-ups:** "The registry already had the bad version. What then?" It answers a schema it already has with the
existing id, without checking again, so the bad version had to be deleted first. "What broke besides the
consumer?" The DLT publisher: the listener now read `byte[]`, the recoverer had only a string template, and the
record was retried forever, blocking its partition. Changing a listener's value type changes what its error handler
must write.

**Traps:** "Backward compatible, so it is safe". Safe for which reader?

---

### 22. Who registers a schema, and when?

**What they test:** whether a breaking change is caught before it exists, or only when a message is sent.

**Short answer:**

> The build, not the running service. In CI, the Maven plugin tests the schema file against the registry on every
> change and fails the build if it is not compatible; the deploy registers it. The service has auto-registration off,
> so it only looks up the id of the exact schema it carries, and cannot publish a schema nobody reviewed.

**Deeper:**

- **Before:** inventory registered `StockReserved` at the first message, inside a database transaction. A breaking
  change showed up as `Error registering Avro schema` at run time, and the command went to the DLT.
- **After:** removing `orderId` failed `test-compatibility` with `BUILD FAILURE`. A compatible change deployed without
  `register` failed with `Schema not found`; after `register`, the running service found it without a restart,
  because a failed lookup is not cached.
- **A fresh environment needs the register step** too, since its registry starts empty. Here it is
  `infra/setup.sh schemas`.

**Follow-ups:** "And if the registry is down?" The id is cached after the first lookup, so running services go on;
only a new schema, or a new instance, needs the registry. A first lookup failing inside the transaction should roll it
back and retry; this was not tested.

**Traps:** leaving auto-registration on in production.

---

### 23. A producer and its consumer deploy independently. In what order do you change them?

**What they test:** whether you think about the time when two versions run at once, which is every deploy.

**Short answer:**

> It depends on the mode, and with `FULL` it does not matter, which is why I choose it. Under `BACKWARD` the consumers
> upgrade first, because only new readers are promised to read both. Under `FORWARD` the producer goes first. And a
> rolling update always has both versions running together, plus old messages still in the topic, so the change has
> to work in both directions anyway.

**Deeper:**

- **Removing a field in steps:** give it a default, so readers survive without it; release the consumers that stop
  using it; then remove it from the producer. Each step is compatible on its own.
- **Adding a required field** is the same in reverse: add it with a default first, produce it, then let consumers
  rely on it.
- **Here:** every schema change was made in inventory alone, and order-service kept running unchanged. The one change
  that broke it was refused by `FULL_TRANSITIVE` before a message existed.
- **Replay** is the reason for `_TRANSITIVE`: a consumer reset to the start of the topic meets every version ever
  written, not only the last one.

**Traps:** "We deploy both at the same time". There is no such moment in a rolling update.

---

### 24. Avro, Protobuf or JSON?

**What they test:** a reasoned choice, not a favourite.

**Short answer:**

> I used Avro for one event, with Schema Registry, and kept JSON for the others to compare. Avro is compact, the
> schema is not repeated in each message, only its id, and the registry enforces compatibility. Protobuf gives the same
> with generated code that many teams already use for gRPC. Plain JSON is readable and easy to start with, but has no
> contract unless you add JSON Schema, so a breaking change is found by the consumer.

**Deeper:**

- **The wire format,** seen on the topic: byte `0`, a 4-byte schema id, then the Avro data. The JSON replies next to it
  were plain text.
- **The price:** messages cannot be read with a plain console consumer, and the outbox payload became `BYTEA`, so the
  database row is no longer readable either. Debezium had to pass the bytes through unchanged.
- **One subject per type:** several event types on one topic need `RecordNameStrategy`; the default allows one schema
  per topic.
- **General knowledge, not tested here:** Protobuf's evolution rules work through field numbers; unknown fields are
  kept and ignored by old readers.

**Traps:** choosing JSON "because it has no schema". It has one; it is just not written down.

---

### 25. A change cannot be made compatible. What now?

**What they test:** whether you have a plan beyond "talk to the other team". This was not needed in this project;
the answer is the usual practice.

**Short answer:**

> Treat it as a new contract. Publish a new event type or a new topic version, written next to the old one for a
> while; consumers move to the new one at their own pace; when the last one has moved and the old data has expired or
> is no longer needed, stop writing the old one. The registry never has to accept a breaking version on the old
> subject.

**Deeper:**

- **Writing both from one transaction** is cheap with an outbox: two rows, two events, one commit.
- **Track the consumers.** The old version can go only when its consumer groups are gone or have no lag on it.
- **An upcaster** in the consumer, converting old versions to the new shape when read, is the alternative when the
  old data must be replayed.

**Traps:** forcing it through with compatibility set to `NONE` for one deploy.

---

## Part 5: observability

The evidence for this part is in the README, Monitoring 1 to 6 and Tracing 1 to 4.

### 26. How do you follow one request through asynchronous services?

**What they test:** whether you know that a trace context travels only where something carries it, and that an outbox
breaks the usual path.

**Short answer:**

> With distributed tracing: OpenTelemetry in every service, W3C `traceparent` headers on the messages, and Jaeger to
> look at the result. Instrumenting the listeners was not enough, because the services do not send to Kafka; Debezium
> does, in another process. So the context goes the same way as the message: the service writes its `traceparent`
> into the outbox row in the same transaction, Debezium copies the column into a Kafka header, and the listener
> continues the trace from it. One order went from five unrelated traces to one tree.

**Deeper:**

- **What broke first:** with every listener observed, one order made five traces of one span each. Each listener found
  no `traceparent` header and started a new trace.
- **What the tree shows** for a successful order: the work inside the services was about 270 ms of 2.4 s; the rest is
  the gaps between spans, which hold the commit, Debezium and Kafka. Debezium has no span of its own, so those gaps
  cannot be split further.
- **A failed payment** became one trace of 7 spans, with the compensation in the same tree.
- **Old rows still work:** a row with no `traceparent` simply starts a new trace.

**Follow-ups:** "Why not build the header string yourself?" The `Propagator` writes it, so the format lives in one
place and can change. "Deploy order?" The column migration first, then the connector change that reads the column.

**Traps:** "Add the tracing library and it works". It works only along paths the library can see.

---

### 27. Which metrics lie when a consumer dies?

**What they test:** whether you have watched metrics during a failure, not only on a dashboard on a quiet day.

**Short answer:**

> The ones that come from the consumer itself. The client's lag metric did not show a growing number when payment was
> killed; the series simply disappeared, so an alert on it would stay silent exactly then. Lag has to come from the
> broker's offsets, and the `up` series from scraping tells you the process is gone. Pull helps here: a service that
> pushes and dies just goes quiet.

**Deeper,** more numbers that were wrong or missing:

- **Group members:** the exporter showed 0 members for groups that were running, probably because they use the new
  consumer protocol. Never alert on a metric you have not checked against reality.
- **`rate` on a new counter:** the failure panel showed 0 after three real failures. The labelled counter is created at
  the first failure, so Prometheus first sees it at 1 and has no earlier sample to compare with. The panel shows the
  raw count now.
- **Two consumers in one service:** order-service has two listeners, so its metrics come twice with different
  `client_id`s, and queries must sum.
- **Unclear names:** a failure showed as `KafkaListenerEndpointContainer#1-0` until each listener got an `id`. That `id`
  needs `idIsGroup = false`, or it becomes a new consumer group with no offsets.

**Traps:** "Our dashboard is green, so it works". A missing series looks the same as a healthy one on many dashboards.

---

### 28. Work starts from a scheduler, not a request. How does it join the right trace?

**What they test:** whether you understand that a parent span is only an id, which can be stored and used later.

**Short answer:**

> The saga stores the `traceparent` of the request that started it in its own row. When the timeout job finds a stuck
> saga, it restores that context, starts a span under it, and everything it writes, such as `ReleaseStock`, follows as
> children. The parent span ended long ago; that does not matter, since a parent is only an id.

**Deeper,** inventory stopped, the timeout fired, inventory restarted:

```text
http post /orders                      0 ms
  inventory-commands process      50068 ms    ReserveStock, after the restart
    inventory process             50734 ms    StockReserved, a late reply
  saga timeout RESERVING_STOCK    33725 ms
    inventory-commands process    50130 ms    ReleaseStock
      inventory process           50772 ms    StockReleased
```

One trace shows the whole incident: the request, the 33 s wait, the timeout, and the late command with its
compensation as two branches.

**Traps:** linking the work to the job's own trace. Then the order's trace ends at "PENDING", and the compensation is
somewhere else.

---

### 29. Metrics, logs and traces: what is each for, and what does tracing cost?

**What they test:** whether you pick the tool by the question.

**Short answer:**

> Metrics answer "is the system healthy": cheap, aggregated, for alerts and dashboards. Traces answer "where did this
> request go and where did its time go": one request at a time. Logs answer "what exactly happened here": details
> and errors. I alert on metrics, follow a bad order with its trace, and read the logs of the span that failed.
> Tracing every request is expensive, so production keeps a sample.

**Deeper:**

- **Sampling:** here 100%, for practice; the default is 10%. At 100%, the Prometheus scrapes and the timeout job made
  more traces than the orders did.
- **Pull and push:** Prometheus pulls metrics and gets `up` for free; traces are pushed over OTLP. Jaeger keeps them in
  memory here, so a restart empties it.
- **Vendor-neutral:** the services depend on OpenTelemetry, not on Jaeger, so the backend can change without code.
- **General knowledge, not tested here:** head sampling decides at the start of a trace, so it can drop the one that
  fails; tail sampling, in an OpenTelemetry Collector, decides after seeing the whole trace and can keep every error.

**Traps:** "We log everything, so we do not need tracing". Logs of five services do not show which line belongs to
which order without a shared id.

---

### 30. An order is slow. How do you find out why?

**What they test:** a method, and honesty about the limits of what you found.

**Short answer:**

> Open its trace and look at where the time goes: inside a span, it is that service's work, and its logs and metrics
> say more; between spans, it is the path between them, the commit, the CDC connector and Kafka. Then check lag on the
> topic of that hop, because waiting behind other records looks the same as a slow hop.

**Deeper:**

- **A normal order:** about 270 ms of work in 2.4 s; the gaps were the CDC path.
- **An unsolved case,** seen while writing `HOW_TO_RUN.md` and not recorded in the README: after a restart of the
  Compose environment, orders took about 9.7 s instead of 2 to 3. The trace placed the delay in the hops that start
  from order-service's outbox, 4.3 s and 3.1 s, not in any service's work. The cause was not found. In an interview this is a good story, if told honestly: the trace narrowed it to one
  path, and the next step would be Debezium's own metrics, such as how far behind the log it is.
- **Blocked partitions:** in Schemas 3 a reply that could not be dead-lettered was retried forever, and the timeout's
  message waited behind it. A slow order can be another record's problem.

**Traps:** guessing from one service's logs before looking at where the time went.

---

## Part 6: comparisons

Most of this part is general knowledge, not measured here; where the project shows something, the section is named.
It is written for someone who comes from RabbitMQ, which is the comparison interviewers ask for most.

### 31. What is the real difference between Kafka and RabbitMQ?

**What they test:** whether you know the model underneath, not a list of features.

**Short answer:**

> RabbitMQ is a broker of queues: a message is routed to a queue, delivered, acknowledged and then gone. Kafka is a
> replicated log: a record is appended and stays for the retention time, whoever reads it, and each consumer group
> keeps its own position in it. Everything else follows from that. Kafka can replay and serve many independent
> readers of the same data; RabbitMQ has richer routing and per-message handling.

**Deeper:**

| | RabbitMQ (classic and quorum queues) | Kafka |
|---|---|---|
| After it is read | deleted once acknowledged | kept until retention or compaction removes it |
| Position | the broker tracks each message | each group commits one offset per partition |
| Acknowledgement | per message, in any order | an offset: everything before it is done |
| Ordering | per queue, until messages are redelivered or consumed in parallel | per partition, always |
| Parallelism | add consumers to a queue | at most one consumer per partition in a group |
| Routing | exchanges: direct, topic, fanout, headers | the producer picks the topic, the key picks the partition |
| Delivery | pushed to the consumer, limited by prefetch | pulled by the consumer with `poll` |
| Replay | not after the ack | reset the offset |

- **Seen here:** a dead consumer's commands waited in the log and were processed after the restart (Monitoring 4).
  Retention and compaction decide how long, independent of consumers (Phase 1, step 12).
- **RabbitMQ has a log too:** streams, since version 3.9, give replay and offsets. The comparison above is about its
  queues, which is what most teams use.

**Traps:** "Kafka is faster". It is built for throughput and retention; for a small work queue the difference does
not matter and RabbitMQ is simpler.

---

### 32. When would you not use Kafka?

**What they test:** judgement. A senior engineer can say no to their favourite tool.

**Short answer:**

> When I need a task queue and not a log: jobs that many workers take one at a time, with per-message retry, delay or
> priority, and nobody will read them again. Also when the volume is small and the team cannot run Kafka, or a
> request needs an immediate answer. Kafka fits when the same events have several readers, must be replayed, or must
> stay in order per key at high volume.

**Deeper:**

- **Per-message features RabbitMQ has and Kafka does not:** message priority, a delay per message, TTL per message,
  and redelivering one message while the others go on. In Kafka they are built by hand: retry topics, a DLT, a
  scheduler.
- **More consumers than partitions:** in a Kafka group the extra consumers sit idle (Kubernetes 13). A queue takes any
  number of competing workers.
- **Request and reply:** possible on Kafka with a reply topic and a correlation id, but synchronous HTTP or gRPC is
  usually better when the caller waits.
- **The cost of running it:** brokers, a controller quorum, a schema registry, Connect, monitoring of lag. In this
  project that was about 3.5 GiB of containers on one laptop.
- **Changing, not measured here:** Kafka 4 adds share groups, KIP-932, a queue-like way to consume where records of one
  partition go to several consumers and are acknowledged one by one. Check how mature it is in the version you would
  run before you rely on it.

**Traps:** "Kafka can do everything RabbitMQ does". It can be made to, at a cost each time.

---

### 33. Which RabbitMQ habits do not work in Kafka?

**What they test:** whether you have really moved between the two, or only read about Kafka.

**Short answer:**

> Three that I had to unlearn. One: there is no per-message ack, so one failing record holds up its partition unless
> I move it away, with retries and then a dead letter topic. Two: scaling stops at the partition count. Three:
> a fanout is not an exchange but a consumer group per reader; every group gets every record.

**Deeper,** habit by habit:

| RabbitMQ habit | Kafka equivalent | Seen in the project |
|---|---|---|
| nack and requeue one message | retry in place with backoff, then publish to a DLT and commit | question 6 |
| dead letter exchange | a DLT written by the consumer's error handler; nothing is automatic | Schemas 3: the handler itself failed |
| `prefetch` | `max.poll.records`, and the batch must finish within `max.poll.interval.ms` | question 17 |
| more workers on a queue | more partitions first, then more consumers | Kubernetes 13 |
| fanout exchange, one queue per instance | a consumer group per instance | SSE 3, branch `sse-with-frontend` |
| a message is gone after the ack | a record stays; consumers must be idempotent, as a reset or a rebalance replays | question 3 |

- **The fanout case in this project:** every order-service instance must see every status event, to reach its own
  browser connections. Each instance uses its own group, `order-service-status-<random id>`, starting at `latest`.
  That is a fanout exchange with exclusive queues in RabbitMQ terms.
- **Exactly-once does not carry over either.** Kafka's transactions cover Kafka to Kafka; a database write still
  needs an inbox, as with RabbitMQ.

**Traps:** "The DLT works like a DLX". In Kafka the consumer has to write it, and if that write fails the record
stays where it is.

---

### 34. Why did you choose Kafka for this system?

**What they test:** whether the choice came from the problem.

**Short answer:**

> Four reasons from the requirements. The same events have several readers: the saga, the live status for browsers,
> and potentially analytics later. Order matters per order, which a key gives me. CDC with Debezium writes the outbox
> to Kafka without code, from the database log. And replay: a new consumer or a fixed bug can reread the history. The
> price is more infrastructure and per-message handling that I had to build myself.

**Deeper:**

- **What I built that RabbitMQ would have given me:** retries with backoff and DLTs per topic, and a scheduler for
  timeouts instead of per-message TTL.
- **What RabbitMQ would not have given me:** replay, independent readers without changing the producer, and the
  Kafka-native tooling around the outbox, namely Debezium's outbox router and Schema Registry.
- **What I would choose differently:** for a pure job queue, such as sending emails, RabbitMQ.

**Traps:** "Because everyone uses Kafka".

---

## Closing

Thirty-four questions in six parts. Before an interview, read the short answers of Part 1 aloud, then pick one
question from each other part and answer it to the end, follow-ups included. The answers that impress most are the
ones with a number and a failure in them: something that broke, how it was found, and what changed afterwards.
