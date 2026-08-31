# The gate: keeping up with a slow external call, without losing per-key ordering

A single-partition input topic, an external service that takes half a second per call, and a
producer pushing 200 messages a second into it. The demo shows those messages being evaluated
in parallel by a pool of share-group workers, and still arriving on the output topic in order,
per key.

A blocking `process()` in the stream topology against a 500 ms call manages max. **2 msg/s**.

# Architecture:

```
input-events ──┬── workers (share group) ── external service
               │              │
               │              |
               │      evaluated-events
               │              │
               └──────────────┴── [ gate ] ── ordered-output
```

The gate and the workers read the same topic independently, so an answer can arrive
for an offset the gate has not read yet.

    release the head while:   head.offset <= readUpTo   AND   head.verdict != null

`readUpTo` is the highest input offset the gate has consumed. Below it nothing new can appear, so
releasing is safe. Above it an older record for the same key may still be coming — the answer is
kept, but held.

## Run it

```bash
docker compose up --build -d
```

Links:

- **Redpanda Console** — http://localhost:8081
- **External service** — http://localhost:8082/health

Stop with `docker compose down -v` (the `-v` clears the broker volume and the demo starts clean).

## What to look at

**`docker compose logs -f verifier`** checks the ordering:

```
out=27140 | 299 msg/s | violations=0 | avg end-to-end 1180 ms | avg service call 498 ms
per-key ordering intact across 27140 messages (149.5x the sequential ceiling)
```

`violations=0` is the claim; the multiplier is the point.

**`docker compose logs -f gate`** shows the store staying small, which is the other thing worth
proving on stage:

```
readUpTo 91204 | released 27140 (299 msg/s) | pending 243 | held-early 118 | timeouts 0 | discarded 0
```

`pending` is in-flight work, not history - throughput x time-in-gate, and it stops there.
`held-early` counts answers that arrived before the gate had read their record: it should be
non-zero, because that race is exactly what this design absorbs.

**In Redpanda Console:**

| Topic | What you should see |
|---|---|
| `input-events` | the producer, going fast — read by both the workers and the gate |
| `evaluated-events` | the answers back, **in a jumbled order**, each carrying its input offset |
| `ordered-output` | per key, `inputOffset` strictly increasing — filter by key to see it clearly |

The jumble on `evaluated-events` next to the clean sequence on `ordered-output` is the whole talk in
two topic views. Use the Console's filter (`value.key == "unit-2"`) on both.

**Consumer groups** shows `evaluator-share-group` as a *share* group with several members on one
partition — which a classic consumer group cannot do.

## The moving parts

| Service | Role                                                                                     |
|---|------------------------------------------------------------------------------------------|
| `producer` | 100 msg/s across 200 keys — no ids, no sequences                                         |
| `gate` | tracks `readUpTo`, fills slots, releases head-first                                      |
| `worker` × 3 | share-group consumers on `input-events`; 500 records per poll, 120 concurrent calls each |
| `external-service` | sleeps 300-700 ms on a virtual thread; logs its own peak concurrency                     |
| `gate` | Kafka Streams; FIFO per key; releases head-first                                         |
| `verifier` | reads the output and shouts if any key goes backwards                                    |

## Examples of what to do

```bash
# push it harder - 400/s needs more concurrency than three workers have
docker compose stop producer
PRODUCE_RATE=400 docker compose up -d producer
docker compose up -d --scale worker=10

# starve it: one worker cannot keep up, lag grows, ordering STILL unchanged
docker compose up -d --scale worker=3

# watch the store drain to nothing when the producer stops
docker compose stop producer
docker compose logs -f gate          # slots waiting -> 0, then keys evicted climbs

# kill a worker mid-flight: the share group redelivers, the gate dedupes on the high-water mark
docker kill $(docker ps -q -f name=worker | head -1)
```

## How the correctness actually works

**One store, one composite key.**

    <record key> 0x00 <input offset, padded to 19 digits>  ->  Slot as JSON
    0x00 "readUpTo"                                        ->  the number as text

RocksDB compares serialized bytes, so the padding is what makes offset 9 sort below offset 10. The
meta row begins with 0x00, which sorts below every real key and never appears in a key's range.

**The head is a range scan.** `range(key\0 00…0, key\0 99…9)` returns that key's entries in offset
order, so the first one is the head.

**Either side may create a slot.** Whoever arrives first writes the entry; the other completes it.
An early answer is stored above `readUpTo` and simply is not eligible for release yet - that is the
whole race, expressed as one comparison instead of a parking map.

**Duplicates.** A worker that crashes before acknowledging gets its record redelivered. The second
answer lands on a filled slot and is ignored; if the slot was already released, the lookup finds
nothing and the offset is at or below `readUpTo`, so it is dropped.

**Two ways a head can stick**, both swept by the punctuator:

- at or below `readUpTo`, no verdict → the answer never came. Released as `TIMEOUT`.
- above `readUpTo`, has a verdict → an answer for a record the gate will never read, because
  retention expired it or the app was reset past it. **Discarded** — never forwarded, since the
  record was never accepted.

**The store does not grow.** Entries exist only between arrival and release, so the count is
throughput x time-in-gate: 300/s at ~0.8 s is roughly 240 rows. Stop the producer and it drains to
zero. The changelog is where the volume is — three records per message — so the store is created
with `segment.bytes=16 MiB`, `min.cleanable.dirty.ratio=0.1` and `delete.retention.ms=60s` to keep
the compacted topic near the live size, which is also your restore time after a rebalance.
