# Build Notes: Pattern 1, Impossible Travel

## Components

### Reusable (All Patterns)

- **Consumer loop**: polls Kafka in batches and commits offsets per batch.
- **Filter**: logs `BOS`/`EOS` and keeps matching events. Only the match rule (here, in-person swipes) changes per pattern.
- **Dedup**: drops repeated `txn_id`s with `SET NX EX`.
- **Per-card history**: stores events in event-time order in a sorted set. Other patterns can key it by card or merchant.
- **Suppression**: allows one alert per entity within ±N simulated hours (`alerts:{card_id}`).
- **State bounds**: trims history by simulated time and sets real-time TTLs on every key.
- **Logging**: prints running counts every 10 seconds and one `SUSPECTED` line per detection.

### Impossible Travel Only

- **Positions**: stores each swipe's lat/lon (`geo:{card_id}`).
- **Neighbor lookup**: finds the swipes just before and just after the new one, so late swipes are handled.
- **Speed rule**: uses `GEODIST` ÷ Δt and flags pairs over 900 km/h, or Δt = 0 with distance > 0.

## Scope

- Only `consumer/main.py` changes. `consumer/requirements.txt` already lists `quixstreams` and `redis`.
- The detector logs and nothing more: a running count every 10 real seconds, and one `SUSPECTED impossible_travel ...` line for each detection.
- Not in scope yet: writing to `fraud-alerts`, sending to the grader, `EOS` flush and submit, and the LLM or cardholder notes.

## References

- `06_kafka/bluesky/bluesky-consumer.py`: quixstreams consumer poll loop with Redis.
- `07_redis/basics.py`: keys and TTLs.
- `producer/main.py`: the `log()` helper and the 10-second reporter thread.
- Haversine distance is written from scratch because no reference covers it.

## Flow

1. Poll Kafka in batches of up to 500 messages or 0.5 real seconds, whichever comes first.
2. Log `BOS` and `EOS`. Keep only messages where `type == "swipe"` and `channel == "in_person"`.
3. **Dedup:** run `SET seen:{txn_id} 1 NX EX 600`. If the key already exists, the swipe is a duplicate and is skipped.
4. **Store:** `ZADD travel:{card_id}` with score = `event_time` in ms and member = `txn_id|lat|lon`. The sorted set keeps swipes in event-time order, so a late swipe falls into its correct place.
5. **Neighbors:** fetch the in-person swipes just before and just after the new one by event time. A late swipe can land between two stored swipes, so both pairs are checked.
6. **Rule:** alert when haversine km ÷ hours is over 900 km/h, or when Δt = 0 and distance > 0. The later swipe of the pair is the one reported.
7. **One alert per incident:** `SET alerted:{txn_id} NX` on the later swipe.
8. **Bound state:** `ZREMRANGEBYSCORE` drops entries more than 12 simulated hours old. Each key also gets a TTL as a backstop.

## Design Questions And Decisions

| # | Question | Options | Decision |
|---|---|---|---|
| 1 | History window per card | ~3 h (small, but may miss swipes that arrive hours late) vs. 12–24 h (catches very late swipes, more state) | **12 simulated hours** |
| 2 | Dedup TTL | Duplicates arrive within 5 simulated seconds, but Redis TTLs run on real time | **10 real minutes** |
| 3 | Redis calls | A few separate calls per swipe (simpler) vs. pipelines (faster at ~480 msg/s) | **Pipelines**: three round trips per batch (dedup, store and look up, alerted check) |
| 4 | Log cadence | Every N messages vs. every N real seconds | **Every 10 real seconds**, the same as the producer |
| 5 | Consumer settings | — | **`auto_offset_reset="earliest"`, consumer group `fraud-detectors`** |

## Other Choices Made In The Code

- `travel:` and `alerted:` keys get a 30-minute real-time TTL as a backstop. The 12-hour window itself is enforced in simulated time by `ZREMRANGEBYSCORE`.
- Swipes with the same `event_time` are ordered by `(event_time, member)`, which is the same order Redis uses. This way a tied pair is reported only once.
- Offsets are stored once per batch, not once per message.
- If a Redis error or a malformed swipe breaks a batch, the batch is logged and skipped so the consumer doesn't crash.

## Known Limits

- A swipe that arrives more than 12 simulated hours late may have no stored neighbors, so it is never checked.
- Once an alert is raised it can't be withdrawn. Say A→C was alerted, and then a late B arrives between them so that A→B→C is plausible. The alert on C still stands.
- Shared cards (cardholder notes) are not handled yet, so they produce false positives.

## Revision 2: False Positives And Redis GEO

**Cause.** In the first practice run, 136 alerts fell on about 48 cards. 28 of those cards had exactly 2 alerts, 30–60 simulated minutes apart. Each fraud incident (home → remote) also alerted on the cardholder's next swipe back home (remote → home). That second alert falls outside the case's time window, so it is a false positive. Shared cards alternate cities all day and alerted 5–8 times each. Late swipes that formed new fast pairs added a few more repeats.

| # | Question | Options | Decision |
|---|---|---|---|
| 6 | One alert per incident | (a) one alert per card per round vs. (b) suppress for N simulated hours | **(b) 2 simulated hours**, checked on both sides of the new alert's `event_time` because swipes arrive late |
| 7 | Distance | haversine in Python vs. Redis `GEODIST` | **Redis GEO**: `GEOADD geo:{card_id}` and `GEODIST ... km` |
| 8 | Trimming `geo:` keys | trim by simulated time vs. real-time TTL only | **Real-time TTL only** (30 min); about 67 swipes per card per day, so the sets stay small |

**Changes:**
- `alerts:{card_id}` is a sorted set of alert times. A suspect is skipped if `ZCOUNT` finds another alert within ±2 h. This replaces `alerted:{txn_id}`.
- `travel:{card_id}` members are now plain `txn_id`s. Positions live in `geo:{card_id}`.
- There are now five Redis round trips per batch: dedup, store and find neighbors, GEODIST, suppression check, and recording the alert.
- Redis GEO uses an Earth radius of 6372.8 km, not 6371. That is a 0.03% difference and only matters for speeds within about 0.3 km/h of 900.
- A new metric, `suppressed`, counts suspects that were skipped as part of an earlier incident.

**Known limits:**
- A second, separate incident on the same card within 2 h of the first is not reported.
- If the first alert was a mistake (for example a late swipe that broke up a pair), the real incident within 2 h is suppressed.
- Shared cards still produce one false positive every 2 h until cardholder notes are handled.
