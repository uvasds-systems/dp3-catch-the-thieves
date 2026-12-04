# Build Guide: Pattern 2, Card Testing

These are notes and decisions for adding the pattern 2 detector to `consumer/main.py`, alongside the existing pattern 1 (impossible travel) detector. Pattern 2 does not use the LLM.

## Rule (From The Project README)

| Step | Rule |
|---|---|
| Filter | `amount < 2.00`, online or in person |
| Key By | `card_id` |
| Window | any 10-minute span of `event_time` (sliding, not fixed buckets) |
| Alert If | 5 or more tiny swipes on one card within 10 minutes |
| Report | `card_id`, the `txn_id`s in the window, and the `event_time` of the 5th tiny swipe |

## Why A Sliding Window, Not A Session Window

A session window groups swipes separated by less than some inactivity gap. It does not match the rule: five tiny swipes 8 minutes apart form one 32-minute session, which would alert even though no 10-minute span holds five swipes. The detector checks every 10-minute span instead.

The quixstreams sliding-window reference (`ds3022/06_kafka/windowing/synthetic_sliding_windows.py`) needs a StreamingDataFrame. `main.py` uses a raw consumer poll loop (from `bluesky-consumer.py`), so the window is kept in a Redis sorted set, the same way pattern 1 keeps its per-card history.

## Components

### Reused From Pattern 1

- **Consumer loop, batching, offset commits**: unchanged.
- **Dedup**: `drop_duplicates` (`SET NX EX`). It now runs on every swipe that is in person **or** tiny, before the swipes are split by detector, so a duplicated online probe is counted once.
- **Per-card sorted-set history, trimming, TTLs**: same approach as `travel:{card_id}`.
- **Alert writer and suppression**: `report_new_suspects` is generalized to take a `pattern`. Alert keys are now `alerts:{pattern}:{card_id}`, and each pattern has its own suppression span in `SUPPRESS`.
- **Logging**: the reporter line adds `tiny`, `ct_suspected`, `ct_suppressed`, and per-pattern `alerts_written`.

### Card Testing Only

- **`tiny:{card_id}`**: sorted set, score = `event_time` (ms), member = `txn_id`.
- **`find_card_tests(r, tiny)`**: one pipeline per batch. For each new tiny swipe at time t: `ZADD`, trim history older than t − 12 h, `EXPIRE`, then `ZRANGEBYSCORE` over [t − 10 min, t + 10 min].
- **`first_burst(window, me)`**: in the sorted window, finds the earliest run of 5 consecutive tiny swipes that includes the new swipe and spans ≤ 10 minutes. Returns the 5th swipe (alert `event_time`) and every tiny `txn_id` in that 10-minute window.

## Late Events

The lookup covers 10 minutes on **both** sides of each new swipe. A late probe can therefore complete a burst that lies before it, around it, or after it, and the check runs as soon as the late swipe arrives. Tiny swipes are kept for 12 simulated hours, so a probe that arrives hours late still finds its burst. A probe more than 12 simulated hours late (or more than `KEY_TTL` real seconds after the card's last tiny swipe) is still checked, but against whatever history remains.

## EOS

Pattern 2 holds no pending state: every tiny swipe is checked against its card's window as soon as it arrives. At `EOS` there is nothing to flush; `finish_round` only waits for pattern 1's held suspects, then writes the EOS marker.

## Decisions Made

| # | Question | Options Considered | Decision |
|---|---|---|---|
| 1 | Window edge: is "within 10 minutes" inclusive? | span ≤ 10:00, or < 10:00 | **≤ 10:00** (`CT_WINDOW_MS`, inclusive) |
| 2 | Suppression span (one alert per incident) | shorter risks two alerts for one long burst; longer risks merging two incidents on one card | **30 simulated minutes** (`CT_SUPPRESS_MS`), either side of an earlier alert's time |
| 3 | Tiny-swipe history (late-data allowance) | 3 h (less memory, misses hours-late probes), 12 h | **12 simulated hours** (`HISTORY_MS`, shared with pattern 1); tiny swipes are rare, so this is cheap |
| 4 | Alert writer | generalize `report_new_suspects`, or a separate pattern 2 function | **Generalize**: one function, `pattern` argument, per-pattern alert keys and suppression |
| 5 | Window type | session (gap-based) or sliding | **Sliding**, in a Redis sorted set (see above) |

## Verify

- Run a practice round from a clean stack (`docker compose down -v && docker compose up`).
- Watch for `SUSPECTED card_testing` lines in `logs/consumer-*.log`, and check that `ct_suspected` and `ct_suppressed` climb in the reporter lines.
- Check `card_testing` precision and recall in `/status` mid-round and in the `/submit` reply. Low precision with a high `ct_suppressed` count would suggest the suppression span is too short; low recall would point at dedup or late-event handling.
