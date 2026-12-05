# Build Guide: Patterns 3 And 4 (Extra Credit)

Notes and decisions for the pattern 3 (test then cash-out) and pattern 4 (merchant burst) detectors in `consumer/main.py`. Neither uses the LLM. Both reuse the dedup, sorted-set history, suppression and alert-writer pieces built for patterns 1 and 2 (see `BUILD-IMPOSS-TRAVEL.md` and `BUILD-CARD-TESTING.md`).

## Shared Changes

- **Dedup every swipe.** Pattern 4 counts every swipe, so `process_batch` now dedups all swipes (not just in-person and tiny ones) before splitting them by detector.
- **Stream clock.** `round_state["clock_ms"]` is the latest `event_time` seen. Pattern 3 uses it to decide when a held cash-out has waited long enough.
- **Venue events.** `BOS.venue_events` is stored in `round_state["venue_events"]` (merchant_id → event_start times).
- **Alert writer.** `report_new_suspects` picks `merchant_id` instead of `card_id` for `merchant_burst`. Suppression keys are `alerts:{pattern}:{card_or_merchant}`.

## Pattern 3: Test Then Cash-Out

| Step | Rule | Constant |
|---|---|---|
| Cash-out | `amount >= 500` and `category` in `electronics`, `gift_card` | `CASHOUT_AMOUNT`, `CASHOUT_CATEGORIES` |
| Probes | tiny swipes (`amount < 2.00`) on the same card, **before** the cash-out, within 15 minutes | `P3_WINDOW_MS` |
| Count | 1 or 2 probes | `P3_MAX_PROBES` |
| Not card testing | fewer than 5 tiny swipes on the card from 25 min before to 10 min after the cash-out | `CT_MIN_SWIPES`, `CT_WINDOW_MS` |
| Hold | decide once the stream clock is 20 simulated minutes past the cash-out; decide everything left at `EOS` | `P3_HOLD_MS` |
| Suppress | one alert per card per 30 simulated minutes | `P3_SUPPRESS_MS` |

**How it works.** Cash-outs go into the `cashout_pending` sorted set (score = `event_time`). Every batch, `decide_cashouts` takes the ones older than `clock − P3_HOLD_MS`, reads the card's tiny swipes from pattern 2's `tiny:{card_id}` set, and alerts on the cash-out's `txn_id` and `event_time`. Holding handles a cash-out that arrives before its probes: by the time it is decided, a probe that was minutes late has arrived. 20 simulated minutes is well inside the 2-hour on-time window.

**Very late probes (bug found in round 20261205T054000Z).** One probe arrived 66 simulated minutes late, after its cash-out had already been decided (without it) at the 20-minute hold, so the case was missed (F1 0.995). A longer hold is not safe: the alert sender posts at most every 10 real seconds, which is about 48 simulated minutes at the end of a round, so a 90-minute hold could push alerts past the 2-hour on-time window. Instead, every cash-out is also kept in `cashouts:{card_id}`, and `requeue_cashouts` puts any cash-out in the 15 minutes after a newly arrived tiny swipe back into `cashout_pending`, where it is decided again at once with the probe. Suppression stops a second alert for a cash-out that was already alerted on. Replaying that round through the fixed code gave 107 alerts: the 106 live ones plus the missed case.

**Data check (practice round 20261205T032000Z).** 407 cash-out candidates: 300 had no tiny swipe in the hour before; 107 had 1 or 2 tiny swipes, the last 2.0 to 11.9 minutes before. No candidate had probes 15 to 60 minutes before, or 3 or more probes. The 15-minute window has about 3 minutes of margin on the true cases, and no decoys near it.

## Pattern 4: Merchant Burst

| Step | Rule | Constant |
|---|---|---|
| Window | distinct cards at the merchant in the 5 minutes ending at each swipe | `MB_WINDOW_MS` |
| Baseline | swipes at the merchant in the 3 hours before that window, per 5 minutes (floor of 1) | `MB_BASE_MS` |
| Alert if | at least 20 distinct cards **and** at least 5 × baseline | `MB_MIN_CARDS`, `MB_RATIO` |
| Exclude | `venue` swipes within ±60 minutes of one of that venue's `event_start` | `MB_VENUE_MS` |
| Suppress | one alert per merchant per simulated hour | `MB_SUPPRESS_MS` |
| Report | `merchant_id`, and the `event_time` of the swipe that pushed the count to the threshold | |

**How it works.** `find_bursts` adds every swipe to `merch:{merchant_id}` (member `card_id|txn_id`, score = `event_time`), trims it to 12 simulated hours (`HISTORY_MS`), and in the same pipeline reads the 5-minute window (distinct cards are counted in Python) and the baseline count. It is checked on every swipe as it arrives, so it has nothing pending at `EOS`. A late swipe is placed by `event_time`, so it counts toward the right window.

**Late swipes and history length (bug found in round 20261205T034000Z).** The first version trimmed each merchant's set to the baseline period (3 h 5 min before the newest swipe). A swipe that arrived 2.5 to 3 simulated hours late then found its 5-minute window mostly intact but its own baseline period already trimmed away, so a busy pharmacy (about 20 cards per 5 minutes all day) looked quiet: baseline 0.1 to 3.4 instead of about 17. That gave 3 false positives (F1 0.986). Keeping 12 hours of history fixed it: replaying that round's captured stream through the fixed code gave 107 burst alerts, none at that merchant.

**Partitioning.** `swipes` has one partition and one consumer, so every merchant's swipes reach the same detector; no second topic keyed by `merchant_id` is needed. With more partitions keyed by `card_id`, this would need a second topic keyed by `merchant_id`, or the shared Redis state used here.

**Data check (practice round 20261205T032000Z).** Burst merchants peaked at 32 to 70 distinct cards in 5 minutes, with baselines of 1.5 or less per window (ratios above 20). The busiest normal merchants peaked at up to 35 cards with baselines of 9 to 15 (ratios of 2 to 3). Venue crowds peaked at 54 to 70 cards, from 27 minutes before to 12 minutes after `event_start`. The thresholds (20 cards, 5×, ±60 minutes) sit in wide gaps on each side.

## Decisions Made

| # | Question | Decision |
|---|---|---|
| 1 | Pattern 3: how to handle a cash-out that arrives before its probes | hold it in Redis and decide on stream time (`P3_HOLD_MS` = 20 min), and at `EOS`; a probe arriving after that re-queues the cash-out (`cashouts:{card_id}`) |
| 2 | Pattern 3: exclude card-testing cards | yes: skip if 5+ tiny swipes surround the cash-out |
| 3 | Pattern 3: share tiny-swipe history with pattern 2 | yes, `tiny:{card_id}` |
| 4 | Pattern 4: window and baseline | 5-minute distinct cards vs. the previous 3 hours' swipe rate |
| 5 | Pattern 4: thresholds | 20 distinct cards and 5× baseline |
| 6 | Pattern 4: venue exclusion | ±60 minutes around each `event_start`, venue swipes only |
| 7 | Pattern 4: partitioning | single partition and consumer; no second topic |

## Results

| Round | Pattern 3 F1 | Pattern 4 F1 | Notes |
|---|---|---|---|
| 20261205T030000Z | 1.0 (107/107, 0 FP) | 1.0 (107/107, 0 FP) | patterns 1 and 2 also 1.0; submit 7.1 s after EOS |
| 20261205T032000Z | 1.0 (107/107, 0 FP) | 1.0 (107/107, 0 FP) | patterns 1 and 2 also 1.0; submit 9.4 s after EOS |
| 20261205T034000Z | 1.0 (107/107, 0 FP) | 0.986 (107/107, 3 FP) | late-swipe baseline bug (above); fixed after this round |
| 20261205T040000Z | 1.0 (107/107, 0 FP) | 0.995 (107/107, 1 FP) | still the old code (rebuilt before the fix); replay with the fix: 107 alerts, FP merchant gone |
| 20261205T042000Z | 1.0 (107/107, 0 FP) | 1.0 (107/107, 0 FP) | first run with the fix; all four patterns 1.0; submit 10.2 s after EOS |
| 20261205T044000Z | 1.0 (107/107, 0 FP) | 1.0 (107/107, 0 FP) | all four patterns 1.0; submit 5.3 s after EOS |
| 20261205T050000Z | 1.0 (107/107, 0 FP) | 1.0 (107/107, 0 FP) | all four patterns 1.0; submit 7.8 s after EOS |
| 20261205T052000Z | 1.0 (107/107, 0 FP) | 1.0 (107/107, 0 FP) | all four patterns 1.0; submit 5.2 s after EOS |
| 20261205T054000Z | 0.995 (106/107, 0 FP) | 1.0 (107/107, 0 FP) | probe 66 sim-min late (above); fixed after this round; replay with the fix: 107/107 |
| 20261205T060000Z | 1.0 (107/107, 0 FP) | 1.0 (107/107, 0 FP) | all four patterns 1.0 (built before the pattern 3 fix); submit 4.4 s after EOS |
| 20261205T062000Z | 1.0 (107/107, 0 FP) | 1.0 (107/107, 0 FP) | first run with both fixes; all four patterns 1.0; submit 3.8 s after EOS |
| 20261205T064000Z | 1.0 (107/107, 0 FP) | 1.0 (107/107, 0 FP) | all four patterns 1.0; submit 0.4 s after EOS |
| 20261205T070000Z | 1.0 (107/107, 0 FP) | 1.0 (107/107, 0 FP) | all four patterns 1.0; submit 1.9 s after EOS |
| 20261205T072000Z | 1.0 (107/107, 0 FP) | 1.0 (107/107, 0 FP) | all four patterns 1.0; submit 9.5 s after EOS |
| 20261205T074000Z | 1.0 (107/107, 0 FP) | 1.0 (107/107, 0 FP) | all four patterns 1.0; submit 2.5 s after EOS |
| 20261205T080000Z | 1.0 (107/107, 0 FP) | 1.0 (107/107, 0 FP) | all four patterns 1.0; submit 9.9 s after EOS |
| 20261205T082000Z | 1.0 (107/107, 0 FP) | 1.0 (107/107, 0 FP) | all four patterns 1.0; submit 5.7 s after EOS |
| 20261205T084000Z | 1.0 (107/107, 0 FP) | 1.0 (107/107, 0 FP) | pattern 1 0.915 (20 FP): the NVIDIA API returned HTTP 429 on 20 of 90 note parses, so those travel notes were never stored; pattern 2 1.0 |
| 20261205T090000Z | 1.0 (107/107, 0 FP) | 1.0 (107/107, 0 FP) | pattern 1 0.915 (20 FP), HTTP 429 on 29 of 90 note parses; pattern 2 1.0; submit 9.1 s after EOS |
| 20261205T092000Z | 1.0 (107/107, 0 FP) | 1.0 (107/107, 0 FP) | pattern 1 0.956 (10 FP), HTTP 429 on 29 of 90 note parses; pattern 2 1.0; submit 8.8 s after EOS |
| 20261205T094000Z | 1.0 (107/107, 0 FP) | 1.0 (107/107, 0 FP) | pattern 1 0.907 (22 FP), HTTP 429 on 23 of 90 note parses; pattern 2 1.0; submit 5.9 s after EOS |
| 20261205T142000Z | 1.0 (107/107, 0 FP) | 1.0 (107/107, 0 FP) | first run with the regex note fallback (`BUILD-NOTES-LLM.md`): HTTP 429 on 27 of 90 notes, all 27 parsed by regex; all four patterns 1.0 |
