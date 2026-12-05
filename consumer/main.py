"""
Consumer: reads swipes from Kafka and detects all four fraud patterns:
  1. impossible travel (consecutive in-person swipes faster than 900 km/h)
  2. card testing (5+ swipes under $2.00 on one card within any 10 simulated minutes)
  3. test then cash-out (1-2 tiny probes, then a $500+ electronics/gift-card purchase within 15 min)
  4. merchant burst (many distinct cards at one merchant in 5 min, far above its baseline)

Each suspected case is logged and written to the fraud-alerts topic. At EOS an EOS marker is written
to fraud-alerts after the last alert. The alert sender (alerts.py) runs as a thread in this process,
reads fraud-alerts with its own consumer group, POSTs alerts to the grader, and then POSTs /submit.
The note parser (notes.py) runs as another thread and uses an LLM to read cardholder notes, so
shared cards (a second user in another city) are not alerted on.
A running count is logged every REPORT_EVERY seconds.

Poll loop adapted from ds3022 06_kafka/bluesky/bluesky-consumer.py; Redis TTLs from 07_redis/basics.py;
distances from Redis GEO commands (07_redis/geosearch.py).
Messages are handled in small batches so each batch needs only a few Redis round trips (pipelines).

Redis keys:
  seen:{txn_id}      dedup marker, SET NX, expires after DEDUP_TTL real seconds
  travel:{card_id}   sorted set of in-person swipes, score = event_time (ms), member = txn_id
  geo:{card_id}      GEO set of the same swipes (member = txn_id), used for GEODIST; the note
                     parser also adds note cities here (member = note:{note_id})
  notes:{card_id}    travel notes parsed by the LLM (notes.py): city and dates
  note_pending:{id}  set while a card's note is being parsed; that card's suspects are held
  tiny:{card_id}     sorted set of tiny swipes (amount < $2.00, online or in person),
                     score = event_time (ms), member = txn_id (patterns 2 and 3)
  cashouts:{card_id} sorted set of the card's cash-outs (same members), so a very late probe can
                     re-queue its cash-out (pattern 3)
  cashout_pending    sorted set of cash-out purchases waiting for late probes, score = event_time,
                     member = JSON {card_id, txn_id, ms} (pattern 3)
  merch:{merchant_id}  sorted set of the merchant's swipes, score = event_time,
                     member = card_id|txn_id (pattern 4)
  alerts:{pattern}:{card_id}  sorted set of this card's alert times (ms) for one pattern; a new
                     alert within that pattern's suppression span of an earlier one is the same
                     incident and is not sent
"""

import json
import math
import os
import threading
import time
import traceback
from datetime import datetime, timezone

import redis
from quixstreams import Application
from quixstreams.models import TopicConfig

from notes import NoteParser
from alerts import AlertSender


KAFKA_BROKER = os.environ["KAFKA_BROKER"]  # set in docker-compose.yml, e.g. redpanda:9092
REDIS_HOST = os.environ["REDIS_HOST"]
REDIS_PORT = int(os.environ["REDIS_PORT"])

TOPIC_NAME = "swipes"
ALERTS_TOPIC = "fraud-alerts"
ALERTS_RETENTION_MS = 1 * 60 * 60 * 1000  # 1 hour, same as swipes
HISTORY_MS = 12 * 60 * 60 * 1000  # keep 12 simulated hours of in-person and tiny swipes per card
SUPPRESS_MS = 2 * 60 * 60 * 1000  # one travel alert per card per 2 simulated hours (one incident)
TINY_AMOUNT = 2.00                # pattern 2: a swipe under this amount is a probe
CT_WINDOW_MS = 10 * 60 * 1000     # pattern 2: first-to-5th tiny swipe span, inclusive (<=)
CT_MIN_SWIPES = 5                 # pattern 2: tiny swipes needed in one window
CT_SUPPRESS_MS = 30 * 60 * 1000   # one card-testing alert per card per 30 simulated minutes
CASHOUT_AMOUNT = 500.00           # pattern 3: a purchase this large ...
CASHOUT_CATEGORIES = {"electronics", "gift_card"}  # ... in one of these categories is a cash-out
P3_WINDOW_MS = 15 * 60 * 1000     # pattern 3: cash-out within this long after the last probe
P3_MAX_PROBES = 2                 # pattern 3: 1 or 2 probes; more looks like card testing instead
P3_HOLD_MS = 20 * 60 * 1000       # pattern 3: wait this much stream time for late probes, then decide
P3_SUPPRESS_MS = 30 * 60 * 1000   # one cash-out alert per card per 30 simulated minutes
MB_WINDOW_MS = 5 * 60 * 1000      # pattern 4: short sliding window for distinct cards
MB_BASE_MS = 3 * 60 * 60 * 1000   # pattern 4: baseline period before the short window
MB_MIN_CARDS = 20                 # pattern 4: distinct cards needed in the short window ...
MB_RATIO = 5                      # ... and this many times the merchant's baseline per window
MB_VENUE_MS = 60 * 60 * 1000      # pattern 4: ignore venue swipes this close to an event_start
MB_SUPPRESS_MS = 60 * 60 * 1000   # one burst alert per merchant per simulated hour
SUPPRESS = {"impossible_travel": SUPPRESS_MS, "card_testing": CT_SUPPRESS_MS,
            "test_then_cashout": P3_SUPPRESS_MS, "merchant_burst": MB_SUPPRESS_MS}
DEDUP_TTL = 10 * 60               # real seconds; duplicates arrive within 5 simulated seconds
KEY_TTL = 30 * 60                 # real seconds; backstop for every per-card/merchant key (a round is ~19 min)
MAX_SPEED_KMH = 900
NOTE_RADIUS_KM = 100              # a swipe this close to a note's city matches the note
HOLD_SECS = 10                    # real seconds to hold a suspect while its card's note is parsed
BATCH_SIZE = 500                  # max messages per batch
BATCH_WAIT = 0.5                  # max real seconds to fill a batch
REPORT_EVERY = 10                 # real seconds between metrics log lines

# Running totals, written by the main thread and read by the reporter thread
# suspected, suppressed and alerts_written are counted per pattern
stats = {"messages": 0, "swipes": 0, "in_person": 0, "tiny": 0, "duplicates": 0, "excused": 0,
         "cashout_pending": 0,
         "suspected": {p: 0 for p in SUPPRESS},
         "suppressed": {p: 0 for p in SUPPRESS},
         "alerts_written": {p: 0 for p in SUPPRESS}}
# round_id is set from BOS and every alert carries it; clock_ms is the latest event_time seen
# (the stream clock); venue_events maps a venue's merchant_id to its event_start times (ms)
round_state = {"round_id": None, "clock_ms": 0, "venue_events": {}}
held_suspects = []                # suspects waiting (<= HOLD_SECS) for a note to finish parsing


# One log file per run, e.g. logs/consumer-20261204-142000.log (./logs on the host, see docker-compose.yml)
os.makedirs("logs", exist_ok=True)
LOG_FILE = f"logs/consumer-{datetime.now().strftime('%Y%m%d-%H%M%S')}.log"
log_lock = threading.Lock()


def log(msg):
    """Print a timestamped line to stdout (docker compose logs) and append it to LOG_FILE."""
    line = f"{datetime.now().strftime('%H:%M:%S')} [consumer] {msg}"
    with log_lock:
        print(line, flush=True)
        with open(LOG_FILE, "a") as f:
            f.write(line + "\n")


def reporter():
    """Log running totals every REPORT_EVERY seconds."""
    while True:
        time.sleep(REPORT_EVERY)
        sus, sup, written = stats["suspected"], stats["suppressed"], stats["alerts_written"]
        log(f"messages={stats['messages']} swipes={stats['swipes']} in_person={stats['in_person']} "
            f"tiny={stats['tiny']} duplicates={stats['duplicates']} "
            f"travel_suspected={sus['impossible_travel']} travel_suppressed={sup['impossible_travel']} "
            f"excused={stats['excused']} held={len(held_suspects)} "
            f"ct_suspected={sus['card_testing']} ct_suppressed={sup['card_testing']} "
            f"cashout_pending={stats['cashout_pending']} "
            f"alerts_written={sum(written.values())} (travel={written['impossible_travel']} "
            f"card_testing={written['card_testing']} cashout={written['test_then_cashout']} "
            f"burst={written['merchant_burst']})")


# ---------- Helpers ----------

def to_ms(event_time):
    """Convert an ISO event_time like '2030-01-08T09:14:01.077Z' to epoch milliseconds."""
    return int(datetime.fromisoformat(event_time).timestamp() * 1000)


def to_iso(ms):
    """Convert epoch milliseconds back to the stream's format, e.g. '2030-01-08T09:14:01.077Z'."""
    return datetime.fromtimestamp(ms / 1000, tz=timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.%f")[:-3] + "Z"


def nearest(candidates, swipe, before):
    """
    Pick the neighbor immediately before (or after) swipe in the card's history.
    Order is (event_time, txn_id), the same order Redis uses, so ties are handled consistently.
    """
    me = (swipe["ms"], swipe["txn_id"])
    if before:
        older = [c for c in candidates if c < me]
        return max(older, default=None)
    newer = [c for c in candidates if c > me]
    return min(newer, default=None)


# ---------- Detection ----------

def drop_duplicates(r, swipes):
    """Return only swipes whose txn_id has not been seen before (pipeline 1)."""
    pipe = r.pipeline(transaction=False)
    for s in swipes:
        pipe.set(f"seen:{s['txn_id']}", 1, nx=True, ex=DEDUP_TTL)
    results = pipe.execute()
    new = [s for s, ok in zip(swipes, results) if ok]
    stats["duplicates"] += len(swipes) - len(new)
    return new


def store_and_find_pairs(r, swipes):
    """
    Add each swipe to its card's time-ordered history and GEO set, trim old history, and find
    the swipes just before and after it by event time (pipeline 2). A late swipe can land between
    two stored swipes, so both pairs are returned.
    Returns a list of (card_id, earlier, later), where earlier/later are (ms, txn_id).
    """
    pipe = r.pipeline(transaction=False)
    for s in swipes:
        travel, geo = f"travel:{s['card_id']}", f"geo:{s['card_id']}"
        pipe.zadd(travel, {s["txn_id"]: s["ms"]})
        pipe.zremrangebyscore(travel, "-inf", s["ms"] - HISTORY_MS)
        pipe.expire(travel, KEY_TTL)
        pipe.geoadd(geo, [s["lon"], s["lat"], s["txn_id"]])
        pipe.expire(geo, KEY_TTL)
    for s in swipes:
        travel = f"travel:{s['card_id']}"
        # 3 on each side so a tie on event_time can't hide the true neighbour
        pipe.zrevrangebyscore(travel, s["ms"], "-inf", start=0, num=3, withscores=True)
        pipe.zrangebyscore(travel, s["ms"], "+inf", start=0, num=3, withscores=True)
    lookups = pipe.execute()[5 * len(swipes):]

    pairs = set()
    for i, s in enumerate(swipes):
        raw = lookups[2 * i] + lookups[2 * i + 1]
        candidates = [(int(score), txn_id) for txn_id, score in raw]
        me = (s["ms"], s["txn_id"])
        prev = nearest(candidates, s, before=True)
        nxt = nearest(candidates, s, before=False)
        if prev:
            pairs.add((s["card_id"], prev, me))
        if nxt:
            pairs.add((s["card_id"], me, nxt))
    return list(pairs)


def find_suspects(r, pairs):
    """
    Measure each pair with GEODIST (pipeline 3) and keep the impossible ones:
    speed > MAX_SPEED_KMH, or no time between swipes but some distance.
    The later swipe of a fast pair is the one reported.
    """
    if not pairs:
        return []
    pipe = r.pipeline(transaction=False)
    for card_id, earlier, later in pairs:
        pipe.geodist(f"geo:{card_id}", earlier[1], later[1], unit="km")
    suspects = []
    for (card_id, earlier, later), km in zip(pairs, pipe.execute()):
        if km is None:  # a member expired from the GEO set
            continue
        hours = (later[0] - earlier[0]) / 3_600_000
        if hours == 0:
            speed = math.inf if km > 0 else 0
        else:
            speed = km / hours
        if speed > MAX_SPEED_KMH:
            speed_txt = "inf" if speed == math.inf else f"{speed:,.0f}"
            suspects.append({"card_id": card_id, "txn_id": later[1], "ms": later[0],
                             "txn_ids": [later[1]], "detail": f"speed={speed_txt} km/h",
                             "earlier_txn": earlier[1], "earlier_ms": earlier[0]})
    return suspects


def first_burst(window, me):
    """
    Find the earliest run of CT_MIN_SWIPES tiny swipes, spanning <= CT_WINDOW_MS, that includes me.
    window is the card's tiny swipes as sorted (ms, txn_id) pairs; me is the new swipe's pair.
    Returns (the 5th swipe, txn_ids of every tiny swipe in that 10-minute window), or None.
    """
    if me not in window:
        return None
    k = window.index(me)
    n = CT_MIN_SWIPES
    # Every run of n consecutive swipes that contains index k starts between k-(n-1) and k
    for i in range(max(0, k - (n - 1)), k + 1):
        if i + n - 1 >= len(window):
            break
        start = window[i][0]
        if window[i + n - 1][0] - start <= CT_WINDOW_MS:
            txn_ids = [t for ms, t in window[i:] if ms - start <= CT_WINDOW_MS]
            return window[i + n - 1], txn_ids
    return None


def find_card_tests(r, tiny):
    """
    Pattern 2. Add each tiny swipe to its card's time-ordered tiny:{card_id} set, trim old history,
    and fetch the card's tiny swipes within CT_WINDOW_MS on either side (one pipeline).
    Looking both ways means a late probe can complete a burst that is before, around, or after it.
    The alert time is the 5th tiny swipe of the burst.
    """
    pipe = r.pipeline(transaction=False)
    for s in tiny:
        key = f"tiny:{s['card_id']}"
        pipe.zadd(key, {s["txn_id"]: s["ms"]})
        pipe.zremrangebyscore(key, "-inf", s["ms"] - HISTORY_MS)
        pipe.expire(key, KEY_TTL)
    for s in tiny:
        pipe.zrangebyscore(f"tiny:{s['card_id']}", s["ms"] - CT_WINDOW_MS, s["ms"] + CT_WINDOW_MS,
                           withscores=True)
    lookups = pipe.execute()[3 * len(tiny):]

    suspects = []
    for s, raw in zip(tiny, lookups):
        window = sorted((int(score), txn_id) for txn_id, score in raw)
        burst = first_burst(window, (s["ms"], s["txn_id"]))
        if burst:
            (fifth_ms, fifth_txn), txn_ids = burst
            suspects.append({"card_id": s["card_id"], "txn_id": fifth_txn, "ms": fifth_ms,
                             "txn_ids": txn_ids, "detail": f"tiny_swipes={len(txn_ids)} in 10 min"})
    return suspects


def is_cashout(s):
    """Pattern 3: a large electronics or gift-card purchase."""
    return s.get("amount", 0) >= CASHOUT_AMOUNT and s.get("category") in CASHOUT_CATEGORIES


def queue_cashouts(r, cashouts):
    """
    Pattern 3. A cash-out can arrive before its probes, so it is not decided on arrival: it waits
    in the cashout_pending sorted set (score = event_time) until the stream clock is P3_HOLD_MS past it.
    It is also kept in cashouts:{card_id}, so a probe that arrives after that can re-queue it
    (see requeue_cashouts).
    """
    pipe = r.pipeline(transaction=False)
    for s in cashouts:
        member = json.dumps({"card_id": s["card_id"], "txn_id": s["txn_id"], "ms": s["ms"]})
        pipe.zadd("cashout_pending", {member: s["ms"]})
        key = f"cashouts:{s['card_id']}"
        pipe.zadd(key, {member: s["ms"]})
        pipe.zremrangebyscore(key, "-inf", s["ms"] - HISTORY_MS)
        pipe.expire(key, KEY_TTL)
    pipe.expire("cashout_pending", KEY_TTL)
    pipe.execute()


def requeue_cashouts(r, tiny):
    """
    Pattern 3. A probe can arrive more than P3_HOLD_MS late, after its cash-out was already decided
    without it. For each new tiny swipe, put any cash-out on the same card in the P3_WINDOW_MS after
    it back into cashout_pending; decide_cashouts then decides it again right away with the probe.
    Re-adding an undecided cash-out changes nothing, and suppression stops a second alert.
    """
    pipe = r.pipeline(transaction=False)
    for s in tiny:
        pipe.zrangebyscore(f"cashouts:{s['card_id']}", f"({s['ms']}", s["ms"] + P3_WINDOW_MS,
                           withscores=True)
    found = [hit for hits in pipe.execute() for hit in hits]
    if found:
        r.zadd("cashout_pending", {member: score for member, score in found})


def decide_cashouts(r, final=False):
    """
    Pattern 3. Decide every pending cash-out that is old enough (or all of them at EOS, final=True).
    A cash-out is a suspect if 1 or 2 tiny swipes on its card come before it, within P3_WINDOW_MS,
    and the card does not have a card-testing burst (CT_MIN_SWIPES or more tiny swipes) around it.
    Tiny swipes come from pattern 2's tiny:{card_id} history.
    """
    cutoff = "+inf" if final else round_state["clock_ms"] - P3_HOLD_MS
    due = r.zrangebyscore("cashout_pending", "-inf", cutoff)
    if not due:
        stats["cashout_pending"] = r.zcard("cashout_pending")
        return []
    items = [json.loads(d) for d in due]
    pipe = r.pipeline(transaction=False)
    for c in items:
        # The probes window plus room on each side to spot a card-testing burst
        pipe.zrangebyscore(f"tiny:{c['card_id']}", c["ms"] - P3_WINDOW_MS - CT_WINDOW_MS,
                           c["ms"] + CT_WINDOW_MS, withscores=True)
    pipe.zrem("cashout_pending", *due)
    pipe.zcard("cashout_pending")
    results = pipe.execute()
    stats["cashout_pending"] = results[-1]

    suspects = []
    for c, raw in zip(items, results[:len(items)]):
        tiny_ms = sorted(int(score) for _, score in raw)
        probes = [t for t in tiny_ms if c["ms"] - P3_WINDOW_MS <= t < c["ms"]]
        if 1 <= len(probes) <= P3_MAX_PROBES and len(tiny_ms) < CT_MIN_SWIPES:
            suspects.append({"card_id": c["card_id"], "txn_id": c["txn_id"], "ms": c["ms"],
                             "txn_ids": [c["txn_id"]],
                             "detail": f"probes={len(probes)} gap_min={(c['ms'] - probes[-1]) / 60000:.1f}"})
    return suspects


def near_venue_event(s):
    """Pattern 4: True for a venue swipe within MB_VENUE_MS of one of that venue's scheduled events."""
    if s.get("category") != "venue":
        return False
    starts = round_state["venue_events"].get(s["merchant_id"], [])
    return any(abs(s["ms"] - start) <= MB_VENUE_MS for start in starts)


def find_bursts(r, swipes):
    """
    Pattern 4. Add every swipe to its merchant's merch:{merchant_id} sorted set (member card|txn,
    score = event_time), trim it to HISTORY_MS, and for each swipe fetch the short window
    ending at it plus the number of swipes in the baseline period before that window (one pipeline).
    A swipe is a suspect if the window has MB_MIN_CARDS distinct cards and MB_RATIO times the
    merchant's baseline rate per window. Venue crowds around scheduled events are skipped.
    History is kept for HISTORY_MS, not just the baseline period: a swipe that arrives hours late
    needs its own baseline period, and trimming to 3 hours would have deleted it, making a busy
    merchant look quiet.
    """
    pipe = r.pipeline(transaction=False)
    for s in swipes:
        key = f"merch:{s['merchant_id']}"
        pipe.zadd(key, {f"{s['card_id']}|{s['txn_id']}": s["ms"]})
        pipe.zremrangebyscore(key, "-inf", s["ms"] - HISTORY_MS)
        pipe.expire(key, KEY_TTL)
    for s in swipes:
        key = f"merch:{s['merchant_id']}"
        pipe.zrangebyscore(key, s["ms"] - MB_WINDOW_MS, s["ms"])
        pipe.zcount(key, s["ms"] - MB_WINDOW_MS - MB_BASE_MS, f"({s['ms'] - MB_WINDOW_MS}")
    lookups = pipe.execute()[3 * len(swipes):]

    windows_per_base = MB_BASE_MS / MB_WINDOW_MS
    suspects = []
    for i, s in enumerate(swipes):
        window, base_swipes = lookups[2 * i], lookups[2 * i + 1]
        cards = len({member.split("|")[0] for member in window})
        if cards < MB_MIN_CARDS:
            continue
        baseline = base_swipes / windows_per_base
        if cards >= MB_RATIO * max(baseline, 1) and not near_venue_event(s):
            suspects.append({"merchant_id": s["merchant_id"], "txn_id": s["txn_id"], "ms": s["ms"],
                             "txn_ids": [s["txn_id"]],
                             "detail": f"cards={cards} baseline_per_window={baseline:.1f}"})
    return suspects


def check_notes(r, suspects):
    """
    Decide which suspects a cardholder note explains (shared cards). Pipelines 4a and 4b.

    A suspect is excused if EITHER swipe of the fast pair is within NOTE_RADIUS_KM of a travel
    note's city and that swipe's date is within the note's dates. Either swipe, because the
    return leg (remote -> home) has its later swipe at home.
    While a card's note is still being parsed (note_pending), its suspects are held for up to
    HOLD_SECS real seconds, then decided with whatever notes exist.

    Returns (ready, excused, held): suspects to alert on, suspects explained by a note,
    and suspects to check again on the next batch.
    """
    if not suspects:
        return [], [], []
    pipe = r.pipeline(transaction=False)
    for s in suspects:
        pipe.lrange(f"notes:{s['card_id']}", 0, -1)
        pipe.exists(f"note_pending:{s['card_id']}")
    results = pipe.execute()

    now = time.time()
    ready, held, to_measure = [], [], []
    for i, s in enumerate(suspects):
        notes, pending = [json.loads(n) for n in results[2 * i]], results[2 * i + 1]
        s.setdefault("held_since", now)
        if pending and now - s["held_since"] < HOLD_SECS:
            held.append(s)
        elif not notes:
            ready.append(s)
        else:
            to_measure.append((s, notes))

    # Distance from each note's city to each swipe of the pair (the city is in geo:{card_id})
    pipe = r.pipeline(transaction=False)
    checks = []
    for s, notes in to_measure:
        for n in notes:
            for txn_id, ms in ((s["txn_id"], s["ms"]), (s["earlier_txn"], s["earlier_ms"])):
                pipe.geodist(f"geo:{s['card_id']}", f"note:{n['note_id']}", txn_id, unit="km")
                checks.append((s, n, to_iso(ms)[:10]))
    distances = pipe.execute() if checks else []

    explained = {}  # id(suspect) -> the note that explains it
    for (s, n, swipe_date), km in zip(checks, distances):
        if km is not None and km <= NOTE_RADIUS_KM and n["start"] <= swipe_date <= n["end"]:
            explained.setdefault(id(s), n)

    excused = []
    for s, _ in to_measure:
        if id(s) in explained:
            s["note"] = explained[id(s)]
            excused.append(s)
        else:
            ready.append(s)
    return ready, excused, held


def log_excused(excused):
    """Log suspects that a cardholder note explains; they are not alerted on."""
    for s in excused:
        stats["excused"] += 1
        n = s["note"]
        log(f"EXCUSED impossible_travel card={s['card_id']} txn={s['txn_id']} "
            f"event_time={to_iso(s['ms'])} note={n['note_id']} city={n['city']} {n['start']}..{n['end']}")


def decide(r, producer, suspects):
    """Check suspects (new ones plus any held ones) against notes, then alert on the rest."""
    suspects = held_suspects + suspects
    ready, excused, held = check_notes(r, suspects)
    held_suspects[:] = held
    log_excused(excused)
    report_new_suspects(r, producer, ready, "impossible_travel")


def write_alert(producer, alert, key):
    """Produce one alert (or the EOS marker) to fraud-alerts."""
    producer.produce(topic=ALERTS_TOPIC, key=key, value=json.dumps(alert))


def report_new_suspects(r, producer, suspects, pattern):
    """
    Send at most one alert per card (or merchant, for merchant_burst) per incident for one pattern:
    skip a suspect if it already has an alert for this pattern within SUPPRESS[pattern] (either
    side, since swipes arrive late). Pipelines 5 and 6.
    Each suspect has card_id (or merchant_id), txn_id and ms (the swipe the alert reports),
    txn_ids, and detail.
    """
    if not suspects:
        return
    id_field = "merchant_id" if pattern == "merchant_burst" else "card_id"
    suppress_ms = SUPPRESS[pattern]
    suspects.sort(key=lambda s: s["ms"])
    pipe = r.pipeline(transaction=False)
    for s in suspects:
        pipe.zcount(f"alerts:{pattern}:{s[id_field]}", s["ms"] - suppress_ms, s["ms"] + suppress_ms)
    counts = pipe.execute()

    accepted = {}  # card or merchant id -> alert times accepted in this batch
    pipe = r.pipeline(transaction=False)
    for s, count in zip(suspects, counts):
        stats["suspected"][pattern] += 1
        entity = s[id_field]
        in_batch = accepted.setdefault(entity, [])
        if count > 0 or any(abs(s["ms"] - t) <= suppress_ms for t in in_batch):
            stats["suppressed"][pattern] += 1
            continue
        in_batch.append(s["ms"])
        key = f"alerts:{pattern}:{entity}"
        pipe.zadd(key, {s["txn_id"]: s["ms"]})
        pipe.expire(key, KEY_TTL)

        event_time = to_iso(s["ms"])
        log(f"SUSPECTED {pattern} {id_field}={entity} txn={s['txn_id']} "
            f"event_time={event_time} {s['detail']}")
        alert = {"round_id": round_state["round_id"], "pattern": pattern,
                 id_field: entity, "txn_ids": s["txn_ids"], "event_time": event_time}
        write_alert(producer, alert, key=entity)
        stats["alerts_written"][pattern] += 1
    pipe.execute()
    producer.flush()  # deliver this batch's alerts now so the sender sees them promptly


def finish_round(r, producer, eos):
    """
    All swipes are processed: emit any final alerts, then write an EOS marker to fraud-alerts.
    The marker lands after every alert (one partition), so the sender knows detection is done.
    Pattern 1's only pending state is suspects held for a note still being parsed: wait for them
    (at most HOLD_SECS) and decide them first. Pattern 2 has no pending state: each tiny swipe is
    checked against its card's window as soon as it arrives, so every burst is already decided.
    Pattern 3's pending cash-outs are all decided now, since every late probe has arrived.
    Pattern 4 is checked on every swipe as it arrives, so it has no pending state either.
    """
    while held_suspects:
        time.sleep(1)
        decide(r, producer, [])
    report_new_suspects(r, producer, decide_cashouts(r, final=True), "test_then_cashout")
    marker = {"type": "EOS", "round_id": round_state["round_id"],
              "events_received": eos.get("events_received"), "total_events": eos.get("total_events")}
    write_alert(producer, marker, key=None)
    producer.flush()
    log(f"EOS: detection finished, alerts_written={stats['alerts_written']}, marker sent to {ALERTS_TOPIC}")


def process_batch(r, producer, messages):
    """Run one batch of decoded messages through the detectors for patterns 1-4."""
    swipes, eos = [], None
    for m in messages:
        mtype = m.get("type")
        if mtype == "BOS":
            round_state["round_id"] = m.get("round_id")
            round_state["venue_events"] = {}
            for e in m.get("venue_events") or []:
                round_state["venue_events"].setdefault(e["merchant_id"], []).append(to_ms(e["event_start"]))
            log(f"BOS round_id={m.get('round_id')} sim_date={m.get('sim_date')} "
                f"venue_events={len(m.get('venue_events') or [])}")
        elif mtype == "EOS":
            eos = m
            log(f"EOS total_events={m.get('total_events')} events_received={m.get('events_received')}")
        elif mtype == "swipe":
            stats["swipes"] += 1
            m["ms"] = to_ms(m["event_time"])
            round_state["clock_ms"] = max(round_state["clock_ms"], m["ms"])
            swipes.append(m)

    # Dedup every swipe (pattern 4 uses them all) before splitting them by detector
    if swipes:
        swipes = drop_duplicates(r, swipes)
    travel = [s for s in swipes if s.get("channel") == "in_person"]
    tiny = [s for s in swipes if s.get("amount", math.inf) < TINY_AMOUNT]
    cashouts = [s for s in swipes if is_cashout(s)]
    stats["in_person"] += len(travel)
    stats["tiny"] += len(tiny)

    if travel:
        decide(r, producer, find_suspects(r, store_and_find_pairs(r, travel)))
    elif held_suspects:
        decide(r, producer, [])  # no new swipes, but held suspects may be ready
    if tiny:  # also stores tiny:{card_id}, which pattern 3 reads below
        report_new_suspects(r, producer, find_card_tests(r, tiny), "card_testing")
        requeue_cashouts(r, tiny)
    if cashouts:
        queue_cashouts(r, cashouts)
    if swipes:
        report_new_suspects(r, producer, decide_cashouts(r), "test_then_cashout")
        report_new_suspects(r, producer, find_bursts(r, swipes), "merchant_burst")

    # EOS is handled last, after every swipe in this batch has been checked
    if eos:
        finish_round(r, producer, eos)


# ---------- Main loop ----------

def run_thread(name, target):
    """Run a helper thread (alert sender, note parser). If it crashes, stop the whole consumer."""
    try:
        target()
    except Exception:
        log(traceback.format_exc())
        log(f"FATAL: {name} crashed, exiting")
        os._exit(1)


def make_producer(app):
    """Define the fraud-alerts topic (created on first use) and return a producer."""
    app.topic(
        name=ALERTS_TOPIC,
        value_serializer="json",
        config=TopicConfig(
            num_partitions=1,
            replication_factor=1,  # single broker
            extra_config={"retention.ms": str(ALERTS_RETENTION_MS)},
        ),
    )
    return app.get_producer()


def run():
    r = redis.Redis(host=REDIS_HOST, port=REDIS_PORT, decode_responses=True)
    app = Application(
        broker_address=KAFKA_BROKER,
        consumer_group="fraud-detectors",
        auto_offset_reset="earliest",
    )
    producer = make_producer(app)
    threading.Thread(target=reporter, daemon=True).start()
    threading.Thread(target=run_thread, args=("alert sender", AlertSender(log).run), daemon=True).start()
    threading.Thread(target=run_thread, args=("note parser", NoteParser(log).run), daemon=True).start()
    log(f"consuming {TOPIC_NAME} from {KAFKA_BROKER}")

    with app.get_consumer() as consumer:
        consumer.subscribe([TOPIC_NAME])
        while True:
            # Collect up to BATCH_SIZE messages, or whatever arrives within BATCH_WAIT seconds
            batch, last_msg = [], None
            deadline = time.time() + BATCH_WAIT
            while len(batch) < BATCH_SIZE and time.time() < deadline:
                msg = consumer.poll(0.1)
                if msg is None:
                    continue
                if msg.error() is not None:
                    raise Exception(msg.error())
                try:
                    batch.append(json.loads(msg.value()))
                except json.JSONDecodeError:
                    log(f"skipping bad JSON at offset {msg.offset()}")
                last_msg = msg

            if not batch:
                if held_suspects:
                    decide(r, producer, [])  # stream is quiet; still release held suspects on time
                continue
            try:
                process_batch(r, producer, batch)
            except (redis.RedisError, KeyError, ValueError) as e:
                log(f"batch failed, skipping {len(batch)} messages: {e!r}")
                traceback.print_exc()
            stats["messages"] += len(batch)
            consumer.store_offsets(last_msg)  # commit once per batch, not per message


if __name__ == "__main__":
    run()
