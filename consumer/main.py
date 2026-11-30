"""
Consumer: reads swipes from Kafka and detects fraud pattern 1, impossible travel.

Each suspected case is logged and written to the fraud-alerts topic. At EOS an EOS marker is written
to fraud-alerts after the last alert. The alert sender (sender.py) runs as a thread in this process,
reads fraud-alerts with its own consumer group, POSTs alerts to the grader, and then POSTs /submit.
A running count is logged every REPORT_EVERY seconds.

Poll loop adapted from ds3022 06_kafka/bluesky/bluesky-consumer.py; Redis TTLs from 07_redis/basics.py;
distances from Redis GEO commands (07_redis/geosearch.py).
Messages are handled in small batches so each batch needs only a few Redis round trips (pipelines).

Redis keys:
  seen:{txn_id}      dedup marker, SET NX, expires after DEDUP_TTL real seconds
  travel:{card_id}   sorted set of in-person swipes, score = event_time (ms), member = txn_id
  geo:{card_id}      GEO set of the same swipes (member = txn_id), used for GEODIST
  alerts:{card_id}   sorted set of this card's alert times (ms); a new alert within
                     SUPPRESS_MS of an earlier one is the same incident and is not sent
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

from sender import AlertSender


KAFKA_BROKER = os.environ["KAFKA_BROKER"]  # set in docker-compose.yml, e.g. redpanda:9092
REDIS_HOST = os.environ["REDIS_HOST"]
REDIS_PORT = int(os.environ["REDIS_PORT"])

TOPIC_NAME = "swipes"
ALERTS_TOPIC = "fraud-alerts"
ALERTS_RETENTION_MS = 1 * 60 * 60 * 1000  # 1 hour, same as swipes
HISTORY_MS = 12 * 60 * 60 * 1000  # keep 12 simulated hours of in-person swipes per card
SUPPRESS_MS = 2 * 60 * 60 * 1000  # one alert per card per 2 simulated hours (one incident)
DEDUP_TTL = 10 * 60               # real seconds; duplicates arrive within 5 simulated seconds
KEY_TTL = 30 * 60                 # real seconds; backstop for travel:/geo:/alerts: keys (a round is ~19 min)
MAX_SPEED_KMH = 900
BATCH_SIZE = 500                  # max messages per batch
BATCH_WAIT = 0.5                  # max real seconds to fill a batch
REPORT_EVERY = 10                 # real seconds between metrics log lines

# Running totals, written by the main thread and read by the reporter thread
stats = {"messages": 0, "swipes": 0, "in_person": 0, "duplicates": 0,
         "suspected": 0, "suppressed": 0, "alerts_written": 0}
round_state = {"round_id": None}  # set from BOS; every alert carries it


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
        log(f"messages={stats['messages']} swipes={stats['swipes']} in_person={stats['in_person']} "
            f"duplicates={stats['duplicates']} suspected_travel={stats['suspected']} "
            f"suppressed={stats['suppressed']} alerts_written={stats['alerts_written']}")


# ---------- Helpers ----------

def to_ms(event_time):
    """Convert an ISO event_time like '2030-01-08T09:14:01.077Z' to epoch milliseconds."""
    return int(datetime.fromisoformat(event_time).timestamp() * 1000)


def to_iso(ms):
    """Convert epoch milliseconds back to the stream's format, e.g. '2030-01-08T09:14:01.077Z'."""
    return datetime.fromtimestamp(ms / 1000, tz=timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.%f")[:-3] + "Z"


def nearest(candidates, swipe, before):
    """
    Pick the neighbour immediately before (or after) swipe in the card's history.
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
            suspects.append({"card_id": card_id, "txn_id": later[1], "ms": later[0], "speed": speed})
    return suspects


def write_alert(producer, alert, key):
    """Produce one alert (or the EOS marker) to fraud-alerts."""
    producer.produce(topic=ALERTS_TOPIC, key=key, value=json.dumps(alert))


def report_new_suspects(r, producer, suspects):
    """
    Send at most one alert per card per incident: skip a suspect if the card already has an
    alert within SUPPRESS_MS (either side, since swipes arrive late). Pipelines 4 and 5.
    """
    if not suspects:
        return
    suspects.sort(key=lambda s: s["ms"])
    pipe = r.pipeline(transaction=False)
    for s in suspects:
        pipe.zcount(f"alerts:{s['card_id']}", s["ms"] - SUPPRESS_MS, s["ms"] + SUPPRESS_MS)
    counts = pipe.execute()

    accepted = {}  # card_id -> alert times accepted in this batch
    pipe = r.pipeline(transaction=False)
    for s, count in zip(suspects, counts):
        stats["suspected"] += 1
        in_batch = accepted.setdefault(s["card_id"], [])
        if count > 0 or any(abs(s["ms"] - t) < SUPPRESS_MS for t in in_batch):
            stats["suppressed"] += 1
            continue
        in_batch.append(s["ms"])
        key = f"alerts:{s['card_id']}"
        pipe.zadd(key, {s["txn_id"]: s["ms"]})
        pipe.expire(key, KEY_TTL)

        event_time = to_iso(s["ms"])
        speed_txt = "inf" if s["speed"] == math.inf else f"{s['speed']:,.0f}"
        log(f"SUSPECTED impossible_travel card={s['card_id']} txn={s['txn_id']} "
            f"event_time={event_time} speed={speed_txt} km/h")
        alert = {"round_id": round_state["round_id"], "pattern": "impossible_travel",
                 "card_id": s["card_id"], "txn_ids": [s["txn_id"]], "event_time": event_time}
        write_alert(producer, alert, key=s["card_id"])
        stats["alerts_written"] += 1
    pipe.execute()
    producer.flush()  # deliver this batch's alerts now so the sender sees them promptly


def finish_round(producer, eos):
    """
    All swipes are processed: emit any final alerts, then write an EOS marker to fraud-alerts.
    The marker lands after every alert (one partition), so the sender knows detection is done.
    Pattern 1 holds no pending state; later patterns flush their pending checks here.
    """
    marker = {"type": "EOS", "round_id": round_state["round_id"],
              "events_received": eos.get("events_received"), "total_events": eos.get("total_events")}
    write_alert(producer, marker, key=None)
    producer.flush()
    log(f"EOS: detection finished, alerts_written={stats['alerts_written']}, marker sent to {ALERTS_TOPIC}")


def process_batch(r, producer, messages):
    """Run one batch of decoded messages through the impossible-travel detector."""
    swipes, eos = [], None
    for m in messages:
        mtype = m.get("type")
        if mtype == "BOS":
            round_state["round_id"] = m.get("round_id")
            log(f"BOS round_id={m.get('round_id')} sim_date={m.get('sim_date')}")
        elif mtype == "EOS":
            eos = m
            log(f"EOS total_events={m.get('total_events')} events_received={m.get('events_received')}")
        elif mtype == "swipe":
            stats["swipes"] += 1
            if m.get("channel") == "in_person":
                m["ms"] = to_ms(m["event_time"])
                swipes.append(m)

    if swipes:
        swipes = drop_duplicates(r, swipes)
        stats["in_person"] += len(swipes)
    if swipes:
        suspects = find_suspects(r, store_and_find_pairs(r, swipes))
        report_new_suspects(r, producer, suspects)

    # EOS is handled last, after every swipe in this batch has been checked
    if eos:
        finish_round(producer, eos)


# ---------- Main loop ----------

def run_sender():
    """Run the alert sender. If it crashes, stop the whole consumer so the failure is visible."""
    try:
        AlertSender(log).run()
    except Exception:
        log(traceback.format_exc())
        log("FATAL: alert sender crashed, exiting")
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
    threading.Thread(target=run_sender, daemon=True).start()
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
