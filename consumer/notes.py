"""
Note parser: reads cardholder_note messages from the swipes topic and asks an LLM whether each note
explains travel (who, which city, which dates). Results go to Redis for the impossible-travel detector.

- Runs as a thread inside the consumer container, with its own Kafka consumer group ("note-parser").
- Calls NVIDIA's OpenAI-compatible chat endpoint with httpx (request shape from ds3022
  09_llm/nvidia-endpoint.py), model nvidia/nemotron-3.5-super-vl-120b-a12b, temperature 0,
  reasoning ("thinking") turned off so the reply is just the JSON.
- One call per note, never per swipe. Calls are spaced MIN_CALL_GAP seconds apart (limit: 40/min).
- A malformed reply or failed call is retried once. If the LLM still has no answer, or is rate
  limited (HTTP 429), the note goes to a regex fallback (regex_parse) that knows the note
  templates and a small table of cities; a note it cannot read is skipped.
- Every note and its parsed result is appended to logs/notes-<timestamp>.jsonl.

Redis keys written:
  note_pending:{card_id}   set while this card's note is being parsed (detector holds alerts)
  notes:{card_id}          list of JSON travel notes: {"note_id", "city", "start", "end"}
  geo:{card_id}            the note's city is added as member "note:{note_id}", so the detector
                           can GEODIST it against the card's swipes
"""

import json
import os
import re
import time
from datetime import date, datetime, timedelta

import httpx
import redis
from quixstreams import Application


KAFKA_BROKER = os.environ["KAFKA_BROKER"]
REDIS_HOST = os.environ["REDIS_HOST"]
REDIS_PORT = int(os.environ["REDIS_PORT"])
NVIDIA_API_KEY = os.environ.get("NVIDIA_API_KEY", "")  # never log this

LLM_URL = "https://integrate.api.nvidia.com/v1/chat/completions"
LLM_MODEL = "nvidia/nemotron-3.5-super-vl-120b-a12b"  # README models (llama-3.3 etc.) are retired
TOPIC_NAME = "swipes"
MIN_CALL_GAP = 1.5      # real seconds between LLM calls (40/min limit = 1 per 1.5 s)
LLM_TRIES = 2           # first try + one retry
PENDING_TTL = 60        # real seconds; backstop so a crash can't leave a card "pending" forever
KEY_TTL = 30 * 60       # real seconds, same as the detector's keys

NOTES_LOG = f"logs/notes-{datetime.now().strftime('%Y%m%d-%H%M%S')}.jsonl"

SYSTEM_PROMPT = (
    "You read short notes that credit card holders send to their bank. "
    "Decide whether the note says the card will be used in a specific city on specific dates "
    "(by the cardholder or by someone else, such as a spouse, child or business partner). "
    "Reply with one JSON object and nothing else."
)

USER_PROMPT = """The note was posted at {event_time} UTC. That day is a {weekday}, {date}.
Resolve relative dates ("today", "through Sunday", "next week") from that day. Dates without a
year are in {year}.

Note: "{text}"

Reply with exactly this JSON shape:
{{"is_travel": true or false, "city": "City name" or null, "lat": number or null, "lon": number or null,
  "start": "YYYY-MM-DD" or null, "end": "YYYY-MM-DD" or null}}

lat/lon are the approximate coordinates of the city. If the note gives only one date, use it for
both start and end. If the note is not about the card being used in another city, set is_travel to
false and everything else to null."""


# ---------- Regex fallback ----------
# Used when the LLM is rate limited or fails. Cities: the ones seen in practice-round notes.
CITIES = {
    "Boston": (42.3601, -71.0589), "Chicago": (41.8781, -87.6298), "Denver": (39.7392, -104.9903),
    "Houston": (29.7604, -95.3698), "London": (51.5074, -0.1278), "Los Angeles": (34.0522, -118.2437),
    "Mexico City": (19.4326, -99.1332), "Miami": (25.7617, -80.1918), "Montreal": (45.5017, -73.5673),
    "New York": (40.7128, -74.0060), "Phoenix": (33.4484, -112.0740), "Seattle": (47.6062, -122.3321),
}
MONTHS = {m: i + 1 for i, m in enumerate(
    ["Jan", "Feb", "Mar", "Apr", "May", "Jun", "Jul", "Aug", "Sep", "Oct", "Nov", "Dec"])}
WEEKDAYS = ["Monday", "Tuesday", "Wednesday", "Thursday", "Friday", "Saturday", "Sunday"]
MON = r"(Jan|Feb|Mar|Apr|May|Jun|Jul|Aug|Sep|Oct|Nov|Dec)[a-z]*"  # "Sep" or "September"
DAY_NAME = r"(Monday|Tuesday|Wednesday|Thursday|Friday|Saturday|Sunday)"


def next_weekday(today, name):
    """The next date (after today) that falls on the named weekday."""
    ahead = (WEEKDAYS.index(name) - today.weekday()) % 7
    return today + timedelta(days=ahead or 7)


def next_day_of_month(today, day):
    """The first date on or after today whose day of the month is `day` ("until the 31st")."""
    d = today
    for _ in range(62):
        if d.day == day:
            return d
        d += timedelta(days=1)
    raise ValueError("no such day of month")


def month_day(today, month, day):
    """A date with no year: this year, or next year if that is more than 2 months ago (a December note
    about "Jan 9" means next January)."""
    d = date(today.year, month, day)
    return d.replace(year=d.year + 1) if d < today - timedelta(days=60) else d


def note_dates(text, today):
    """Find the travel dates in a note. Returns (start, end) dates, or raises ValueError."""
    if m := re.search(r"(\d{1,2})/(\d{1,2})-(\d{1,2})/(\d{1,2})", text):           # 10/11-10/17
        a, b, c, d = map(int, m.groups())
        return month_day(today, a, b), month_day(today, c, d)
    if m := re.search(rf"from {MON} (\d{{1,2}}) to {MON} (\d{{1,2}})", text):    # from Aug 24 to Aug 27
        return month_day(today, MONTHS[m[1]], int(m[2])), month_day(today, MONTHS[m[3]], int(m[4]))
    if m := re.search(rf"through {MON} (\d{{1,2}})", text):                         # through Jun 4
        return today, month_day(today, MONTHS[m[1]], int(m[2]))
    if m := re.search(rf"starting {MON} (\d{{1,2}})", text):                        # starting September 9
        d = month_day(today, MONTHS[m[1]], int(m[2]))
        return d, d
    if m := re.search(r"until the (\d{1,2})(st|nd|rd|th)", text):                  # until the 31st
        return today, next_day_of_month(today, int(m[1]))
    if m := re.search(rf"(?:through|back) {DAY_NAME}", text):                      # through/back Sunday
        return today, next_weekday(today, m[1])
    if m := re.search(r"in about (\d+) weeks?", text):                              # in about 3 weeks
        d = today + timedelta(weeks=int(m[1]))
        return d, d
    raise ValueError("no dates found")


def regex_parse(note):
    """Read a note without the LLM. Returns the same dict as NoteParser.validate, or raises ValueError."""
    text = note["text"]
    city = next((c for c in CITIES if re.search(rf"\b{c}\b", text)), None)
    if city is None:
        return {"is_travel": False}  # every travel note seen so far names a city in CITIES
    start, end = note_dates(text, datetime.fromisoformat(note["event_time"]).date())
    if end < start:  # e.g. from Dec 28 to Jan 3
        end = end.replace(year=end.year + 1)
    lat, lon = CITIES[city]
    return {"is_travel": True, "city": city, "lat": lat, "lon": lon,
            "start": start.isoformat(), "end": end.isoformat()}


class NoteParser:
    def __init__(self, log):
        self.log = log
        self.r = redis.Redis(host=REDIS_HOST, port=REDIS_PORT, decode_responses=True)
        self.client = httpx.Client()  # one session for the whole run
        self.client.headers["Authorization"] = f"Bearer {NVIDIA_API_KEY}"
        self.last_call = 0.0

    # ---------- LLM ----------

    def ask_llm(self, note):
        """One chat completion call. Returns the reply text, or raises on HTTP errors."""
        wait = MIN_CALL_GAP - (time.time() - self.last_call)
        if wait > 0:
            time.sleep(wait)
        day = datetime.fromisoformat(note["event_time"])
        prompt = USER_PROMPT.format(event_time=note["event_time"], weekday=day.strftime("%A"),
                                    date=day.strftime("%Y-%m-%d"), year=day.year, text=note["text"])
        body = {
            "model": LLM_MODEL,
            "messages": [{"role": "system", "content": SYSTEM_PROMPT},
                         {"role": "user", "content": prompt}],
            "temperature": 0,
            "max_tokens": 512,
            # NVIDIA-specific: no reasoning tokens. With reasoning on, the token budget can run out
            # before the answer and the reply's content comes back empty.
            "chat_template_kwargs": {"enable_thinking": False},
        }
        self.last_call = time.time()
        r = self.client.post(LLM_URL, json=body, timeout=30)
        r.raise_for_status()
        return r.json()["choices"][0]["message"]["content"] or ""

    @staticmethod
    def validate(reply_text):
        """Pull the JSON object out of the reply and check its fields. Returns a dict or raises ValueError."""
        match = re.search(r"\{.*\}", reply_text, re.DOTALL)  # tolerate text or ``` fences around the JSON
        if not match:
            raise ValueError("no JSON object in reply")
        parsed = json.loads(match.group(0))
        if not isinstance(parsed.get("is_travel"), bool):
            raise ValueError("is_travel missing or not a boolean")
        if not parsed["is_travel"]:
            return {"is_travel": False}

        city, lat, lon = parsed.get("city"), parsed.get("lat"), parsed.get("lon")
        if not isinstance(city, str) or not city:
            raise ValueError("city missing")
        if not isinstance(lat, (int, float)) or not -90 <= lat <= 90:
            raise ValueError("bad lat")
        if not isinstance(lon, (int, float)) or not -180 <= lon <= 180:
            raise ValueError("bad lon")
        start = datetime.strptime(parsed.get("start") or "", "%Y-%m-%d").date()
        end = datetime.strptime(parsed.get("end") or parsed["start"], "%Y-%m-%d").date()
        if end < start:
            start, end = end, start
        return {"is_travel": True, "city": city, "lat": float(lat), "lon": float(lon),
                "start": start.isoformat(), "end": end.isoformat()}

    def parse(self, note):
        """
        Ask the LLM, retrying once on a failed call or malformed reply. If it is rate limited (429)
        or still has no answer, use the regex fallback. Returns (result, error, source).

        A 429 goes straight to the fallback, with no wait and retry: the detector holds this card's
        suspects for only a few seconds while the note is pending.
        """
        error = None
        for _ in range(LLM_TRIES):
            try:
                return self.validate(self.ask_llm(note)), None, LLM_MODEL
            except httpx.HTTPStatusError as e:
                error = f"HTTP {e.response.status_code}"
                if e.response.status_code == 429:
                    break
            except (httpx.HTTPError, ValueError, KeyError, json.JSONDecodeError) as e:
                error = repr(e)
        try:
            return regex_parse(note), None, f"regex (LLM: {error})"
        except (ValueError, KeyError) as e:
            return None, f"{error}; regex: {e!r}", "none"

    # ---------- Redis ----------

    def store(self, note, result):
        """Save a travel note for the detector: dates in notes:{card}, city position in geo:{card}."""
        card = note["card_id"]
        entry = {"note_id": note["note_id"], "city": result["city"],
                 "start": result["start"], "end": result["end"]}
        pipe = self.r.pipeline(transaction=False)
        pipe.rpush(f"notes:{card}", json.dumps(entry))
        pipe.expire(f"notes:{card}", KEY_TTL)
        pipe.geoadd(f"geo:{card}", [result["lon"], result["lat"], f"note:{note['note_id']}"])
        pipe.expire(f"geo:{card}", KEY_TTL)
        pipe.execute()

    # ---------- Per note ----------

    def handle(self, note):
        """Parse one note while its card is marked pending, store the result, and log it."""
        card = note["card_id"]
        self.r.set(f"note_pending:{card}", 1, ex=PENDING_TTL)
        started = time.time()
        try:
            result, error, source = self.parse(note)
            if result and result["is_travel"]:
                self.store(note, result)
        finally:
            self.r.delete(f"note_pending:{card}")

        record = {"note_id": note.get("note_id"), "card_id": card, "event_time": note.get("event_time"),
                  "text": note.get("text"), "model": source, "secs": round(time.time() - started, 2),
                  "result": result, "error": error}
        with open(NOTES_LOG, "a") as f:
            f.write(json.dumps(record) + "\n")
        if source != LLM_MODEL:
            self.log(f"NOTE {note.get('note_id')} card={card} parsed by {source}")
        if error:
            self.log(f"NOTE {note.get('note_id')} card={card} skipped: {error}")
        elif result["is_travel"]:
            self.log(f"NOTE {note.get('note_id')} card={card} travel city={result['city']} "
                     f"{result['start']}..{result['end']}")
        else:
            self.log(f"NOTE {note.get('note_id')} card={card} not travel")

    # ---------- Kafka loop ----------

    def run(self):
        """Consume the swipes topic forever, handling only cardholder notes."""
        if not NVIDIA_API_KEY:
            self.log("NVIDIA_API_KEY not set: note parser disabled, shared cards will not be excused")
            return
        app = Application(
            broker_address=KAFKA_BROKER,
            consumer_group="note-parser",
            auto_offset_reset="earliest",
        )
        self.log(f"note parser consuming {TOPIC_NAME}, model {LLM_MODEL}, log {NOTES_LOG}")
        with app.get_consumer() as consumer:
            consumer.subscribe([TOPIC_NAME])
            while True:
                msg = consumer.poll(0.5)
                if msg is None:
                    continue
                if msg.error() is not None:
                    raise Exception(msg.error())
                raw = msg.value()
                # Cheap byte check first: about 90 of ~200,000 messages are notes
                if b"cardholder_note" in raw:
                    try:
                        note = json.loads(raw)
                    except json.JSONDecodeError:
                        note = None
                    if note and note.get("type") == "cardholder_note":
                        self.handle(note)
                consumer.store_offsets(msg)
