# Consumer: Threads in Practice

The consumer is one Python process running four threads. Each thread does one job, and all four spend most of their time waiting on the network. That makes threads a good fit: under the GIL, a thread releases the interpreter while it waits on I/O, so the others keep running. For background on threads versus processes, see [`../threaded/README.md`](../threaded/README.md).

## The Four Threads

| Thread | Code | Job | Waits On |
|---|---|---|---|
| Main | `main.py`, `run()` | Polls the `swipes` topic, detects impossible travel with Redis pipelines, writes alerts to `fraud-alerts` | Kafka, Redis |
| Reporter | `main.py`, `reporter()` | Logs running totals every `REPORT_EVERY` seconds | `time.sleep` |
| Alert Sender | `alerts.py`, `AlertSender.run()` | Reads `fraud-alerts`, POSTs alerts to the grader, then POSTs `/submit` at EOS | Kafka, HTTP |
| Note Parser | `notes.py`, `NoteParser.run()` | Reads cardholder notes from `swipes`, asks an LLM which city and dates each note covers, writes the results to Redis | Kafka, HTTP to the LLM |

`run()` starts the three helper threads before it enters the poll loop:

```python
threading.Thread(target=reporter, daemon=True).start()
threading.Thread(target=run_thread, args=("alert sender", AlertSender(log).run), daemon=True).start()
threading.Thread(target=run_thread, args=("note parser", NoteParser(log).run), daemon=True).start()
```

## Why Threads Here

- **Slow calls don't block detection.** An LLM call can take seconds, and grader POSTs are retried on timeouts. If either one ran in the main loop, swipes would pile up in Kafka while it waited.
- **The work is I/O-bound.** None of the threads does heavy computation, so the GIL costs nothing. Separate processes would add startup cost and memory without making anything faster.
- **One container.** All four jobs share the consumer's environment, its log file, and its CPU and memory limits.

## How the Threads Communicate

The threads share a process, but they barely share memory. Most data moves between them through Kafka and Redis, the same way it would between separate processes.

| From | To | Channel |
|---|---|---|
| Main | Alert Sender | The `fraud-alerts` Kafka topic. The sender reads it with its own consumer group, and an EOS marker on the topic tells it that detection is finished. |
| Note Parser | Main | Redis keys. `notes:{card_id}` holds parsed notes, `geo:{card_id}` holds each note's city as a GEO member, and `note_pending:{card_id}` tells the detector to hold that card's suspects while its note is being parsed. |
| Main | Reporter | The `stats` dict, the only Python object the threads share. |

Passing data through Kafka and Redis keeps each thread self-contained. The alert sender and note parser could each become their own container later with no change to how they communicate.

## Shared State and Locks

- **`log_lock`** protects `log()`. Without it, two threads writing at the same moment could interleave their lines in stdout and in the log file.
- **`stats`** is written by the main thread and read by the reporter, with no lock. Under the GIL, each read sees a whole value, so the worst case is a report that's one batch out of date. Two threads *writing* to the same counter would need a lock, because `+=` is a read followed by a write and another thread can run in between.
- **`held_suspects`** and **`round_state`** are used only by the main thread.

## Failure Handling

The helper threads are daemon threads, so they don't keep the process alive once the main thread exits. A thread that crashes doesn't stop the process either, so the consumer could keep detecting fraud with no one sending the alerts. `run_thread()` prevents that: if the alert sender or note parser raises an exception, it logs the traceback and calls `os._exit(1)`, which stops the whole consumer so the failure is visible in `docker compose logs`.
