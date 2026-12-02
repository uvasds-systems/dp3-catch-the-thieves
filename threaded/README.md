# Threads vs. Processes in Python

`main.py` runs two threads in one process. Both threads read and write the same `shared` dict, a `Lock` keeps their updates from overlapping, and an `Event` tells both of them when to stop.

```bash
python3 main.py
```

It runs for 30 seconds. You'll see the producer and the watcher each reading what the other one wrote.

## Key Concepts

- Isolation
- Shared state
- Blocking
- I/O-bound vs. CPU-bound
- Concurrency vs. parallelism
- The GIL
- Locks and race conditions

## The Core Difference

- A **process** is a running program. It has its own memory, its own Python interpreter, and its own copy of every variable. The operating system keeps processes apart from each other.
- A **thread** runs inside a process. Every thread in a process shares that process's memory, so a change one thread makes is visible to the others right away.

That's where the trade-off comes from. Shared memory makes threads cheap and lets them talk to each other easily, but they can also corrupt each other's data. Separate memory makes processes safe and isolated, but they cost more to start and have to send data to each other explicitly.

## The GIL

In standard Python, the **Global Interpreter Lock (GIL)** lets only one thread run Python bytecode at a time. Threads still take turns, and a thread *releases* the GIL while it waits on I/O: a network call, a disk read, `time.sleep()`, or a Kafka or Redis call.

- **I/O-bound work:** threads help. While one thread waits on the network, another one runs.
- **CPU-bound work:** threads don't help. Only one thread computes at a time, so four threads doing math take about as long as one. Use processes, which each have their own interpreter and their own GIL, so they really do run in parallel on separate cores.

Python 3.13 and later also ship an optional "free-threaded" build without the GIL. It isn't the default yet, and some libraries don't support it. Assume the GIL is there unless you've deliberately installed the free-threaded build.

## Pros and Cons

| Aspect | Threads | Processes |
|---|---|---|
| Memory | Shared; any thread can read or write the same objects | Separate; each process has its own copy |
| Communication | Direct, through shared variables | Explicit, through queues, pipes, sockets, files, or an external store (Kafka, Redis) |
| Startup Cost | Low (milliseconds or less) | Higher (a new interpreter, plus re-importing modules) |
| Memory Use | Low; one copy of everything | Higher; each process holds its own copy |
| CPU Parallelism | No, under the GIL | Yes, across cores |
| I/O Concurrency | Yes | Yes |
| Safety | Race conditions are possible; you need locks | Isolated; one process can't corrupt another's memory |
| Failure | A crash in one thread can take down the whole process | A crash in one process leaves the others running |
| Debugging | Harder; bugs depend on timing and can be hard to reproduce | Easier to reason about, but harder to trace across processes |

## When to Use Which

**Use threads when:**
- The work spends most of its time waiting: HTTP calls, WebSocket reads, database or Redis calls, file I/O.
- The tasks need to share state cheaply, like a cache, counters, or a flag.
- You want something lightweight running in the background, like a heartbeat, a watcher, or a timer.

**Use processes when:**
- The work is CPU-bound: number crunching, parsing large files, image processing, model inference in pure Python.
- You want isolation, so one task crashing or leaking memory can't affect the others.
- You want to use more than one CPU core.

**Use neither (`asyncio`) when:**
- You have many I/O-bound tasks, hundreds or thousands of connections, and the libraries you use support async. A single thread then switches between tasks whenever one of them is waiting, with no locks needed for most state.

## How This Maps to the Project

The DP3 stack uses **separate processes**, each running in its own container: the producer and the consumer(s). They share no memory. They communicate only through Kafka topics, and they keep shared state in Redis. That's the same isolation that processes give you, extended across containers and machines, and it's why each service can be restarted or scaled on its own.

Inside a single service, threads are reasonable for I/O side tasks, such as sending alerts over HTTP without blocking the main read loop. If you share any state between those threads, protect it with a `Lock`, the way `main.py` does.

## Standard Library Tools

| Need | Module |
|---|---|
| Threads | `threading`, or `concurrent.futures.ThreadPoolExecutor` |
| Processes | `multiprocessing`, or `concurrent.futures.ProcessPoolExecutor` |
| Async I/O | `asyncio` |
| Thread-safe Handoff | `queue.Queue` |
| Process-safe Handoff | `multiprocessing.Queue` |

`concurrent.futures` is usually the simplest place to start. `ThreadPoolExecutor` and `ProcessPoolExecutor` have the same interface, so you can switch between threads and processes by changing one line.
