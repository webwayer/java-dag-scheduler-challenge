# Design: Async DAG Job Scheduler

## Overview

| Class | Role |
|---|---|
| `GraphValidator` | Checks the input before anything runs: nulls, duplicate ids, unknown dependencies, cycles. |
| `DagJobScheduler` | Owns one fixed thread pool of `parallelism` threads, shared by all executions. Remembers unfinished executions for `close()`. |
| `DagExecution` | One `execute(...)` call: per-job state (`Node`), readiness counters, cancellation, result map. |

```
execute(jobs) ──► GraphValidator.validate(jobs)   (throws synchronously)
              ──► new DagExecution(jobs)          (one Node per job, with a counter of unfinished deps)
              ──► start(): submit jobs that have no dependencies
pool thread:  run job ──► lock { record status; on success decrement children's counters,
                                  submit children that reached 0; on failure mark everything below SKIPPED }
                      ──► if every job is final: complete the future (outside the lock)
```

## Key decisions

### 1. Only ready jobs go to the pool
A job is submitted to the pool **only after all of its dependencies have succeeded**. Every job
has a counter of dependencies that have not succeeded yet (Kahn's algorithm, run while the jobs
execute). When the counter reaches 0, the job is submitted.

So pool threads never wait for other jobs:
- `parallelism` is a hard limit: a job holds one thread, and the pool has exactly `parallelism` threads;
- no thread-starvation deadlock. Compare the naive "each job waits on its dependencies inside a
  pool thread": with a small pool, every thread can end up waiting for a job stuck in the queue.

### 2. One shared fixed thread pool
`Executors.newFixedThreadPool(parallelism)`, shared by all executions, so the limit is global as
the spec requires. Ready jobs from all executions wait in one FIFO queue.

### 3. One lock per execution
All job state (`status`, `value`, `error`, counters, `runner` thread) is read and changed only
under one lock per `DagExecution`. I chose this over chaining `CompletableFuture`s
(`allOf(deps).thenRunAsync(...)`) because cancel, skip and start can race. With one lock every
transition is atomic and easy to reason about.

Never done under the lock: `Job.run()`, and completing the `completion()` future. Callbacks
attached to a future run on the thread that completes it, and running user code under our lock
risks deadlocks.

Submitting to the pool *is* done under the lock. That is safe: with an unbounded queue,
`execute()` only enqueues and never blocks or calls our code.

```
PENDING ──► RUNNING ──► SUCCEEDED | FAILED | CANCELLED
PENDING ──► CANCELLED        (cancel() before it started)
PENDING ──► SKIPPED          (a dependency, direct or not, did not succeed)
```
Invariant: a job can be RUNNING only if all of its dependencies are SUCCEEDED, which is final.
So when a job fails, everything below it is still PENDING and can safely become SKIPPED.

### 4. Validation is synchronous
`execute` throws **before anything runs**:
- `NullPointerException`: `jobs == null`;
- `IllegalArgumentException`: null job, null/blank id, null `dependsOn()`, duplicate id,
  dependency on an id that is not in the same `execute` call, or a cycle (including a
  self-dependency). The message lists the jobs that are on a cycle or depend on one;
- `IllegalStateException`: the scheduler is closed.

Cycle detection (Kahn's algorithm, O(jobs + edges)) and SKIPPED propagation use loops, not
recursion, so a 100 000-job chain works (covered by tests).

## Rules I had to decide on (ambiguities)

| Question | Decision | Why |
|---|---|---|
| Empty job collection | Valid. `completion()` is already completed with an empty map. | Nothing to do is not an error. |
| Dependencies across executions | Not supported. An unknown id is an `IllegalArgumentException`. | Each execution is an independent graph. |
| Job returns `null` | `SUCCEEDED` with `value = null`; `resultOf` returns `null`. | `null` is a valid result. |
| Job throws `Error` (not `Exception`) | `FAILED`, error recorded. | Otherwise the job would stay RUNNING forever and `completion()` would never complete. |
| `value` / `error` fields | `value` only for SUCCEEDED, `error` only for FAILED; otherwise `null`. | Simple and unambiguous. |
| Jobs below a failed or cancelled job | `SKIPPED`, all the way down. | Matches the example: SKIPPED means "never ran because of something upstream". |
| `cancel(id)` on a PENDING job | `CANCELLED` immediately; everything below becomes `SKIPPED`; returns `true`. Also works if the job already waits in the pool's queue: the pool thread sees it is no longer PENDING and does not run it. | |
| `cancel(id)` on a RUNNING job | `isCancelled()` becomes true and the job's thread is **interrupted**; returns `true`. The status stays `RUNNING` until `run()` returns, then becomes `CANCELLED`, whatever it returned or threw. The value is discarded; an `InterruptedException` is not reported as an error. | Java cannot safely kill a thread, so cancellation is cooperative. Reporting RUNNING until the code really stops is honest: the thread is still busy and still counts against `parallelism`. |
| `cancel(id)` on a finished job, or a second cancel | No effect, returns `false`. | `true` means "this call changed something". |
| `cancel` / `status` with an unknown id | `IllegalArgumentException`. | Same rule as `resultOf`; a typo should not silently return false. |
| `cancelAll()` | Every unfinished job becomes `CANCELLED` (not SKIPPED); running jobs are interrupted. | Every job was cancelled directly. |
| When does `completion()` complete? | When **every** job is in a final status. A cancelled running job becomes final only after `run()` returns, so completion also means "no code of this execution is still running". | Results are final and nothing runs in the background after completion. Trade-off: a job that ignores cancellation delays completion. |
| Can a caller break `completion()`? | No. Each call returns `completion.copy()`, so `complete()` or `cancel()` by a caller only affects their copy. Cancelling that future does **not** cancel jobs; use `cancelAll()`. | A `CompletableFuture` can be completed by anyone who holds it. |
| `resultOf(id)` for a job that is not a direct dependency (indirect, itself, unknown) | `IllegalArgumentException` (spec). If the job lets it escape, the job is `FAILED`. | |
| `close()` | Rejects new `execute` calls (`IllegalStateException`), calls `cancelAll()` on every unfinished execution, shuts the pool down and **waits** until running jobs return. Only the first call cancels and shuts down; a second (or concurrent) call does nothing else but also waits for the pool to terminate. If the waiting thread is interrupted, it calls `shutdownNow()`, stops waiting and keeps the interrupt flag. Called from one of the scheduler's own pool threads (a job, or a completion callback running there) it throws `IllegalStateException` and changes nothing, because waiting for the pool from inside it would deadlock. | `AutoCloseable` with try-with-resources must not leak threads. |
| `parallelism < 1` | `IllegalArgumentException`. | |
| Order of the result map | Input order, read-only. | Deterministic output. |
| A job's `id()` / `dependsOn()` change between calls | Not supported; jobs are expected to return the same values every time. | Keeps the code simple. |

## Concurrency details worth knowing

1. **Interrupting the right thread.** `cancel()` interrupts `node.runner` *under the lock* and only
   while `runner != null`. The pool thread clears `runner` under the same lock right after `run()`
   returns, so we never interrupt a thread that has moved on to another job.
2. **An interrupt left over for the next job.** There is a short window: `run()` has returned but the
   pool thread has not taken the lock yet. A `cancel()` in this window still interrupts the
   thread. So the pool thread calls `Thread.interrupted()` afterwards, which clears the flag before
   the next job runs on that thread.
3. **Visibility.** `isCancelled()` reads a `volatile` flag without the lock. `resultOf` reads the
   dependency's value under the lock.
4. **close() cannot lose jobs.** The pool is shut down only after `cancelAll()` has run on every
   unfinished execution. After that, no job can become ready, so nothing is ever submitted to a
   shut-down pool.

## Testing

`mvn test` runs 45 tests. None of them is random or depends on timing:
- `GraphValidatorTest`: every validation rule, the cycle message, a 100k-job chain.
- `DagJobSchedulerTest`: the spec example (success and failure), diamond graphs, passing results,
  `resultOf` rules, parallelism, status changes, every cancellation case, `cancelAll`,
  independent executions, `close()`, protection of the completion future.
  - Most tests compare the status of *every* job in one `assertEquals(Map.of(...), statuses(results))`,
    so a job the test forgot about cannot end in a wrong status unnoticed.
  - `Hold` is the body of a job that reports it started and waits until the test releases it.
    A `Hold` that is never released ends only through the interrupt from `cancel()`.
  - A max-concurrency counter across 4 executions proves that exactly `parallelism` jobs run at
    once: the first wave of jobs waits for each other, which only works if they really run in
    parallel, and the limit is global.
- `ScenarioTest`: 6 fixed scenarios (independent jobs, chains, layered diamonds, a merging tree,
  fan-out/fan-in, many roots), each with several executions sharing one pool and fixed failing
  jobs. Each run must end with **exactly** the statuses the rules predict, and while the jobs run
  it checks that dependency order and the global limit hold, that `resultOf` returns the right
  values, and that SKIPPED jobs never ran. The expected statuses follow from the graph and the
  failing jobs alone, so the outcome cannot depend on timing. Cancellation is left out on purpose:
  with cancels the outcome depends on how far the pool got, and each cancellation rule has its
  own test in `DagJobSchedulerTest`.

Ordering comes from latches and thread states, never from sleeps. Every test, and the `@AfterEach`
that closes the schedulers, has a generous timeout, so a deadlock fails the build instead of
hanging it. The trade-off: random interleavings of `cancel()` with finishing jobs are not
explored; each cancellation case is covered by a dedicated test instead.

Mutation checks (each breaks one rule in the main code; the tests must fail, not hang):
- `cancel()` does not interrupt the running thread: the interrupt test, `cancelAll` and `close()` tests fail on their timeouts.
- only the first `close()` waits for the pool: the "second concurrent close" test fails.
- SKIPPED reaches only direct children: the failure tests and `ScenarioTest` fail on their timeouts.
- a job starts after its *first* successful dependency: the example-graph test and `ScenarioTest` fail.

## Not done (would do with more time)

- **Fairness between executions.** Jobs run in the order they became ready, so one execution with
  10 000 ready jobs delays a small one. Fix: a ready queue per execution and round-robin dispatch.
- **Timeout per job**: a `ScheduledExecutorService` that calls `cancel(id)` after the deadline.
- **Retries** with backoff for FAILED jobs.
- **Fail fast**: cancel the whole execution on the first failure.
- **Observability**: status-change listeners, timings in `JobResult`, metrics.
- **Reason for SKIPPED** in `JobResult.error`, for example which job's failure caused the skip.
- **`close(timeout)`** that stops waiting for jobs that ignore cancellation.
- Virtual threads (JDK 21) with a `Semaphore(parallelism)` instead of a fixed pool. Not chosen
  because the spec targets Java 17.
