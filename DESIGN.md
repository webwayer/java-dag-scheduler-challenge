# Design: Async DAG Job Scheduler

## Overview

| Class | Role |
|---|---|
| `JobGraph` | Validates the input once and builds an immutable snapshot (ids, dependencies, reverse edges). |
| `DagJobScheduler` | Owns one fixed thread pool of `parallelism` threads, shared by all executions. Tracks live executions for `close()`. |
| `DagExecution` | State machine for one `execute(...)` call: per-job status, readiness counters, cancellation, result map. |

```
execute(jobs) ──► JobGraph.of(jobs)        (validate, throws synchronously)
              ──► new DagExecution(graph)  (nodes with remainingDependencies counters)
              ──► start(): submit all jobs with 0 dependencies
worker:  run job ──► lock { record result; decrement dependents' counters; collect ready ones }
                 ──► submit ready jobs ──► if all jobs are terminal: complete the future
```

## Key decisions

### 1. Only ready jobs go to the pool
A job is submitted to the executor **only after all of its dependencies have succeeded**.
Pool threads never block waiting for other jobs, so:
- `parallelism` is a hard cap: one job, one thread, and the pool has exactly `parallelism` threads;
- no thread-starvation deadlock. Compare the naive "each job waits on its dependencies'
  futures inside a pool thread": with a small pool, every thread can end up waiting.

Readiness is tracked with a `remainingDependencies` counter per job, which is Kahn's
algorithm run at runtime. On success a job decrements its dependents' counters, and a dependent
that hits 0 is submitted.

### 2. One shared `ThreadPoolExecutor` for all executions
`new ThreadPoolExecutor(p, p, ..., new LinkedBlockingQueue<>())`. Several `execute` calls share it,
so the limit is global, as the spec requires. Ready jobs from different executions queue up in FIFO
order of becoming ready.

### 3. One lock per execution, explicit state machine
All mutable job state (`status`, `value`, `error`, counters, `runner` thread) is guarded by a
single private monitor per `DagExecution`. I chose this over chaining `CompletableFuture`s
(`allOf(deps).thenRunAsync(...)`) because cancel, skip and start can race. With one monitor every
transition is atomic and easy to reason about. The critical sections are tiny (no user code runs
in them), so contention is negligible.

Never done under the lock:
- `Job.run()`;
- submitting to the executor;
- completing the `completion()` future. Dependent stages like `thenApply` run synchronously on the
  completing thread, and running user callbacks under our lock risks deadlocks.

Different executions use different locks and do not contend with each other.

```
PENDING ──► RUNNING ──► SUCCEEDED | FAILED | CANCELLED
PENDING ──► CANCELLED        (cancel() before it started)
PENDING ──► SKIPPED          (a transitive dependency did not succeed)
```
Invariant: a job can be RUNNING only if all of its dependencies are SUCCEEDED, which is final.
So when a job fails, every transitive dependent is still PENDING and can safely become SKIPPED.

### 4. Validation is synchronous and complete
`execute` throws **before anything runs**:
- `NullPointerException`: `jobs == null`;
- `IllegalArgumentException`: null job, null/blank id, null `dependsOn()`, duplicate id,
  dependency on an id that is not in the same `execute` call, or a cycle (including a
  self-dependency). The cycle message shows one concrete cycle, e.g. `a -> b -> c -> a`;
- `IllegalStateException`: scheduler is closed.

`id()` and `dependsOn()` are read **once** and copied, so a job that returns a different set later
cannot change a validated graph. Cycle detection and SKIPPED propagation are iterative, so a
100 000-job chain works without `StackOverflowError` (covered by tests).

## Rules I had to decide on (ambiguities)

| Question | Decision | Why |
|---|---|---|
| Empty job collection | Valid. `completion()` is already completed with an empty map. | Nothing to do is not an error. |
| Dependencies across executions | Not supported. Unknown id means `IllegalArgumentException`. | Each execution is an independent graph. |
| Job returns `null` | `SUCCEEDED` with `value = null`; `resultOf` returns `null`. | `null` is a legitimate result. |
| Job throws `Error` (not `Exception`) | `FAILED`, error recorded. | Otherwise the job would stay RUNNING forever and `completion()` would never complete. |
| `value` / `error` fields | `value` only for SUCCEEDED, `error` only for FAILED; otherwise `null`. | Simple, unambiguous. |
| Status of dependents of a failed/cancelled job | `SKIPPED` (transitively). | Matches the example; SKIPPED means "never ran because of upstream". |
| `cancel(id)` on a PENDING job | Immediately `CANCELLED`; its transitive dependents become `SKIPPED`; returns `true`. Also works for a job already queued in the pool: the worker sees it is no longer PENDING and does not run it. | |
| `cancel(id)` on a RUNNING job | `isCancelled()` becomes true and the thread is **interrupted**; returns `true`. Status stays `RUNNING` until `run()` returns, then becomes `CANCELLED` **regardless of** the return value or exception. The value is discarded; an `InterruptedException` is not reported as an error. | Java cannot stop a thread safely, so cancellation is cooperative. Reporting RUNNING until the code actually stops is honest: the thread is still busy and still counts against `parallelism`. |
| `cancel(id)` on a finished job, or a repeated cancel | No effect, returns `false`. | `true` means "this call changed something". |
| `cancel` / `status` with an unknown id | `IllegalArgumentException`. | Same contract as `resultOf`; a typo should not silently return false. |
| `cancelAll()` | Every unfinished job becomes `CANCELLED` (not SKIPPED); running jobs are interrupted. | Every job was cancelled directly. Two passes (PENDING first, then RUNNING) make the outcome independent of iteration order. |
| When does `completion()` complete? | When **every** job is terminal. Because a cancelled running job becomes terminal only after `run()` returns, completion also means "no user code of this execution is still running". | Results are final and nothing runs in the background after completion. Trade-off: a job that ignores cancellation delays completion. |
| Can a caller break `completion()`? | No. Each call returns `completion.copy()`, so `complete()`/`cancel()` by a caller affects only their copy. Cancelling that future does **not** cancel jobs; use `cancelAll()`. | `CompletableFuture` is writable by anyone who holds it. |
| `resultOf(id)` for a non-direct dependency (transitive, self, unknown) | `IllegalArgumentException` (spec). If the job lets it escape, the job is `FAILED`. | |
| `close()` | Rejects new `execute` calls (`IllegalStateException`), runs `cancelAll()` on every live execution, shuts the pool down and **waits** until running jobs return. Idempotent. If interrupted while waiting, it escalates to `shutdownNow()`, keeps waiting and restores the interrupt flag (same policy as JDK 19+ `ExecutorService.close()`). | `AutoCloseable` + try-with-resources must not leak threads. Waiting means no job code runs after `close()` returns. |
| `parallelism < 1` | `IllegalArgumentException`. | |
| Result map order | Input order (`LinkedHashMap`), unmodifiable. | Deterministic output and logs. |
| API changes vs. the spec | None, except one additive helper `JobStatus.isTerminal()`. | Readability; doesn't change the contract. |

## Subtle concurrency points

1. **Interrupting the right thread.** `cancel()` interrupts `node.runner` *under the lock* and only
   while `runner != null`. The worker clears `runner` under the same lock right after `run()`
   returns, so we never interrupt a pool thread that has moved on to another job.
2. **Interrupt leaking into the next job.** There is a window: `run()` has returned but the worker
   has not taken the lock yet. A `cancel()` in this window still interrupts the thread. The worker
   therefore calls `Thread.interrupted()` after recording the result, so the flag cannot leak into
   the next job on that pool thread. (`ThreadPoolExecutor` also clears it between tasks; we don't
   rely on that.)
3. **Visibility.** `isCancelled()` reads a `volatile` flag without the lock. Dependency results are
   copied into the job's `JobContext` under the lock when the job starts, so `resultOf` needs no
   synchronization.
4. **Rejected submissions.** If a submission races with `close()` and is rejected, that job becomes
   `CANCELLED` (with SKIPPED propagation), so the execution still completes.

## Testing

`mvn test` runs 58 tests:
- `JobGraphTest`: every validation rule, the cycle message, a 100k-job chain, the snapshot of `dependsOn()`.
- `DagJobSchedulerTest`: the spec example (success and failure), diamond graphs, result passing,
  `resultOf` rules, parallelism. Parallelism is checked with a `CyclicBarrier`, which proves two jobs
  really run at once, and a max-concurrency counter across 4 executions, which proves the cap is
  global. Also status transitions, every cancellation case, `cancelAll`, isolation between
  executions, `close()`, and protection of the completion future.
- `RandomizedInvariantTest`: 20 fixed seeds, each with 3 concurrent executions of random DAGs,
  random failures and concurrent `cancel()` calls. Checks invariants: dependency order,
  global cap, SUCCEEDED ⇒ all dependencies succeeded, SKIPPED ⇒ some dependency did not and its body
  never ran.

Tests use latches and barriers instead of sleeps for ordering, and every wait has a timeout plus a
class-level `@Timeout`, so a deadlock fails the test instead of hanging the build. A mutation check
(starting a job after its *first* successful dependency) made 22 tests fail.

## Not done (would do with more time)

- **Fairness between executions.** Today it is FIFO by readiness, so one execution with 10 000
  ready jobs delays a small one. Fix: a per-execution ready queue plus round-robin dispatch, or
  priorities.
- **Timeouts per job** (`Job.timeout()`, implemented as cancel after deadline via a
  `ScheduledExecutorService`).
- **Retries** with backoff for FAILED jobs.
- **Option to "fail fast"**: cancel the whole execution on the first failure.
- **Observability**: listener callbacks (`onStatusChange`), timings in `JobResult`, metrics.
- **Reason for SKIPPED / CANCELLED** in `JobResult.error`, for example which dependency caused the skip.
- **`close(timeout)`** that gives up waiting for uncooperative jobs.
- Virtual threads (JDK 21) with a `Semaphore(parallelism)` instead of a fixed pool. Not chosen
  because the spec targets Java 17.
