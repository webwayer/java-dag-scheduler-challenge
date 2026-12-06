# Async DAG Job Scheduler

In-memory scheduler that runs a DAG of jobs on a fixed, shared thread pool
(Java 17+, JDK only; JUnit 5 for tests).

```bash
mvn test
```

## Usage

```java
try (JobScheduler scheduler = new DagJobScheduler(2)) {
    Execution execution = scheduler.execute(List.of(fetchA, fetchB, merge, publish, lint));
    Map<String, JobResult> results = execution.completion().get();
}
```

Code lives in `src/main/java/com/example/scheduler`:

- `DagJobScheduler`: entry point; owns the shared pool.
- `DagExecution`: per-execution state machine (readiness, skip propagation, cancellation).
- `JobGraph`: validation (duplicates, unknown deps, cycles).

Design decisions, ambiguity resolutions and future work are in [DESIGN.md](DESIGN.md).
