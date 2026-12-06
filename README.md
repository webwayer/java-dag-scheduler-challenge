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

A runnable example covers the task's graph, a failing job, cancelling a running job, and an
invalid graph. Run `Demo.main()` from the IDE, or:

```bash
mvn -q compile && java -cp target/classes com.example.scheduler.demo.Demo
```

Code lives in `src/main/java/com/example/scheduler`:

- `DagJobScheduler`: entry point; owns the shared pool.
- `DagExecution`: one run of a graph (readiness counters, SKIPPED propagation, cancellation).
- `GraphValidator`: input checks (nulls, duplicates, unknown deps, cycles).

Design decisions, ambiguity resolutions and future work are in [DESIGN.md](DESIGN.md).
