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

A minimal runnable example (two independent jobs and one that merges their results) is
`Demo.java` in the project root. Java runs it straight from source; it only needs the compiled
scheduler on the class path:

```bash
mvn -q compile && java -cp target/classes Demo.java
```

Code lives in `src/main/java/com/example/scheduler`:

- `DagJobScheduler`: entry point; owns the shared pool.
- `DagExecution`: one run of a graph (readiness counters, SKIPPED propagation, cancellation).
- `GraphValidator`: input checks (nulls, duplicates, unknown deps, cycles).

Design decisions, ambiguity resolutions and future work are in [DESIGN.md](DESIGN.md).
