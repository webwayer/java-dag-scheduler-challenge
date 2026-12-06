package com.example.scheduler.demo;

import com.example.scheduler.DagJobScheduler;
import com.example.scheduler.Execution;
import com.example.scheduler.Job;
import com.example.scheduler.JobContext;
import com.example.scheduler.JobResult;
import com.example.scheduler.JobScheduler;
import com.example.scheduler.JobStatus;
import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * How a user of the scheduler would use it. Run main() from the IDE, or:
 * <pre>
 *   mvn -q compile
 *   java -cp target/classes com.example.scheduler.demo.Demo
 * </pre>
 * Every log line shows the time since start and the thread that printed it.
 */
public final class Demo {

    private static final long START = System.currentTimeMillis();

    public static void main(String[] args) throws Exception {
        exampleFromTheTask();
        failingJob();
        cancellingARunningJob();
        invalidGraph();
    }

    /** The graph from the task, parallelism 2. */
    private static void exampleFromTheTask() throws Exception {
        title("1. Example from the task (parallelism = 2)");
        try (JobScheduler scheduler = new DagJobScheduler(2)) {
            List<Job> jobs = List.of(
                    new SimpleJob("fetch-a", Set.of(), ctx -> {
                        work("fetch-a", 300);
                        return "A";
                    }),
                    new SimpleJob("fetch-b", Set.of(), ctx -> {
                        work("fetch-b", 300);
                        return "B";
                    }),
                    new SimpleJob("merge", Set.of("fetch-a", "fetch-b"), ctx -> {
                        log("merge: started, both fetches are done");
                        return ctx.resultOf("fetch-a") + "+" + ctx.resultOf("fetch-b"); // results of dependencies
                    }),
                    new SimpleJob("publish", Set.of("merge"), ctx -> {
                        log("publish: started, merge gave " + ctx.resultOf("merge"));
                        return "published " + ctx.resultOf("merge");
                    }),
                    new SimpleJob("lint", Set.of(), ctx -> {
                        work("lint", 300);
                        return "no warnings";
                    }));

            Execution execution = scheduler.execute(jobs); // returns immediately
            log("execute() returned; merge is " + execution.status("merge"));

            Map<String, JobResult> results = execution.completion().get(); // wait for the end
            printResults(results);
        }
    }

    /** fetch-b fails: merge and publish are SKIPPED, the other jobs still run. */
    private static void failingJob() throws Exception {
        title("2. fetch-b fails");
        try (JobScheduler scheduler = new DagJobScheduler(2)) {
            List<Job> jobs = List.of(
                    new SimpleJob("fetch-a", Set.of(), ctx -> {
                        work("fetch-a", 200);
                        return "A";
                    }),
                    new SimpleJob("fetch-b", Set.of(), ctx -> {
                        throw new IllegalStateException("server is down");
                    }),
                    new SimpleJob("merge", Set.of("fetch-a", "fetch-b"), ctx -> "never runs"),
                    new SimpleJob("publish", Set.of("merge"), ctx -> "never runs"),
                    new SimpleJob("lint", Set.of(), ctx -> {
                        work("lint", 200);
                        return "no warnings";
                    }));

            printResults(scheduler.execute(jobs).completion().get());
        }
    }

    /** A long job is cancelled while it runs; the job that depends on it is SKIPPED. */
    private static void cancellingARunningJob() throws Exception {
        title("3. Cancelling a running job");
        try (JobScheduler scheduler = new DagJobScheduler(2)) {
            List<Job> jobs = List.of(
                    new SimpleJob("long-report", Set.of(), ctx -> {
                        for (int step = 1; step <= 100; step++) {
                            if (ctx.isCancelled()) {    // a polite job checks this regularly...
                                log("long-report: isCancelled() is true, stopping at step " + step);
                                return null;
                            }
                            try {
                                Thread.sleep(50);       // ...and cancel() also interrupts waiting
                            } catch (InterruptedException e) {
                                log("long-report: woken up by cancel() at step " + step + ", cleaning up");
                                Thread.sleep(100);      // cleanup takes a moment; status stays RUNNING
                                log("long-report: done cleaning up");
                                return null;
                            }
                        }
                        return "report";
                    }),
                    new SimpleJob("send-report", Set.of("long-report"), ctx -> "sent"));

            Execution execution = scheduler.execute(jobs);
            Thread.sleep(300); // let long-report work for a while

            boolean cancelled = execution.cancel("long-report");
            log("cancel() returned " + cancelled + "; status right now: " + execution.status("long-report"));

            printResults(execution.completion().get());
        }
    }

    /** A cycle is rejected by execute() itself, before any job runs. */
    private static void invalidGraph() {
        title("4. Invalid graph");
        try (JobScheduler scheduler = new DagJobScheduler(2)) {
            List<Job> jobs = List.of(
                    new SimpleJob("a", Set.of("b"), ctx -> null),
                    new SimpleJob("b", Set.of("a"), ctx -> null));
            scheduler.execute(jobs);
        } catch (IllegalArgumentException e) {
            log("execute() threw: " + e.getMessage());
        }
    }

    // ------------------------------------------------------------------ helpers

    /** The part of a job the user writes: what it does with its context. */
    interface Work {
        Object run(JobContext ctx) throws Exception;
    }

    /** The simplest possible Job: an id, its dependencies and the work to do. */
    record SimpleJob(String id, Set<String> dependsOn, Work work) implements Job {
        @Override
        public Object run(JobContext ctx) throws Exception {
            return work.run(ctx);
        }
    }

    /** Pretends to do some work for the given time. */
    private static void work(String jobId, long millis) throws InterruptedException {
        log(jobId + ": started");
        Thread.sleep(millis);
        log(jobId + ": finished");
    }

    private static void printResults(Map<String, JobResult> results) {
        log("all jobs finished:");
        for (JobResult result : results.values()) {
            String details = "";
            if (result.status() == JobStatus.SUCCEEDED) {
                details = "value: " + result.value();
            } else if (result.status() == JobStatus.FAILED) {
                details = "error: " + result.error().getMessage();
            }
            System.out.printf("        %-12s %-10s %s%n", result.jobId(), result.status(), details);
        }
    }

    private static void log(String message) {
        long ms = System.currentTimeMillis() - START;
        System.out.printf("%6d ms  %-16s %s%n", ms, "[" + Thread.currentThread().getName() + "]", message);
    }

    private static void title(String text) {
        System.out.println();
        System.out.println("=== " + text + " ===");
    }
}
