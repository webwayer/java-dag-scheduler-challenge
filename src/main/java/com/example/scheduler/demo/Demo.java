package com.example.scheduler.demo;

import com.example.scheduler.DagJobScheduler;
import com.example.scheduler.Execution;
import com.example.scheduler.Job;
import com.example.scheduler.JobContext;
import com.example.scheduler.JobResult;
import com.example.scheduler.JobScheduler;
import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * One typical use of the scheduler: two independent jobs, then one job that combines them.
 * Run main() from the IDE, or:
 * <pre>
 *   mvn -q compile
 *   java -cp target/classes com.example.scheduler.demo.Demo
 * </pre>
 */
public final class Demo {

    public static void main(String[] args) throws Exception {
        // 1. Describe the jobs: an id, the ids it depends on, and what it does.
        List<Job> jobs = List.of(
                new SimpleJob("fetch-a", Set.of(), ctx -> "A"),
                new SimpleJob("fetch-b", Set.of(), ctx -> "B"),
                new SimpleJob("merge", Set.of("fetch-a", "fetch-b"),
                        ctx -> ctx.resultOf("fetch-a") + "+" + ctx.resultOf("fetch-b")));

        // 2. Create a scheduler; try-with-resources closes it and its threads at the end.
        try (JobScheduler scheduler = new DagJobScheduler(2)) {
            // 3. Start the graph. execute() returns at once; the jobs run on the pool.
            Execution execution = scheduler.execute(jobs);

            // 4. Wait for every job to finish and read the results.
            Map<String, JobResult> results = execution.completion().get();
            for (JobResult result : results.values()) {
                System.out.println(result.jobId() + " -> " + result.status() + ", value: " + result.value());
            }
        }
    }

    /** The simplest possible Job: an id, its dependencies and the work to do. */
    record SimpleJob(String id, Set<String> dependsOn, Work work) implements Job {
        @Override
        public Object run(JobContext ctx) throws Exception {
            return work.run(ctx);
        }
    }

    /** The part of a job the user writes: what it does with its context. */
    interface Work {
        Object run(JobContext ctx) throws Exception;
    }
}
