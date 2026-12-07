package com.example.scheduler;

import static com.example.scheduler.JobStatus.CANCELLED;
import static com.example.scheduler.JobStatus.FAILED;
import static com.example.scheduler.JobStatus.PENDING;
import static com.example.scheduler.JobStatus.RUNNING;
import static com.example.scheduler.JobStatus.SKIPPED;
import static com.example.scheduler.JobStatus.SUCCEEDED;
import static com.example.scheduler.TestJob.job;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

/**
 * No test depends on timing: ordering comes from latches, barriers and thread states, never from
 * sleeps. The timeouts below only turn a deadlock into a failure instead of a hung build; on a
 * correct scheduler they are never reached, so they are generous.
 */
@Timeout(value = 60, unit = TimeUnit.SECONDS)
class DagJobSchedulerTest {

    private static final long WAIT_SECONDS = 30;

    private final List<DagJobScheduler> schedulers = new ArrayList<>();

    private DagJobScheduler scheduler(int parallelism) {
        DagJobScheduler scheduler = new DagJobScheduler(parallelism);
        schedulers.add(scheduler);
        return scheduler;
    }

    @AfterEach
    void closeSchedulers() {
        schedulers.forEach(DagJobScheduler::close);
    }

    private static Map<String, JobResult> await(Execution execution) throws Exception {
        return execution.completion().get(WAIT_SECONDS, TimeUnit.SECONDS);
    }

    private static void await(CountDownLatch latch) throws InterruptedException {
        if (!latch.await(WAIT_SECONDS, TimeUnit.SECONDS)) {
            throw new AssertionError("latch timed out");
        }
    }

    /** Job body that blocks until cancel() interrupts it. */
    private static Object blockUntilInterrupted() throws InterruptedException {
        new CountDownLatch(1).await();
        throw new AssertionError("unreachable: nobody releases this latch");
    }

    /** Spins until the thread is parked (waiting) or has ended, and returns which. */
    private static Thread.State awaitParkedOrEnded(Thread thread) {
        while (true) {
            Thread.State state = thread.getState();
            if (state == Thread.State.WAITING || state == Thread.State.TIMED_WAITING
                    || state == Thread.State.TERMINATED) {
                return state;
            }
            Thread.onSpinWait();
        }
    }

    private static JobStatus statusOf(Map<String, JobResult> results, String id) {
        return results.get(id).status();
    }

    // ------------------------------------------------------------------ basics

    @Nested
    class Basics {

        @Test
        void runsExampleGraphInDependencyOrderAndPassesResults() throws Exception {
            List<String> finished = new CopyOnWriteArrayList<>();
            Execution execution = scheduler(2).execute(List.of(
                    job("fetch-a", ctx -> { finished.add("fetch-a"); return "A"; }),
                    job("fetch-b", ctx -> { finished.add("fetch-b"); return "B"; }),
                    job("merge", ctx -> {
                        finished.add("merge");
                        return ctx.resultOf("fetch-a") + "+" + ctx.resultOf("fetch-b");
                    }, "fetch-a", "fetch-b"),
                    job("publish", ctx -> { finished.add("publish"); return "published " + ctx.resultOf("merge"); }, "merge"),
                    job("lint", ctx -> { finished.add("lint"); return "clean"; })));

            Map<String, JobResult> results = await(execution);

            assertEquals(5, results.size());
            results.values().forEach(r -> assertEquals(SUCCEEDED, r.status(), r.jobId()));
            assertEquals("A+B", results.get("merge").value());
            assertEquals("published A+B", results.get("publish").value());
            assertTrue(finished.indexOf("merge") > finished.indexOf("fetch-a"));
            assertTrue(finished.indexOf("merge") > finished.indexOf("fetch-b"));
            assertTrue(finished.indexOf("publish") > finished.indexOf("merge"));
        }

        @Test
        void failureSkipsDependentsButIndependentJobsStillRun() throws Exception {
            RuntimeException boom = new RuntimeException("boom");
            Execution execution = scheduler(2).execute(List.of(
                    job("fetch-a"),
                    job("fetch-b", ctx -> { throw boom; }),
                    job("merge", "fetch-a", "fetch-b"),
                    job("publish", "merge"),
                    job("lint")));

            Map<String, JobResult> results = await(execution);

            assertEquals(5, results.size());
            assertEquals(SUCCEEDED, statusOf(results, "fetch-a"));
            assertEquals(SUCCEEDED, statusOf(results, "lint"));
            assertEquals(FAILED, statusOf(results, "fetch-b"));
            assertSame(boom, results.get("fetch-b").error());
            assertNull(results.get("fetch-b").value());
            assertEquals(SKIPPED, statusOf(results, "merge"));
            assertEquals(SKIPPED, statusOf(results, "publish"));
        }

        @Test
        void diamondFailureSkipsOnlyDownstreamJobs() throws Exception {
            //      a
            //    /   \
            //   b(x)  c
            //    \   / \
            //      d    e
            Execution execution = scheduler(4).execute(List.of(
                    job("a"),
                    job("b", ctx -> { throw new IllegalStateException(); }, "a"),
                    job("c", "a"),
                    job("d", "b", "c"),
                    job("e", "c")));

            Map<String, JobResult> results = await(execution);

            assertEquals(SUCCEEDED, statusOf(results, "a"));
            assertEquals(FAILED, statusOf(results, "b"));
            assertEquals(SUCCEEDED, statusOf(results, "c"));
            assertEquals(SKIPPED, statusOf(results, "d"));
            assertEquals(SUCCEEDED, statusOf(results, "e"));
        }

        @Test
        void checkedExceptionsAndErrorsBecomeFailed() throws Exception {
            Execution execution = scheduler(2).execute(List.of(
                    job("checked", ctx -> { throw new Exception("checked"); }),
                    job("error", ctx -> { throw new AssertionError("error"); })));

            Map<String, JobResult> results = await(execution);

            assertEquals(FAILED, statusOf(results, "checked"));
            assertEquals(FAILED, statusOf(results, "error"));
            assertInstanceOf(AssertionError.class, results.get("error").error());
        }

        @Test
        void emptyExecutionCompletesImmediately() throws Exception {
            Execution execution = scheduler(1).execute(List.of());
            assertTrue(execution.completion().isDone());
            assertTrue(await(execution).isEmpty());
        }

        @Test
        void nullResultIsAValidSuccess() throws Exception {
            Execution execution = scheduler(1).execute(List.of(
                    job("a", ctx -> null),
                    job("b", ctx -> ctx.resultOf("a") == null ? "saw null" : "?", "a")));

            Map<String, JobResult> results = await(execution);

            assertEquals(SUCCEEDED, statusOf(results, "a"));
            assertNull(results.get("a").value());
            assertEquals("saw null", results.get("b").value());
        }

        @Test
        void resultOfRejectsAnythingButDirectDependencies() throws Exception {
            Execution execution = scheduler(1).execute(List.of(
                    job("a"),
                    job("b", "a"),
                    job("transitive", ctx -> ctx.resultOf("a"), "b"),
                    job("self", ctx -> ctx.resultOf("self"), "a"),
                    job("unknown", ctx -> ctx.resultOf("nope"), "a")));

            Map<String, JobResult> results = await(execution);

            for (String id : List.of("transitive", "self", "unknown")) {
                assertEquals(FAILED, statusOf(results, id), id);
                assertInstanceOf(IllegalArgumentException.class, results.get(id).error(), id);
            }
        }

        @Test
        void invalidGraphIsRejectedSynchronously() {
            DagJobScheduler scheduler = scheduler(1);
            assertThrows(IllegalArgumentException.class,
                    () -> scheduler.execute(List.of(job("a", "b"), job("b", "a"))));
            assertThrows(IllegalArgumentException.class, () -> scheduler.execute(List.of(job("a", "zzz"))));
            assertThrows(NullPointerException.class, () -> scheduler.execute(null));
        }

        @Test
        void parallelismMustBePositive() {
            assertThrows(IllegalArgumentException.class, () -> new DagJobScheduler(0));
            assertThrows(IllegalArgumentException.class, () -> new DagJobScheduler(-1));
        }

        @Test
        void unknownJobIdIsRejected() throws Exception {
            Execution execution = scheduler(1).execute(List.of(job("a")));
            await(execution);
            assertThrows(IllegalArgumentException.class, () -> execution.status("zzz"));
            assertThrows(IllegalArgumentException.class, () -> execution.cancel("zzz"));
        }

        @Test
        void callerCannotCorruptTheCompletionFuture() throws Exception {
            CountDownLatch release = new CountDownLatch(1);
            Execution execution = scheduler(1).execute(List.of(job("a", ctx -> { await(release); return 1; })));

            execution.completion().complete(Map.of());
            execution.completion().cancel(true);
            release.countDown();

            assertEquals(1, await(execution).get("a").value());
        }

        @Test
        void longChainAndWideGraphWork() throws Exception {
            List<Job> chain = new ArrayList<>();
            chain.add(job("j0", ctx -> 0));
            for (int i = 1; i < 10_000; i++) {
                String prev = "j" + (i - 1);
                chain.add(job("j" + i, ctx -> (Integer) ctx.resultOf(prev) + 1, prev));
            }
            List<Job> wide = new ArrayList<>();
            for (int i = 0; i < 1_000; i++) {
                wide.add(job("w" + i));
            }
            DagJobScheduler scheduler = scheduler(8);

            Execution chainRun = scheduler.execute(chain);
            Execution wideRun = scheduler.execute(wide);

            assertEquals(9_999, await(chainRun).get("j9999").value());
            assertEquals(1_000, await(wideRun).size());
        }

        @Test
        void failureAtTheHeadOfALongChainSkipsEverythingWithoutStackOverflow() throws Exception {
            List<Job> chain = new ArrayList<>();
            chain.add(job("j0", ctx -> { throw new RuntimeException(); }));
            for (int i = 1; i < 100_000; i++) {
                chain.add(job("j" + i, "j" + (i - 1)));
            }

            Map<String, JobResult> results = await(scheduler(1).execute(chain));

            assertEquals(FAILED, statusOf(results, "j0"));
            assertEquals(99_999, results.values().stream().filter(r -> r.status() == SKIPPED).count());
        }
    }

    // ------------------------------------------------------------------ parallelism

    @Nested
    class Parallelism {

        @Test
        void independentJobsRunInParallel() throws Exception {
            // The barrier only trips if both jobs are running at the same time.
            CyclicBarrier barrier = new CyclicBarrier(2);
            TestJob.Body meet = ctx -> barrier.await(WAIT_SECONDS, TimeUnit.SECONDS);

            Map<String, JobResult> results = await(scheduler(2).execute(List.of(job("a", meet), job("b", meet))));

            assertEquals(SUCCEEDED, statusOf(results, "a"));
            assertEquals(SUCCEEDED, statusOf(results, "b"));
        }

        @Test
        void neverRunsMoreThanParallelismJobsAcrossExecutions() throws Exception {
            int parallelism = 3;
            AtomicInteger running = new AtomicInteger();
            AtomicInteger maxRunning = new AtomicInteger();
            // The first `parallelism` jobs to start wait for each other, so the limit is surely reached.
            CountDownLatch firstWave = new CountDownLatch(parallelism);
            TestJob.Body body = ctx -> {
                maxRunning.accumulateAndGet(running.incrementAndGet(), Math::max);
                firstWave.countDown();
                await(firstWave);
                running.decrementAndGet();
                return null;
            };
            DagJobScheduler scheduler = scheduler(parallelism);
            List<Execution> executions = new ArrayList<>();
            for (int e = 0; e < 4; e++) {
                List<Job> jobs = new ArrayList<>();
                for (int i = 0; i < 10; i++) {
                    jobs.add(job("job-" + i, body));
                }
                executions.add(scheduler.execute(jobs));
            }

            for (Execution execution : executions) {
                await(execution).values().forEach(r -> assertEquals(SUCCEEDED, r.status()));
            }
            assertEquals(parallelism, maxRunning.get());
        }

        @Test
        void readyJobWaitsAsPendingUntilAThreadIsFree() throws Exception {
            CountDownLatch started = new CountDownLatch(1);
            CountDownLatch release = new CountDownLatch(1);
            Execution execution = scheduler(1).execute(List.of(
                    job("blocker", ctx -> { started.countDown(); await(release); return null; }),
                    job("waiting")));

            await(started);
            assertEquals(RUNNING, execution.status("blocker"));
            assertEquals(PENDING, execution.status("waiting"));
            release.countDown();

            assertEquals(SUCCEEDED, statusOf(await(execution), "waiting"));
        }

        @Test
        void statusMovesThroughPendingRunningSucceeded() throws Exception {
            CountDownLatch started = new CountDownLatch(1);
            CountDownLatch release = new CountDownLatch(1);
            CountDownLatch gate = new CountDownLatch(1);
            Execution execution = scheduler(2).execute(List.of(
                    job("gate", ctx -> { await(gate); return null; }),
                    job("a", ctx -> { started.countDown(); await(release); return null; }, "gate")));

            assertEquals(PENDING, execution.status("a"));
            gate.countDown();
            await(started);
            assertEquals(RUNNING, execution.status("a"));
            release.countDown();
            await(execution);
            assertEquals(SUCCEEDED, execution.status("a"));
        }
    }

    // ------------------------------------------------------------------ cancellation

    @Nested
    class Cancellation {

        @Test
        void cancellingPendingJobSkipsItsDependents() throws Exception {
            CountDownLatch release = new CountDownLatch(1);
            Execution execution = scheduler(2).execute(List.of(
                    job("a", ctx -> { await(release); return null; }),
                    job("b", "a"),
                    job("c", "b"),
                    job("other")));

            assertTrue(execution.cancel("b"));
            assertEquals(CANCELLED, execution.status("b"));
            assertEquals(SKIPPED, execution.status("c"));
            release.countDown();

            Map<String, JobResult> results = await(execution);
            assertEquals(SUCCEEDED, statusOf(results, "a"));
            assertEquals(CANCELLED, statusOf(results, "b"));
            assertEquals(SKIPPED, statusOf(results, "c"));
            assertEquals(SUCCEEDED, statusOf(results, "other"));
        }

        @Test
        void cancelledJobWaitingForAThreadNeverRuns() throws Exception {
            CountDownLatch started = new CountDownLatch(1);
            CountDownLatch release = new CountDownLatch(1);
            AtomicBoolean ran = new AtomicBoolean();
            Execution execution = scheduler(1).execute(List.of(
                    job("blocker", ctx -> { started.countDown(); await(release); return null; }),
                    job("queued", ctx -> { ran.set(true); return null; })));

            await(started); // "queued" is now ready and sitting in the executor queue
            assertTrue(execution.cancel("queued"));
            release.countDown();

            assertEquals(CANCELLED, statusOf(await(execution), "queued"));
            assertFalse(ran.get());
        }

        @Test
        void cooperativeRunningJobObservesIsCancelled() throws Exception {
            CountDownLatch started = new CountDownLatch(1);
            Execution execution = scheduler(2).execute(List.of(
                    job("loop", ctx -> {
                        started.countDown();
                        while (!ctx.isCancelled()) {
                            Thread.onSpinWait();
                        }
                        return "partial result";
                    }),
                    job("after", "loop")));

            await(started);
            assertTrue(execution.cancel("loop"));
            assertFalse(execution.cancel("loop"), "second cancel is a no-op");

            Map<String, JobResult> results = await(execution);
            assertEquals(CANCELLED, statusOf(results, "loop"));
            assertNull(results.get("loop").value(), "value of a cancelled job is discarded");
            assertEquals(SKIPPED, statusOf(results, "after"));
        }

        @Test
        void cancellingRunningJobInterruptsBlockingCalls() throws Exception {
            CountDownLatch started = new CountDownLatch(1);
            Execution execution = scheduler(1).execute(List.of(
                    job("sleeper", ctx -> { started.countDown(); return blockUntilInterrupted(); })));

            await(started);
            assertTrue(execution.cancel("sleeper"));

            JobResult result = await(execution).get("sleeper");
            assertEquals(CANCELLED, result.status());
            assertNull(result.error(), "InterruptedException caused by cancel is not reported as an error");
        }

        @Test
        void cancellingFinishedJobHasNoEffect() throws Exception {
            Execution execution = scheduler(1).execute(List.of(job("a")));
            await(execution);

            assertFalse(execution.cancel("a"));
            assertEquals(SUCCEEDED, execution.status("a"));
        }

        @Test
        void cancelAllCancelsEverythingUnfinished() throws Exception {
            CountDownLatch started = new CountDownLatch(1);
            Execution execution = scheduler(2).execute(List.of(
                    job("done"),
                    job("running", ctx -> { started.countDown(); return blockUntilInterrupted(); }, "done"),
                    job("child", "running"),
                    job("grandchild", "child")));

            await(started);
            execution.cancelAll();

            Map<String, JobResult> results = await(execution);
            assertEquals(SUCCEEDED, statusOf(results, "done"));
            assertEquals(CANCELLED, statusOf(results, "running"));
            assertEquals(CANCELLED, statusOf(results, "child"), "cancelAll cancels directly, not via SKIPPED");
            assertEquals(CANCELLED, statusOf(results, "grandchild"));
        }

        @Test
        void cancellingOneExecutionDoesNotAffectAnother() throws Exception {
            CountDownLatch release = new CountDownLatch(1);
            DagJobScheduler scheduler = scheduler(2);
            Execution first = scheduler.execute(List.of(job("a", ctx -> { await(release); return null; })));
            Execution second = scheduler.execute(List.of(job("a")));

            first.cancelAll();
            release.countDown();

            assertEquals(CANCELLED, statusOf(await(first), "a"));
            assertEquals(SUCCEEDED, statusOf(await(second), "a"));
        }
    }

    // ------------------------------------------------------------------ close

    @Nested
    class Close {

        @Test
        void closeCancelsInFlightExecutionsAndRejectsNewOnes() throws Exception {
            DagJobScheduler scheduler = new DagJobScheduler(1);
            CountDownLatch started = new CountDownLatch(1);
            Execution execution = scheduler.execute(List.of(
                    job("sleeper", ctx -> { started.countDown(); return blockUntilInterrupted(); }),
                    job("after", "sleeper"),
                    job("queued")));
            await(started);

            scheduler.close();

            assertTrue(execution.completion().isDone(), "close() returns after running jobs have finished");
            Map<String, JobResult> results = await(execution);
            assertEquals(CANCELLED, statusOf(results, "sleeper"));
            assertEquals(CANCELLED, statusOf(results, "after"));
            assertEquals(CANCELLED, statusOf(results, "queued"));
            assertThrows(IllegalStateException.class, () -> scheduler.execute(List.of(job("x"))));
        }

        @Test
        @SuppressWarnings("try") // the explicit close() inside try-with-resources is the point: a second close() is safe
        void closeIsIdempotentAndWorksWithTryWithResources() throws Exception {
            Map<String, JobResult> results;
            try (DagJobScheduler scheduler = new DagJobScheduler(2)) {
                results = await(scheduler.execute(List.of(job("a"), job("b", "a"))));
                scheduler.close();
            }
            assertEquals(SUCCEEDED, statusOf(results, "b"));
        }

        @Test
        void secondConcurrentCloseAlsoWaitsForRunningJobs() throws Exception {
            DagJobScheduler scheduler = new DagJobScheduler(1);
            CountDownLatch started = new CountDownLatch(1);
            CountDownLatch release = new CountDownLatch(1);
            AtomicBoolean jobDone = new AtomicBoolean();
            scheduler.execute(List.of(job("stubborn", ctx -> {
                started.countDown();
                while (true) { // ignores both isCancelled() and interrupts
                    try {
                        release.await();
                        break;
                    } catch (InterruptedException ignored) {
                        // keep waiting
                    }
                }
                jobDone.set(true);
                return null;
            })));
            await(started);

            Thread first = new Thread(scheduler::close);
            first.start();
            while (true) { // wait until the first close() has marked the scheduler closed
                try {
                    scheduler.execute(List.of());
                    Thread.onSpinWait();
                } catch (IllegalStateException closed) {
                    break;
                }
            }

            AtomicBoolean jobDoneWhenSecondReturned = new AtomicBoolean();
            Thread second = new Thread(() -> {
                scheduler.close();
                jobDoneWhenSecondReturned.set(jobDone.get());
            });
            second.start();
            // The job is stuck until release, so a correct second close() parks in awaitTermination
            // and stays there; a close() that does not wait ends instead. No timing involved.
            assertNotEquals(Thread.State.TERMINATED, awaitParkedOrEnded(second),
                    "second close() must not return while the job runs");

            release.countDown();
            first.join();
            second.join();
            assertTrue(jobDoneWhenSecondReturned.get(), "second close() returned before the job ended");
        }

        @Test
        void closeFromAJobIsRejectedInsteadOfDeadlocking() throws Exception {
            DagJobScheduler scheduler = scheduler(1);
            Map<String, JobResult> results = await(scheduler.execute(List.of(
                    job("closer", ctx -> { scheduler.close(); return "closed"; }))));

            JobResult closer = results.get("closer");
            assertEquals(FAILED, closer.status());
            assertInstanceOf(IllegalStateException.class, closer.error());
            // The rejected call changed nothing: the scheduler still accepts and runs graphs.
            assertEquals(SUCCEEDED, statusOf(await(scheduler.execute(List.of(job("after")))), "after"));
        }

        @Test
        void closeFromACompletionCallbackOnAPoolThreadIsRejected() throws Exception {
            DagJobScheduler scheduler = scheduler(1);
            CountDownLatch release = new CountDownLatch(1);
            Execution execution = scheduler.execute(List.of(job("a", ctx -> { await(release); return null; })));
            // Registered before the job ends, so the callback runs on the pool thread that ends it.
            CompletableFuture<Void> closing = execution.completion().thenRun(scheduler::close);
            release.countDown();

            ExecutionException e = assertThrows(ExecutionException.class,
                    () -> closing.get(WAIT_SECONDS, TimeUnit.SECONDS));
            assertInstanceOf(IllegalStateException.class, e.getCause());
        }
    }
}
