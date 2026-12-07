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
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

/**
 * No test depends on timing: ordering comes from latches and thread states, never from sleeps.
 * The timeouts below only turn a deadlock into a failure instead of a hung build; on a correct
 * scheduler they are never reached, so they are generous.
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

    // The class-level @Timeout does not cover lifecycle methods. If cancelling were broken, close()
    // would wait forever for a job; this timeout interrupts it, and close() then calls shutdownNow().
    @AfterEach
    @Timeout(value = 60, unit = TimeUnit.SECONDS)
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

    /** Job id -> status, so a test can check every job in one assertEquals. */
    private static Map<String, JobStatus> statuses(Map<String, JobResult> results) {
        Map<String, JobStatus> statuses = new LinkedHashMap<>();
        results.forEach((id, result) -> statuses.put(id, result.status()));
        return statuses;
    }

    /**
     * Body of one job that reports that it started, then waits until the test calls release().
     * Never released, it waits until cancel() interrupts it.
     */
    private static final class Hold implements TestJob.Body {
        private final CountDownLatch started = new CountDownLatch(1);
        private final CountDownLatch released = new CountDownLatch(1);

        @Override
        public Object run(JobContext ctx) throws InterruptedException {
            started.countDown();
            // No time limit on purpose: if cancel() did not interrupt the job, a limit would end it
            // anyway and hide the bug. The class-level @Timeout fails such a test instead.
            released.await();
            return null;
        }

        void awaitStarted() throws InterruptedException {
            await(started);
        }

        void release() {
            released.countDown();
        }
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

            assertEquals(Map.of("fetch-a", SUCCEEDED, "fetch-b", SUCCEEDED, "merge", SUCCEEDED,
                    "publish", SUCCEEDED, "lint", SUCCEEDED), statuses(results));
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

            assertEquals(Map.of("fetch-a", SUCCEEDED, "fetch-b", FAILED, "merge", SKIPPED,
                    "publish", SKIPPED, "lint", SUCCEEDED), statuses(results));
            assertSame(boom, results.get("fetch-b").error());
            assertNull(results.get("fetch-b").value());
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

            assertEquals(Map.of("a", SUCCEEDED, "b", FAILED, "c", SUCCEEDED, "d", SKIPPED, "e", SUCCEEDED),
                    statuses(await(execution)));
        }

        @Test
        void checkedExceptionsAndErrorsBecomeFailed() throws Exception {
            Execution execution = scheduler(2).execute(List.of(
                    job("checked", ctx -> { throw new Exception("checked"); }),
                    job("error", ctx -> { throw new AssertionError("error"); })));

            Map<String, JobResult> results = await(execution);

            assertEquals(Map.of("checked", FAILED, "error", FAILED), statuses(results));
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

            assertEquals(Map.of("a", SUCCEEDED, "b", SUCCEEDED), statuses(results));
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
                assertEquals(FAILED, results.get(id).status(), id);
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
            Hold a = new Hold();
            Execution execution = scheduler(1).execute(List.of(job("a", a)));

            execution.completion().complete(Map.of());
            execution.completion().cancel(true);
            a.release();

            assertEquals(Map.of("a", SUCCEEDED), statuses(await(execution)));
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

            assertEquals(FAILED, results.get("j0").status());
            assertEquals(99_999, results.values().stream().filter(r -> r.status() == SKIPPED).count());
        }
    }

    // ------------------------------------------------------------------ parallelism

    @Nested
    class Parallelism {

        @Test
        void runsExactlyParallelismJobsAtOnceAcrossExecutions() throws Exception {
            int parallelism = 3;
            AtomicInteger running = new AtomicInteger();
            AtomicInteger maxRunning = new AtomicInteger();
            // The first `parallelism` jobs to start wait for each other. That only works if they
            // really run at the same time, and it makes sure the limit is reached.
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
        void statusMovesThroughPendingRunningSucceeded() throws Exception {
            Hold first = new Hold();
            Hold second = new Hold();
            Execution execution = scheduler(1).execute(List.of(job("first", first), job("second", second)));

            first.awaitStarted();
            assertEquals(RUNNING, execution.status("first"));
            assertEquals(PENDING, execution.status("second"), "ready, but waits for a free thread");
            first.release();
            second.awaitStarted();
            assertEquals(SUCCEEDED, execution.status("first"));
            assertEquals(RUNNING, execution.status("second"));
            second.release();

            assertEquals(Map.of("first", SUCCEEDED, "second", SUCCEEDED), statuses(await(execution)));
        }
    }

    // ------------------------------------------------------------------ cancellation

    @Nested
    class Cancellation {

        @Test
        void cancellingPendingJobSkipsItsDependents() throws Exception {
            Hold a = new Hold();
            Execution execution = scheduler(2).execute(List.of(
                    job("a", a),
                    job("b", "a"),
                    job("c", "b"),
                    job("other")));

            assertTrue(execution.cancel("b"));
            assertEquals(CANCELLED, execution.status("b"));
            assertEquals(SKIPPED, execution.status("c"));
            a.release();

            assertEquals(Map.of("a", SUCCEEDED, "b", CANCELLED, "c", SKIPPED, "other", SUCCEEDED),
                    statuses(await(execution)));
        }

        @Test
        void cancelledJobWaitingForAThreadNeverRuns() throws Exception {
            Hold blocker = new Hold();
            AtomicBoolean ran = new AtomicBoolean();
            Execution execution = scheduler(1).execute(List.of(
                    job("blocker", blocker),
                    job("queued", ctx -> { ran.set(true); return null; })));

            blocker.awaitStarted(); // "queued" is now ready and sitting in the executor queue
            assertTrue(execution.cancel("queued"));
            blocker.release();

            assertEquals(Map.of("blocker", SUCCEEDED, "queued", CANCELLED), statuses(await(execution)));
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
            assertEquals(Map.of("loop", CANCELLED, "after", SKIPPED), statuses(results));
            assertNull(results.get("loop").value(), "value of a cancelled job is discarded");
        }

        @Test
        void cancellingRunningJobInterruptsBlockingCalls() throws Exception {
            Hold sleeper = new Hold(); // never released: only the interrupt from cancel() ends it
            Execution execution = scheduler(1).execute(List.of(job("sleeper", sleeper)));

            sleeper.awaitStarted();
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
            Hold running = new Hold(); // never released
            Execution execution = scheduler(2).execute(List.of(
                    job("done"),
                    job("running", running, "done"),
                    job("child", "running"),
                    job("grandchild", "child")));

            running.awaitStarted();
            execution.cancelAll();

            // cancelAll cancels every job directly; nothing becomes SKIPPED.
            assertEquals(Map.of("done", SUCCEEDED, "running", CANCELLED, "child", CANCELLED, "grandchild", CANCELLED),
                    statuses(await(execution)));
        }

        @Test
        void cancellingOneExecutionDoesNotAffectAnother() throws Exception {
            Hold a = new Hold();
            DagJobScheduler scheduler = scheduler(2);
            Execution first = scheduler.execute(List.of(job("a", a)));
            Execution second = scheduler.execute(List.of(job("a")));

            first.cancelAll();
            a.release();

            assertEquals(Map.of("a", CANCELLED), statuses(await(first)));
            assertEquals(Map.of("a", SUCCEEDED), statuses(await(second)));
        }
    }

    // ------------------------------------------------------------------ close

    @Nested
    class Close {

        @Test
        void closeCancelsInFlightExecutionsAndRejectsNewOnes() throws Exception {
            DagJobScheduler scheduler = new DagJobScheduler(1);
            Hold sleeper = new Hold(); // never released
            Execution execution = scheduler.execute(List.of(
                    job("sleeper", sleeper),
                    job("after", "sleeper"),
                    job("queued")));
            sleeper.awaitStarted();

            scheduler.close();

            assertTrue(execution.completion().isDone(), "close() returns after running jobs have finished");
            assertEquals(Map.of("sleeper", CANCELLED, "after", CANCELLED, "queued", CANCELLED),
                    statuses(await(execution)));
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
            assertEquals(Map.of("a", SUCCEEDED, "b", SUCCEEDED), statuses(results));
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
            assertEquals(Map.of("after", SUCCEEDED), statuses(await(scheduler.execute(List.of(job("after"))))));
        }

        @Test
        void closeFromACompletionCallbackOnAPoolThreadIsRejected() throws Exception {
            DagJobScheduler scheduler = scheduler(1);
            Hold a = new Hold();
            Execution execution = scheduler.execute(List.of(job("a", a)));
            // Registered before the job ends, so the callback runs on the pool thread that ends it.
            CompletableFuture<Void> closing = execution.completion().thenRun(scheduler::close);
            a.release();

            ExecutionException e = assertThrows(ExecutionException.class,
                    () -> closing.get(WAIT_SECONDS, TimeUnit.SECONDS));
            assertInstanceOf(IllegalStateException.class, e.getCause());
        }
    }
}
