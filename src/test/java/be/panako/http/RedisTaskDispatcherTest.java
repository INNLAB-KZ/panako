package be.panako.http;

import org.junit.jupiter.api.*;
import redis.clients.jedis.*;
import redis.clients.jedis.params.*;

import java.net.ServerSocket;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.*;

class RedisTaskDispatcherTest {
    private static Process redis;
    private static JedisPool pool;
    private static int redisPort;
    private static final String STREAM = "jobs";
    private static final String GROUP = "workers";

    @BeforeAll
    static void startRedis() throws Exception {
        int port;
        try (ServerSocket socket = new ServerSocket(0)) { port = socket.getLocalPort(); }
        redisPort = port;
        redis = new ProcessBuilder("redis-server", "--bind", "127.0.0.1", "--port", String.valueOf(port),
                "--save", "", "--appendonly", "no")
                .redirectOutput(ProcessBuilder.Redirect.DISCARD)
                .redirectError(ProcessBuilder.Redirect.DISCARD).start();
        pool = new JedisPool("127.0.0.1", port);
        assertTimeoutPreemptively(Duration.ofSeconds(10), () -> {
            while (true) {
                try (Jedis jedis = pool.getResource()) { if ("PONG".equals(jedis.ping())) break; }
                catch (Exception e) { Thread.sleep(20); }
            }
        });
    }

    @AfterAll
    static void stopRedis() throws Exception {
        if (pool != null) pool.close();
        if (redis != null) { redis.destroy(); redis.waitFor(5, TimeUnit.SECONDS); }
    }

    @BeforeEach
    void reset() {
        try (Jedis j = pool.getResource()) {
            j.flushDB();
            j.xgroupCreate(STREAM, GROUP, new StreamEntryID(0, 0), true);
        }
    }

    private StreamEntryID enqueue(Jedis j) {
        return j.xadd(STREAM, StreamEntryID.NEW_ENTRY, Map.of("value", "task"));
    }

    private void deliverToDeadConsumer(Jedis j) {
        j.xreadGroup(GROUP, "dead", XReadGroupParams.xReadGroupParams().count(1),
                Map.of(STREAM, StreamEntryID.XREADGROUP_UNDELIVERED_ENTRY));
    }

    @Test
    void freshAndReclaimedTasksNeverOverlap() throws Exception {
        try (Jedis j = pool.getResource()) {
            enqueue(j); deliverToDeadConsumer(j); enqueue(j);
        }
        Thread.sleep(180);
        RedisTaskDispatcher dispatcher = new RedisTaskDispatcher(pool, GROUP, "live", List.of(STREAM), 150, 10);
        AtomicInteger active = new AtomicInteger(), maximum = new AtomicInteger(), processed = new AtomicInteger();
        CountDownLatch entered = new CountDownLatch(1), release = new CountDownLatch(1);
        ExecutorService callers = Executors.newFixedThreadPool(2);
        RedisTaskDispatcher.Handler handler = (j, stream, entry) -> {
            maximum.accumulateAndGet(active.incrementAndGet(), Math::max);
            int index = processed.incrementAndGet();
            if (index == 1) {
                entered.countDown();
                try { assertTrue(release.await(3, TimeUnit.SECONDS)); }
                catch (InterruptedException e) { throw new RuntimeException(e); }
            }
            active.decrementAndGet();
        };
        try {
            Future<?> first = callers.submit(() -> dispatcher.processNext(handler));
            assertTrue(entered.await(3, TimeUnit.SECONDS));
            Future<?> second = callers.submit(() -> dispatcher.processNext(handler));
            Thread.sleep(100);
            assertEquals(1, processed.get());
            release.countDown();
            first.get(3, TimeUnit.SECONDS); second.get(3, TimeUnit.SECONDS);
            assertEquals(2, processed.get()); assertEquals(1, maximum.get());
            try (Jedis j = pool.getResource()) { assertEquals(0, j.xpending(STREAM, GROUP).getTotal()); }
        } finally { release.countDown(); callers.shutdownNow(); }
    }

    @Test
    void heartbeatProtectsTaskLongerThanClaimTimeout() {
        try (Jedis j = pool.getResource()) { enqueue(j); }
        RedisTaskDispatcher dispatcher = new RedisTaskDispatcher(pool, GROUP, "live", List.of(STREAM), 300, 10);
        assertTrue(dispatcher.processNext((j, stream, entry) -> {
            try { Thread.sleep(1000); } catch (InterruptedException e) { throw new RuntimeException(e); }
            try (Jedis rival = pool.getResource()) {
                assertTrue(rival.xautoclaim(STREAM, GROUP, "rival", 300,
                        new StreamEntryID(0, 0), XAutoClaimParams.xAutoClaimParams().count(1)).getValue().isEmpty());
            }
        }));
    }

    @Test
    void fatalFailureRemainsPendingAndCanBeRecovered() throws Exception {
        try (Jedis j = pool.getResource()) { enqueue(j); }
        RedisTaskDispatcher dispatcher = new RedisTaskDispatcher(pool, GROUP, "live", List.of(STREAM), 150, 10);
        assertThrows(OutOfMemoryError.class, () -> dispatcher.processNext((j, s, entry) -> {
            throw new OutOfMemoryError("simulated task failure");
        }));
        Thread.sleep(250);
        try (Jedis rival = pool.getResource()) {
            assertEquals(1, rival.xpending(STREAM, GROUP).getTotal());
            assertEquals(1, rival.xautoclaim(STREAM, GROUP, "rival", 150,
                    new StreamEntryID(0, 0), XAutoClaimParams.xAutoClaimParams().count(1)).getValue().size());
        }
    }

    @Test
    void unsuccessfulHandlerDoesNotAcknowledgeInput() {
        try (Jedis j = pool.getResource()) { enqueue(j); }
        RedisTaskDispatcher dispatcher = new RedisTaskDispatcher(pool, GROUP, "live", List.of(STREAM), 300, 10);
        assertThrows(IllegalStateException.class, () -> dispatcher.processNext((j, s, entry) -> {
            throw new IllegalStateException("result publication failed");
        }));
        try (Jedis j = pool.getResource()) { assertEquals(1, j.xpending(STREAM, GROUP).getTotal()); }
    }

    @Test
    void lostOwnershipIsNeitherStolenBackNorAcknowledged() {
        try (Jedis j = pool.getResource()) { enqueue(j); }
        RedisTaskDispatcher dispatcher = new RedisTaskDispatcher(pool, GROUP, "live", List.of(STREAM), 150, 10);
        dispatcher.processNext((j, s, entry) -> {
            try (Jedis rival = pool.getResource()) {
                rival.xclaim(STREAM, GROUP, "rival", 0, new XClaimParams(), entry.getID());
            }
            try { Thread.sleep(250); } catch (InterruptedException e) { throw new RuntimeException(e); }
        });
        try (Jedis j = pool.getResource()) {
            assertEquals(1, j.xpending(STREAM, GROUP).getTotal());
            assertTrue(j.xpending(STREAM, GROUP).getConsumerMessageCount().containsKey("rival"));
        }
    }

    @Test
    void heartbeatDoesNotReportOwnSuccessfulAckAsOwnershipLoss() {
        try (Jedis j = pool.getResource()) { enqueue(j); }
        var warnings = new java.util.concurrent.CopyOnWriteArrayList<String>();
        var logger = java.util.logging.Logger.getLogger(RedisTaskDispatcher.class.getName());
        var logHandler = new java.util.logging.Handler() {
            public void publish(java.util.logging.LogRecord record) { warnings.add(record.getMessage()); }
            public void flush() { }
            public void close() { }
        };
        // Hold the ACK caller after Redis has removed the PEL entry. The old
        // implementation renews concurrently and emits a false loss warning.
        try (JedisPool delayedAckPool = new JedisPool("127.0.0.1", redisPort) {
            @Override public Jedis getResource() {
                return new Jedis("127.0.0.1", redisPort) {
                    @Override public Object eval(String script, List<String> keys, List<String> args) {
                        Object result = super.eval(script, keys, args);
                        if (script.contains("'XACK'")) {
                            try { Thread.sleep(250); }
                            catch (InterruptedException e) { Thread.currentThread().interrupt(); throw new RuntimeException(e); }
                        }
                        return result;
                    }
                };
            }
        }) {
            logger.addHandler(logHandler);
            RedisTaskDispatcher dispatcher = new RedisTaskDispatcher(delayedAckPool, GROUP, "live", List.of(STREAM), 150, 10);
            assertTrue(dispatcher.processNext((j, stream, entry) -> { }));
            assertTrue(warnings.stream().noneMatch(s -> s.contains("ownership lost")), warnings.toString());
            try (Jedis j = pool.getResource()) { assertEquals(0, j.xpending(STREAM, GROUP).getTotal()); }
        } finally { logger.removeHandler(logHandler); }
    }

    @Test
    void multipleStreamsDoNotPrefetchUnprotectedMessages() {
        try (Jedis j = pool.getResource()) {
            enqueue(j);
            j.xgroupCreate("other", GROUP, new StreamEntryID(0, 0), true);
            j.xadd("other", StreamEntryID.NEW_ENTRY, Map.of("value", "other"));
        }
        RedisTaskDispatcher dispatcher = new RedisTaskDispatcher(pool, GROUP, "live", List.of(STREAM, "other"), 300, 10);
        dispatcher.processNext((j, stream, entry) -> assertEquals(0, j.xpending("other", GROUP).getTotal()));
        dispatcher.processNext((j, stream, entry) -> assertEquals("other", stream));
    }

    private static final String PRIORITY = "jobs.priority";

    private void priorityGroup(Jedis j) {
        j.xgroupCreate(PRIORITY, GROUP, new StreamEntryID(0, 0), true);
    }

    private RedisTaskDispatcher twoStreams(long blockMs, String priority) {
        try (Jedis j = pool.getResource()) {
            j.xgroupCreate("other", GROUP, new StreamEntryID(0, 0), true);
            if (priority != null) priorityGroup(j);
        }
        return new RedisTaskDispatcher(pool, GROUP, "live", List.of(STREAM, "other"), priority, 300, blockMs);
    }

    private void whileHandlerBlocked(RedisTaskDispatcher dispatcher, StreamEntryID expected, Runnable action)
            throws Exception {
        CountDownLatch entered = new CountDownLatch(1), finish = new CountDownLatch(1);
        ExecutorService caller = Executors.newSingleThreadExecutor();
        try {
            Future<Boolean> processed = caller.submit(() -> dispatcher.processNext((j, stream, entry) -> {
                assertEquals(expected, entry.getID());
                entered.countDown();
                try { assertTrue(finish.await(10, TimeUnit.SECONDS)); }
                catch (InterruptedException e) { throw new RuntimeException(e); }
            }));
            assertTrue(entered.await(5, TimeUnit.SECONDS));
            action.run();
            finish.countDown();
            assertTrue(processed.get(5, TimeUnit.SECONDS));
        } finally {
            finish.countDown();
            caller.shutdownNow();
        }
    }

    @Test
    void stopBeforeReadLeavesMessageUndelivered() {
        RedisTaskDispatcher dispatcher = new RedisTaskDispatcher(pool, GROUP, "live", List.of(STREAM), 60_000, 2000);
        try (Jedis j = pool.getResource()) {
            StreamEntryID id = enqueue(j);
            dispatcher.requestStop();
            assertTimeout(Duration.ofSeconds(1), () ->
                    assertFalse(dispatcher.processNext((redis, stream, entry) -> fail("Unexpected delivery"))));
            assertEquals(0, j.xpending(STREAM, GROUP).getTotal());
            RedisTaskDispatcher rival = new RedisTaskDispatcher(pool, GROUP, "rival", List.of(STREAM), 60_000, 100);
            assertTrue(rival.processNext((redis, stream, entry) -> assertEquals(id, entry.getID())));
        }
    }

    @Test
    void stopEndsMultiStreamWaitAfterCurrentSlice() throws Exception {
        RedisTaskDispatcher dispatcher = twoStreams(4000, null);
        ScheduledExecutorService stopper = Executors.newSingleThreadScheduledExecutor();
        try {
            Future<?> stop = stopper.schedule(dispatcher::requestStop, 300, TimeUnit.MILLISECONDS);
            assertTimeout(Duration.ofSeconds(2), () ->
                    assertFalse(dispatcher.processNext((j, stream, entry) -> fail("Unexpected delivery"))));
            stop.get(1, TimeUnit.SECONDS);
        } finally {
            stopper.shutdownNow();
        }
    }

    @Test
    void stopLetsCurrentHandlerAcknowledgeButDoesNotReadNextEntry() throws Exception {
        RedisTaskDispatcher dispatcher = new RedisTaskDispatcher(pool, GROUP, "live", List.of(STREAM), 60_000, 100);
        try (Jedis j = pool.getResource()) {
            StreamEntryID first = enqueue(j), second = enqueue(j);
            whileHandlerBlocked(dispatcher, first, dispatcher::requestStop);
            assertEquals(0, j.xpending(STREAM, GROUP).getTotal());
            assertFalse(dispatcher.processNext((redis, stream, entry) -> fail("Unexpected delivery")));
            assertEquals(0, j.xpending(STREAM, GROUP).getTotal());
            RedisTaskDispatcher rival = new RedisTaskDispatcher(pool, GROUP, "rival", List.of(STREAM), 60_000, 100);
            assertTrue(rival.processNext((redis, stream, entry) -> assertEquals(second, entry.getID())));
        }
    }

    @Test
    void releasedTaskCanBeClaimedImmediatelyWhileHandlerIsStillRunning() throws Exception {
        RedisTaskDispatcher dispatcher = new RedisTaskDispatcher(pool, GROUP, "live", List.of(STREAM), 60_000, 100);
        RedisTaskDispatcher rival = new RedisTaskDispatcher(pool, GROUP, "rival", List.of(STREAM), 60_000, 100);
        try (Jedis j = pool.getResource()) {
            StreamEntryID id = enqueue(j);
            whileHandlerBlocked(dispatcher, id, () -> {
                assertEquals(STREAM + ":" + id, dispatcher.releaseActive());
                assertTimeout(Duration.ofSeconds(1), () ->
                        assertTrue(rival.processNext((redis, stream, entry) -> assertEquals(id, entry.getID()))));
            });
            assertEquals(0, j.xpending(STREAM, GROUP).getTotal());
        }
    }

    @Test
    void heartbeatDoesNotRenewReleasedTask() throws Exception {
        RedisTaskDispatcher dispatcher = new RedisTaskDispatcher(pool, GROUP, "live", List.of(STREAM), 900, 100);
        try (Jedis j = pool.getResource()) {
            StreamEntryID id = enqueue(j);
            whileHandlerBlocked(dispatcher, id, () -> {
                assertEquals(STREAM + ":" + id, dispatcher.releaseActive());
                assertDoesNotThrow(() -> Thread.sleep(1000));
                long idleMs = j.xpending(STREAM, GROUP, new XPendingParams(id, id, 1)).get(0).getIdleTime();
                assertTrue(idleMs >= 900, "Released entry idle for only " + idleMs + " ms");
            });
        }
    }

    @Test
    void releaseWithoutActiveHandlerDoesNothing() {
        RedisTaskDispatcher dispatcher = new RedisTaskDispatcher(pool, GROUP, "live", List.of(STREAM), 60_000, 100);
        assertNull(dispatcher.releaseActive());
        try (Jedis j = pool.getResource()) { enqueue(j); }
        assertTrue(dispatcher.processNext((j, stream, entry) -> { }));
        assertNull(dispatcher.releaseActive());
    }

    @Test
    void releasedTaskIsAcknowledgedIfNobodyReclaimsIt() throws Exception {
        RedisTaskDispatcher dispatcher = new RedisTaskDispatcher(pool, GROUP, "live", List.of(STREAM), 60_000, 100);
        try (Jedis j = pool.getResource()) {
            StreamEntryID id = enqueue(j);
            whileHandlerBlocked(dispatcher, id, () -> assertEquals(STREAM + ":" + id, dispatcher.releaseActive()));
            assertEquals(0, j.xpending(STREAM, GROUP).getTotal());
            RedisTaskDispatcher rival = new RedisTaskDispatcher(pool, GROUP, "rival", List.of(STREAM), 60_000, 100);
            assertFalse(rival.processNext((redis, stream, entry) -> fail("Already acknowledged")));
        }
    }

    @Test
    void entryReadAfterStopIsReleasedWithoutStartingHandler() throws Exception {
        RedisTaskDispatcher dispatcher = new RedisTaskDispatcher(pool, GROUP, "live", List.of(STREAM), 60_000, 3000);
        ExecutorService caller = Executors.newSingleThreadExecutor();
        try (Jedis j = pool.getResource()) {
            Future<Boolean> processed = caller.submit(() ->
                    dispatcher.processNext((redis, stream, entry) -> fail("Unexpected delivery")));
            // Wait until Redis has actually blocked XREADGROUP before asking the dispatcher to stop.
            assertTimeoutPreemptively(Duration.ofSeconds(2), () -> {
                while (!j.info("clients").contains("blocked_clients:1")) Thread.sleep(10);
            });
            dispatcher.requestStop();
            StreamEntryID id = enqueue(j);
            assertFalse(processed.get(2, TimeUnit.SECONDS));
            assertEquals(1, j.xpending(STREAM, GROUP).getTotal());
            RedisTaskDispatcher rival = new RedisTaskDispatcher(pool, GROUP, "rival", List.of(STREAM), 60_000, 100);
            assertTimeout(Duration.ofSeconds(1), () ->
                    assertTrue(rival.processNext((redis, stream, entry) -> assertEquals(id, entry.getID()))));
            assertEquals(0, j.xpending(STREAM, GROUP).getTotal());
        } finally {
            caller.shutdownNow();
        }
    }

    @Test
    void emptyStreamDoesNotDelayBusyStream() {
        RedisTaskDispatcher dispatcher = twoStreams(2000, null);
        List<StreamEntryID> expected = new ArrayList<>(), received = new ArrayList<>();
        try (Jedis j = pool.getResource()) {
            for (int i = 0; i < 4; i++) expected.add(enqueue(j));
        }
        long start = System.nanoTime();
        for (int i = 0; i < 4; i++) {
            assertTrue(dispatcher.processNext((j, stream, entry) -> {
                assertEquals(STREAM, stream);
                received.add(entry.getID());
            }));
        }
        long elapsedMs = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - start);
        assertEquals(expected, received);
        assertTrue(elapsedMs < 1500, "Four ready messages took " + elapsedMs + " ms");
    }

    @Test
    void arrivalOnSecondStreamIsPickedUpDuringIdleWait() throws Exception {
        RedisTaskDispatcher dispatcher = twoStreams(4000, null);
        ScheduledExecutorService producer = Executors.newSingleThreadScheduledExecutor();
        try {
            List<StreamEntryID> received = new ArrayList<>();
            long start = System.nanoTime();
            Future<StreamEntryID> added = producer.schedule(() -> {
                try (Jedis j = pool.getResource()) {
                    return j.xadd("other", StreamEntryID.NEW_ENTRY, Map.of("value", "late"));
                }
            }, 300, TimeUnit.MILLISECONDS);
            assertTrue(dispatcher.processNext((j, stream, entry) -> {
                assertEquals("other", stream);
                received.add(entry.getID());
            }));
            long elapsedMs = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - start);
            assertEquals(List.of(added.get(1, TimeUnit.SECONDS)), received);
            assertTrue(elapsedMs < 2000, "Second stream waited " + elapsedMs + " ms");
        } finally {
            producer.shutdownNow();
        }
    }

    @Test
    void idleStreamsShareOneBlockTimeout() {
        RedisTaskDispatcher dispatcher = twoStreams(600, null);
        long start = System.nanoTime();
        assertFalse(dispatcher.processNext((j, stream, entry) -> fail("Unexpected message")));
        long elapsedMs = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - start);
        assertTrue(elapsedMs >= 500 && elapsedMs <= 1800, "Idle wait took " + elapsedMs + " ms");
    }

    @Test
    void busyStreamsAlternate() {
        RedisTaskDispatcher dispatcher = twoStreams(2000, null);
        try (Jedis j = pool.getResource()) {
            for (int i = 0; i < 2; i++) {
                enqueue(j);
                j.xadd("other", StreamEntryID.NEW_ENTRY, Map.of("value", "other"));
            }
        }
        List<String> order = new ArrayList<>();
        for (int i = 0; i < 4; i++) {
            assertTrue(dispatcher.processNext((j, stream, entry) -> order.add(stream)));
        }
        assertEquals(List.of(STREAM, "other", STREAM, "other"), order);
    }

    @Test
    void priorityComesBeforeBothRegularStreams() {
        RedisTaskDispatcher dispatcher = twoStreams(2000, PRIORITY);
        try (Jedis j = pool.getResource()) {
            enqueue(j);
            j.xadd("other", StreamEntryID.NEW_ENTRY, Map.of("value", "other"));
            j.xadd(PRIORITY, StreamEntryID.NEW_ENTRY, Map.of("value", "urgent"));
        }
        List<String> order = new ArrayList<>();
        for (int i = 0; i < 3; i++) {
            assertTrue(dispatcher.processNext((j, stream, entry) -> order.add(stream)));
        }
        assertEquals(List.of(PRIORITY, STREAM, "other"), order);
    }

    @Test
    void priorityIsProcessedBeforeRegularAndAckedOnItsOwnStream() {
        StreamEntryID regular, urgent;
        try (Jedis j = pool.getResource()) {
            priorityGroup(j);
            regular = enqueue(j);
            urgent = j.xadd(PRIORITY, StreamEntryID.NEW_ENTRY, Map.of("value", "urgent"));
        }
        RedisTaskDispatcher d = new RedisTaskDispatcher(pool, GROUP, "live", List.of(STREAM), PRIORITY, 300, 10);
        java.util.List<String> order = new java.util.ArrayList<>();
        RedisTaskDispatcher.Handler h = (j, stream, entry) -> order.add(stream + ":" + entry.getID());
        assertTrue(d.processNext(h));
        assertTrue(d.processNext(h));
        assertFalse(d.processNext(h));
        assertEquals(List.of(PRIORITY + ":" + urgent, STREAM + ":" + regular), order);
        try (Jedis j = pool.getResource()) {
            assertEquals(0, j.xpending(PRIORITY, GROUP).getTotal());
            assertEquals(0, j.xpending(STREAM, GROUP).getTotal());
        }
    }

    @Test
    void emptyPriorityFallsBackToRegularQueue() {
        try (Jedis j = pool.getResource()) { priorityGroup(j); enqueue(j); }
        RedisTaskDispatcher d = new RedisTaskDispatcher(pool, GROUP, "live", List.of(STREAM), PRIORITY, 300, 10);
        java.util.List<String> streams = new java.util.ArrayList<>();
        assertTrue(d.processNext((j, stream, entry) -> streams.add(stream)));
        assertEquals(List.of(STREAM), streams);
    }

    @Test
    void priorityReadDoesNotBlock() {
        try (Jedis j = pool.getResource()) { priorityGroup(j); }
        // Regular block is 1s; an empty cycle must cost one regular block, not two.
        RedisTaskDispatcher d = new RedisTaskDispatcher(pool, GROUP, "live", List.of(STREAM), PRIORITY, 300, 1000);
        long t0 = System.nanoTime();
        assertFalse(d.processNext((j, s, e) -> { }));
        assertTrue((System.nanoTime() - t0) / 1_000_000 < 1800);
    }

    @Test
    void staleReclaimedPriorityEntryComesBeforeFreshRegular() throws Exception {
        StreamEntryID stale;
        try (Jedis j = pool.getResource()) {
            priorityGroup(j);
            stale = j.xadd(PRIORITY, StreamEntryID.NEW_ENTRY, Map.of("value", "stale"));
            j.xreadGroup(GROUP, "dead", XReadGroupParams.xReadGroupParams().count(1),
                    Map.of(PRIORITY, StreamEntryID.XREADGROUP_UNDELIVERED_ENTRY));
            enqueue(j);
        }
        Thread.sleep(200);
        RedisTaskDispatcher d = new RedisTaskDispatcher(pool, GROUP, "live", List.of(STREAM), PRIORITY, 150, 10);
        java.util.List<String> order = new java.util.ArrayList<>();
        assertTrue(d.processNext((j, stream, entry) -> order.add(stream + ":" + entry.getID())));
        assertEquals(List.of(PRIORITY + ":" + stale), order);
        try (Jedis j = pool.getResource()) { assertEquals(0, j.xpending(PRIORITY, GROUP).getTotal()); }
    }

    @Test
    void withoutPriorityStreamItIsNeverTouched() {
        try (Jedis j = pool.getResource()) { enqueue(j); }
        RedisTaskDispatcher d = new RedisTaskDispatcher(pool, GROUP, "live", List.of(STREAM), null, 300, 10);
        assertTrue(d.processNext((j, s, e) -> { }));
        try (Jedis j = pool.getResource()) { assertFalse(j.exists(PRIORITY)); }
    }
    @Test
    void missingPriorityGroupDoesNotStallRegularQueueAndIsRecreated() {
        // No priority group: XREADGROUP on it fails with NOGROUP.
        try (Jedis j = pool.getResource()) { enqueue(j); }
        RedisTaskDispatcher d = new RedisTaskDispatcher(pool, GROUP, "live", List.of(STREAM), PRIORITY, 300, 10);
        java.util.List<String> streams = new java.util.ArrayList<>();
        assertTrue(d.processNext((j, stream, entry) -> streams.add(stream)));
        assertEquals(List.of(STREAM), streams);
        try (Jedis j = pool.getResource()) {
            assertTrue(j.exists(PRIORITY));
            j.xadd(PRIORITY, StreamEntryID.NEW_ENTRY, Map.of("value", "urgent"));
        }
        streams.clear();
        assertTrue(d.processNext((j, stream, entry) -> streams.add(stream)));
        assertEquals(List.of(PRIORITY), streams);
    }
}
