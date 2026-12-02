package be.panako.http;

import org.junit.jupiter.api.*;
import redis.clients.jedis.*;
import redis.clients.jedis.resps.StreamEntry;

import java.net.ServerSocket;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.locks.ReentrantLock;

import static org.junit.jupiter.api.Assertions.*;

/** Worker-level wiring of the opt-in priority Stage-1 stream (real redis-server, no audio needed). */
class PanakoRedisStreamWorkerPriorityTest {
    private static Process redis;
    private static JedisPool pool;
    private static final String REQ = "panako.monitor.request";
    private static final String RESP = "panako.monitor.response";
    private static final String PRIO = "panako.monitor.priority.request";
    private static final String REFINE_REQ = "panako.monitor.refine.request";
    private static final String[] PROPS = {"REDIS_HOST", "REDIS_PORT", "REDIS_BLOCK_MS", "PANAKO_PRIORITY_ENABLED"};

    @BeforeAll
    static void startRedis() throws Exception {
        int port;
        try (ServerSocket socket = new ServerSocket(0)) { port = socket.getLocalPort(); }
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
        System.setProperty("REDIS_HOST", "127.0.0.1");
        System.setProperty("REDIS_PORT", String.valueOf(port));
        System.setProperty("REDIS_BLOCK_MS", "100");
    }

    @AfterAll
    static void stopRedis() throws Exception {
        for (String p : PROPS) System.clearProperty(p);
        if (pool != null) pool.close();
        if (redis != null) { redis.destroy(); redis.waitFor(5, TimeUnit.SECONDS); }
    }

    @BeforeEach
    void reset() {
        System.clearProperty("PANAKO_PRIORITY_ENABLED");
        try (Jedis j = pool.getResource()) { j.flushDB(); }
    }

    private static String task(String id) {
        return "{\"recording_id\":\"" + id + "\",\"audio_url\":null,\"filename\":null,\"segments\":null}";
    }

    private void xadd(String stream, String id) {
        try (Jedis j = pool.getResource()) {
            j.xadd(stream, StreamEntryID.NEW_ENTRY, Map.of("key", id, "value", task(id)));
        }
    }

    private List<StreamEntry> responses(int expected) throws Exception {
        long deadline = System.currentTimeMillis() + 8000;
        while (System.currentTimeMillis() < deadline) {
            try (Jedis j = pool.getResource()) {
                List<StreamEntry> r = j.xrange(RESP, (StreamEntryID) null, (StreamEntryID) null);
                if (r.size() >= expected) return r;
            }
            Thread.sleep(50);
        }
        try (Jedis j = pool.getResource()) { return j.xrange(RESP, (StreamEntryID) null, (StreamEntryID) null); }
    }

    private PanakoRedisStreamWorker start(String mode, Thread[] holder) {
        PanakoRedisStreamWorker w = new PanakoRedisStreamWorker(null, new ReentrantLock(), 10, mode);
        Thread t = new Thread(w, "test-worker");
        t.setDaemon(true);
        t.start();
        holder[0] = t;
        return w;
    }

    private void shutdown(PanakoRedisStreamWorker w, Thread[] holder) throws Exception {
        w.stop();
        holder[0].join(8000);
    }

    @Test
    void enabledStage1ReadsPriorityFirstRespondsWithErrorAndAcks() throws Exception {
        System.setProperty("PANAKO_PRIORITY_ENABLED", "true");
        // Group is created at construction (XGROUP CREATE ... 0 MKSTREAM), so entries added before start are seen.
        Thread[] h = new Thread[1];
        PanakoRedisStreamWorker w = new PanakoRedisStreamWorker(null, new ReentrantLock(), 10, "stage1");
        xadd(REQ, "regular-1");
        xadd(PRIO, "urgent-1");
        Thread t = new Thread(w); t.setDaemon(true); t.start(); h[0] = t;
        try {
            List<StreamEntry> r = responses(2);
            assertEquals(2, r.size());
            assertEquals("urgent-1", r.get(0).getFields().get("key"));
            assertEquals("regular-1", r.get(1).getFields().get("key"));
            // Missing audio_url -> status:"error", same format as regular Stage 1.
            assertTrue(r.get(0).getFields().get("value").contains("\"status\":\"error\""));
            assertTrue(r.get(0).getFields().get("value").contains("\"recording_id\":\"urgent-1\""));
            Thread.sleep(200);
            try (Jedis j = pool.getResource()) {
                assertEquals(0, j.xpending(PRIO, "panako-workers").getTotal());
                assertEquals(0, j.xpending(REQ, "panako-workers").getTotal());
            }
        } finally { shutdown(w, h); }
    }

    @Test
    void flagFalseNeverTouchesPriorityStream() throws Exception {
        // Another actor owns the priority stream and its group; this worker must not read from it.
        try (Jedis j = pool.getResource()) { j.xgroupCreate(PRIO, "panako-workers", new StreamEntryID(0, 0), true); }
        xadd(PRIO, "urgent-1");
        Thread[] h = new Thread[1];
        PanakoRedisStreamWorker w = start("stage1", h);
        xadd(REQ, "regular-1");
        try {
            List<StreamEntry> r = responses(1);
            assertEquals(1, r.size());
            assertEquals("regular-1", r.get(0).getFields().get("key"));
            Thread.sleep(300);
            try (Jedis j = pool.getResource()) {
                assertEquals(0, j.xpending(PRIO, "panako-workers").getTotal());
                assertEquals(1, j.xlen(PRIO));
                assertEquals(1, responses(1).size());
            }
        } finally { shutdown(w, h); }
    }

    @Test
    void flagFalseDoesNotCreateGroupOrStream() throws Exception {
        Thread[] h = new Thread[1];
        PanakoRedisStreamWorker w = start("stage1", h);
        xadd(REQ, "regular-1");
        try {
            assertEquals(1, responses(1).size());
            try (Jedis j = pool.getResource()) { assertFalse(j.exists(PRIO)); }
        } finally { shutdown(w, h); }
    }

    @Test
    void refineModeIgnoresFlag() throws Exception {
        System.setProperty("PANAKO_PRIORITY_ENABLED", "true");
        Thread[] h = new Thread[1];
        PanakoRedisStreamWorker w = start("refine", h);
        try {
            Thread.sleep(400);
            try (Jedis j = pool.getResource()) { assertFalse(j.exists(PRIO)); }
        } finally { shutdown(w, h); }
    }
}
