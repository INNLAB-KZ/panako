package be.panako.http;

import be.panako.strategy.QueryResultHandler;
import be.panako.strategy.olaf.OlafFingerprint;
import be.panako.strategy.olaf.OlafStrategy;
import be.panako.util.Config;
import be.panako.util.Key;
import org.junit.jupiter.api.*;
import redis.clients.jedis.*;
import redis.clients.jedis.params.XAutoClaimParams;
import redis.clients.jedis.params.XReadGroupParams;
import redis.clients.jedis.resps.StreamEntry;

import java.net.ServerSocket;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.locks.ReentrantLock;

import static org.junit.jupiter.api.Assertions.*;

class PanakoRedisStreamWorkerShutdownTest {
	private static final String REQUEST = "panako.device.request";
	private static final String RESPONSE = "panako.device.response";
	private static final String GROUP = "panako-device-workers";
	private static final long CLAIM_IDLE_MS = 600_000;
	private static Process redis;
	private static JedisPool pool;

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
		System.setProperty("REDIS_BLOCK_MS", "4000");
		System.setProperty("REDIS_CLAIM_IDLE_MS", String.valueOf(CLAIM_IDLE_MS));
	}

	@AfterAll
	static void stopRedis() throws Exception {
		for (String p : new String[]{"REDIS_HOST", "REDIS_PORT", "REDIS_BLOCK_MS", "REDIS_CLAIM_IDLE_MS"}) {
			System.clearProperty(p);
		}
		if (pool != null) pool.close();
		if (redis != null) { redis.destroy(); redis.waitFor(5, TimeUnit.SECONDS); }
	}

	@BeforeEach
	void prepare() {
		try (Jedis j = pool.getResource()) { j.flushDB(); }
		Config.getInstance();
		Config.set(Key.OLAF_STORAGE, "MEMORY");
		Config.set(Key.OLAF_CACHE_TO_FILE, "FALSE");
		Config.set(Key.OLAF_USE_CACHED_PRINTS, "FALSE");
	}

	private StreamEntryID enqueue(Jedis j) {
		return j.xadd(REQUEST, StreamEntryID.NEW_ENTRY, Map.of("key", "chunk-1",
				"value", "{\"chunk_id\":\"chunk-1\",\"prints\":[[10,1],[20,2]]}"));
	}

	@Test
	void idleDeviceWorkerStopsPromptlyAndLeavesNewRequestsUndelivered() throws Exception {
		PanakoRedisStreamWorker worker = new PanakoRedisStreamWorker(new OlafStrategy(), new ReentrantLock(), 10, "device");
		Thread thread = new Thread(worker, "idle-device-worker");
		thread.setDaemon(true);
		thread.start();
		try (Jedis j = pool.getResource()) {
			assertTimeoutPreemptively(Duration.ofSeconds(5), () -> {
				while (!j.info("clients").contains("blocked_clients:1")) Thread.sleep(10);
			});
			assertTimeout(Duration.ofSeconds(2), () ->
					assertEquals(0, PanakoRedisStreamWorker.shutdownAll(List.of(worker), 5000)));
			thread.join(1000);
			assertFalse(thread.isAlive());
			StreamEntryID id = enqueue(j);
			assertEquals(0, j.xpending(REQUEST, GROUP).getTotal());
			assertEquals(id, j.xreadGroup(GROUP, "rival", XReadGroupParams.xReadGroupParams().count(1),
					Map.of(REQUEST, StreamEntryID.XREADGROUP_UNDELIVERED_ENTRY)).get(0).getValue().get(0).getID());
		} finally {
			worker.stop();
			thread.join(5000);
		}
	}

	@Test
	void busyDeviceWorkerReleasesTaskAtDeadlineAndCannotAckAnotherConsumersEntry() throws Exception {
		CountDownLatch entered = new CountDownLatch(1), finish = new CountDownLatch(1);
		OlafStrategy strategy = new OlafStrategy() {
			@Override
			public void queryPrints(String path, List<OlafFingerprint> prints, int maxResults,
									Set<Integer> avoid, QueryResultHandler handler) {
				entered.countDown();
				try { assertTrue(finish.await(10, TimeUnit.SECONDS)); }
				catch (InterruptedException e) { throw new RuntimeException(e); }
			}
		};
		PanakoRedisStreamWorker worker = new PanakoRedisStreamWorker(strategy, new ReentrantLock(), 10, "device");
		Thread thread = new Thread(worker, "busy-device-worker");
		thread.setDaemon(true);
		try (Jedis j = pool.getResource()) {
			StreamEntryID id = enqueue(j);
			thread.start();
			assertTrue(entered.await(5, TimeUnit.SECONDS));
			long start = System.nanoTime();
			assertEquals(1, PanakoRedisStreamWorker.shutdownAll(List.of(worker), 300));
			long elapsedMs = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - start);
			assertTrue(elapsedMs >= 250 && elapsedMs < 2000, "Shutdown took " + elapsedMs + " ms");
			List<StreamEntry> claimed = j.xautoclaim(REQUEST, GROUP, "rival", CLAIM_IDLE_MS,
					new StreamEntryID(0, 0), XAutoClaimParams.xAutoClaimParams().count(1)).getValue();
			assertEquals(1, claimed.size());
			assertEquals(id, claimed.get(0).getID());
			finish.countDown();
			thread.join(5000);
			assertFalse(thread.isAlive());
			assertEquals(1, j.xlen(RESPONSE));
			assertEquals(1, j.xpending(REQUEST, GROUP).getTotal());
			assertTrue(j.xpending(REQUEST, GROUP).getConsumerMessageCount().containsKey("rival"));
		} finally {
			finish.countDown();
			worker.stop();
			thread.join(5000);
		}
	}

	@Test
	void workerThatHasNeverRunIsAlreadyStopped() throws Exception {
		PanakoRedisStreamWorker worker = new PanakoRedisStreamWorker(new OlafStrategy(), new ReentrantLock(), 10, "device");
		try {
			assertTrue(worker.awaitStopped(0));
		} finally {
			worker.stop();
		}
	}
}
