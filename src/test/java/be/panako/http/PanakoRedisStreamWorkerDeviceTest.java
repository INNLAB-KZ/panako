package be.panako.http;

import be.panako.strategy.olaf.OlafFingerprint;
import be.panako.strategy.olaf.OlafStrategy;
import be.panako.strategy.olaf.storage.OlafStorageMemory;
import be.panako.util.Config;
import be.panako.util.Key;
import org.junit.jupiter.api.*;
import org.junit.jupiter.api.io.TempDir;
import redis.clients.jedis.*;
import redis.clients.jedis.resps.StreamEntry;

import java.net.ServerSocket;
import java.nio.file.Path;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.locks.ReentrantLock;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

import static org.junit.jupiter.api.Assertions.*;

/**
 * {@code PANAKO_WORKER_MODE=device} through a real redis-server: a chunk of box fingerprints is
 * recognized with monitor windows and the answer reaches {@code panako.device.response}.
 */
class PanakoRedisStreamWorkerDeviceTest {
	private static final String REQ = "panako.device.request";
	private static final String RESP = "panako.device.response";
	private static final String COMPARE_REQ = "panako.device.compare.request";
	private static final String COMPARE_RESP = "panako.device.compare.response";
	private static final String GROUP = "panako-device-workers";
	private static final int TRACK_START = 20;
	private static final int TRACK_END = 75;
	private static final int DURATION = 90;

	private static Process redis;
	private static JedisPool pool;

	@TempDir Path directory;
	private Path track;
	private Path chunk;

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
		for (String p : new String[]{"REDIS_HOST", "REDIS_PORT", "REDIS_BLOCK_MS"}) System.clearProperty(p);
		if (pool != null) pool.close();
		if (redis != null) { redis.destroy(); redis.waitFor(5, TimeUnit.SECONDS); }
	}

	@BeforeEach
	void prepare() throws Exception {
		try (Jedis j = pool.getResource()) { j.flushDB(); }
		Config config = Config.getInstance();
		config.set(Key.OLAF_STORAGE, "MEMORY");
		config.set(Key.OLAF_CACHE_TO_FILE, "FALSE");
		config.set(Key.OLAF_USE_CACHED_PRINTS, "FALSE");
	}

	private void prepareAudio() throws Exception {
		track = directory.resolve("track.wav");
		chunk = directory.resolve("chunk.wav");
		run("ffmpeg", "-v", "error", "-f", "lavfi",
				"-i", "anoisesrc=d=" + (TRACK_END - TRACK_START) + ":c=white:r=16000:s=4242",
				"-ac", "1", "-y", track.toString());
		run("ffmpeg", "-v", "error",
				"-f", "lavfi", "-i", "anoisesrc=d=" + TRACK_START + ":c=pink:r=16000:s=7",
				"-i", track.toString(),
				"-f", "lavfi", "-i", "anoisesrc=d=" + (DURATION - TRACK_END) + ":c=brown:r=16000:s=9",
				"-filter_complex", "[0][1][2]concat=n=3:v=0:a=1",
				"-ac", "1", "-ar", "16000", "-y", chunk.toString());
	}

	@AfterEach
	void clearCatalog() {
		OlafStorageMemory.getInstance().clear();
	}

	@Test
	void chunkOfBoxPrintsIsRecognizedFromTheRequestAlone() throws Exception {
		prepareAudio();
		OlafStrategy strategy = new OlafStrategy();
		strategy.store(track.toString(), track.getFileName().toString());
		List<OlafFingerprint> prints = strategy.toFingerprints(chunk.toString());
		assertFalse(prints.isEmpty());

		StringBuilder body = new StringBuilder("{\"chunk_id\":\"chunk-1\",\"recording_id\":\"rec-1\","
				+ "\"device_id\":\"dev-1\",\"offset_seconds\":120.5,\"prints\":[");
		for (int i = 0; i < prints.size(); i++) {
			if (i > 0) body.append(',');
			body.append('[').append(prints.get(i).hash()).append(',').append(prints.get(i).t1).append(']');
		}
		body.append("]}");

		String value = roundTrip(strategy, "chunk-1", body.toString());
		assertTrue(value.startsWith("{\"chunk_id\":\"chunk-1\",\"recording_id\":\"rec-1\",\"device_id\":\"dev-1\","
				+ "\"offset_seconds\":120.5,"), value);
		assertTrue(value.contains("\"source\":\"device\""), value);
		assertTrue(value.contains("\"status\":\"ok\""), value);
		assertTrue(value.contains("\"prints_count\":" + prints.size()), value);
		assertTrue(value.contains("\"unique_tracks_count\":1"), value);
		assertEquals(DURATION, number(value, "duration_seconds"), 1.0);
		assertEquals(TRACK_START, number(value, "query_start_seconds"), 2.0);
		assertEquals(TRACK_END, number(value, "query_end_seconds"), 2.0);
	}

	@Test
	void badChunkGetsAnErrorWithItsIds() throws Exception {
		String value = roundTrip(new OlafStrategy(), "chunk-2",
				"{\"chunk_id\":\"chunk-2\",\"recording_id\":\"rec-2\",\"prints\":[[1]]}");
		assertTrue(value.startsWith("{\"status\":\"error\",\"chunk_id\":\"chunk-2\",\"recording_id\":\"rec-2\","), value);
		assertTrue(value.contains("Bad print at index 0"), value);
	}

	@Test
	void compareUsesTheBodyRequestIdAndTheDeviceGroup() throws Exception {
		OlafStorageMemory storage = OlafStorageMemory.getInstance();
		storage.storeMetadata(123, "FRX282511765.mp3", 10, 3);
		for (int i = 1; i <= 3; i++) storage.addToStoreQueue(10 * i, 123, i);
		String value = roundTrip(new OlafStrategy(), COMPARE_REQ, COMPARE_RESP, "transport-key", "compare-1",
				"{\"request_id\":\"compare-1\",\"references\":[{\"identifier\":123}],\"prints\":[[10,1],[20,2],[30,3]]}");
		assertTrue(value.startsWith("{\"status\":\"ok\",\"request_id\":\"compare-1\""), value);
		assertTrue(value.contains("\"time_factor\":1.000,\"hits\":3"), value);
		try (Jedis j = pool.getResource()) {
			assertEquals(0, j.xpending(COMPARE_REQ, GROUP).getTotal());
			assertEquals(0, j.xlen(RESP));
		}
	}

	@Test
	void missingCompareIdGetsAnErrorAndIsAcknowledged() throws Exception {
		String value = roundTrip(new OlafStrategy(), COMPARE_REQ, COMPARE_RESP, "fallback", "fallback",
				"{\"references\":[{\"identifier\":1}],\"prints\":[[1,2]]}");
		assertEquals("{\"status\":\"error\",\"request_id\":null,\"error\":\"Missing 'request_id'\"}", value);
		try (Jedis j = pool.getResource()) {
			assertEquals(0, j.xpending(COMPARE_REQ, GROUP).getTotal());
		}
	}

	@Test
	void configuredStreamsPreserveTheRequestIdOnValidationErrors() throws Exception {
		System.setProperty("PANAKO_DEVICE_COMPARE_REQUEST_STREAM", "custom.request");
		System.setProperty("PANAKO_DEVICE_COMPARE_RESPONSE_STREAM", "custom.response");
		try {
			String value = roundTrip(new OlafStrategy(), "custom.request", "custom.response", "fallback", "id-7",
					"{\"prints\":[],\"request_id\":\"id-\\u0037\"}");
			assertEquals("{\"status\":\"error\",\"request_id\":\"id-7\",\"error\":\"Empty 'prints'\"}", value);
			try (Jedis j = pool.getResource()) {
				assertEquals(0, j.xpending("custom.request", GROUP).getTotal());
				assertFalse(j.exists(COMPARE_REQ));
			}
		} finally {
			System.clearProperty("PANAKO_DEVICE_COMPARE_REQUEST_STREAM");
			System.clearProperty("PANAKO_DEVICE_COMPARE_RESPONSE_STREAM");
		}
	}

	@Test
	void failedComparePublicationLeavesTheRequestPending() throws Exception {
		PanakoRedisStreamWorker worker = new PanakoRedisStreamWorker(new OlafStrategy(), new ReentrantLock(), 10, "device");
		Thread thread = new Thread(worker, "compare-publication-test");
		thread.setDaemon(true);
		try (Jedis j = pool.getResource()) {
			j.set(COMPARE_RESP, "wrong type for XADD");
			j.xadd(COMPARE_REQ, StreamEntryID.NEW_ENTRY, Map.of("key", "bad", "value", "{}"));
			thread.start();
			assertTimeoutPreemptively(Duration.ofSeconds(5), () -> {
				while (!j.info("errorstats").contains("errorstat_WRONGTYPE")) Thread.sleep(20);
			});
		} finally {
			worker.stop();
			thread.interrupt();
			thread.join(8000);
		}
		try (Jedis j = pool.getResource()) {
			assertEquals(1, j.xpending(COMPARE_REQ, GROUP).getTotal());
		}
	}

	@Test
	void otherWorkerModesNeverSubscribeToComparisons() {
		for (String mode : List.of("stage1", "refine")) {
			PanakoRedisStreamWorker worker = new PanakoRedisStreamWorker(new OlafStrategy(), new ReentrantLock(), 10, mode);
			try (Jedis j = pool.getResource()) {
				// Subscriptions create their groups with MKSTREAM in the constructor.
				assertFalse(j.exists(COMPARE_REQ), mode);
			} finally {
				worker.stop();
			}
		}
	}

	private String roundTrip(OlafStrategy strategy, String key, String task) throws Exception {
		return roundTrip(strategy, REQ, RESP, key, key, task);
	}

	private String roundTrip(OlafStrategy strategy, String request, String response, String key,
							 String expectedKey, String task) throws Exception {
		PanakoRedisStreamWorker worker = new PanakoRedisStreamWorker(strategy, new ReentrantLock(), 10, "device");
		Thread thread = new Thread(worker, "device-test-worker");
		thread.setDaemon(true);
		thread.start();
		try {
			try (Jedis j = pool.getResource()) {
				j.xadd(request, StreamEntryID.NEW_ENTRY, Map.of("key", key, "value", task));
			}
			long deadline = System.currentTimeMillis() + 60000;
			while (System.currentTimeMillis() < deadline) {
				try (Jedis j = pool.getResource()) {
					List<StreamEntry> r = j.xrange(response, (StreamEntryID) null, (StreamEntryID) null);
					if (!r.isEmpty()) {
						assertEquals(expectedKey, r.get(0).getFields().get("key"));
						return r.get(0).getFields().get("value");
					}
				}
				Thread.sleep(50);
			}
			fail("No device response for " + key);
			return null;
		} finally {
			worker.stop();
			thread.join(8000);
		}
	}

	private static double number(String json, String field) {
		Matcher m = Pattern.compile("\"" + field + "\":([0-9.]+)").matcher(json);
		assertTrue(m.find(), field + " missing in " + json);
		return Double.parseDouble(m.group(1));
	}

	private static void run(String... command) throws Exception {
		Process process = new ProcessBuilder(command).redirectErrorStream(true).start();
		String output = new String(process.getInputStream().readAllBytes());
		assertEquals(0, process.waitFor(), output);
	}
}
