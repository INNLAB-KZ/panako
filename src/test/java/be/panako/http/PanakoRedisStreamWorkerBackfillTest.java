package be.panako.http;

import be.panako.strategy.olaf.OlafStrategy;
import be.panako.strategy.olaf.storage.OlafStorageMemory;
import be.panako.strategy.olaf.storage.OlafUnmatchedStorageMemory;
import be.panako.util.Config;
import be.panako.util.Key;
import com.sun.net.httpserver.HttpServer;
import org.junit.jupiter.api.*;
import org.junit.jupiter.api.io.TempDir;
import redis.clients.jedis.*;
import redis.clients.jedis.resps.StreamEntry;

import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.EnumMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.locks.ReentrantLock;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

import static org.junit.jupiter.api.Assertions.*;

/**
 * Store, backfill request and backfill result through a real redis-server, with the
 * track served over local HTTP and an in-memory catalog and cold table.
 */
class PanakoRedisStreamWorkerBackfillTest {
	private static final String STORE_REQ = "panako-store-requests";
	private static final String STORE_RESP = "panako-store-results";
	private static final String BACKFILL_REQ = "panako.backfill.request";
	private static final String BACKFILL_RESP = "panako.backfill.response";
	private static final Key[] KEYS = {Key.UNMATCHED_ENABLED, Key.UNMATCHED_CLICKHOUSE_URL, Key.BACKFILL_ENABLED,
			Key.KAFKA_MODE, Key.OLAF_STORAGE, Key.OLAF_CACHE_TO_FILE, Key.OLAF_USE_CACHED_PRINTS};

	private static Process redis;
	private static JedisPool pool;
	private static final Map<Key, String> previous = new EnumMap<>(Key.class);

	@TempDir Path directory;
	private HttpServer http;
	private String baseUrl;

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
		for (Key key : KEYS) previous.put(key, Config.get(key));
	}

	@AfterAll
	static void stopRedis() throws Exception {
		for (String p : new String[]{"REDIS_HOST", "REDIS_PORT", "REDIS_BLOCK_MS"}) System.clearProperty(p);
		previous.forEach(Config::set);
		if (pool != null) pool.close();
		if (redis != null) { redis.destroy(); redis.waitFor(5, TimeUnit.SECONDS); }
	}

	@BeforeEach
	void prepare() throws Exception {
		try (Jedis j = pool.getResource()) { j.flushDB(); }
		Config.set(Key.OLAF_STORAGE, "MEMORY");
		Config.set(Key.OLAF_CACHE_TO_FILE, "FALSE");
		Config.set(Key.OLAF_USE_CACHED_PRINTS, "FALSE");
		Config.set(Key.KAFKA_MODE, "STORE");
		Config.set(Key.UNMATCHED_ENABLED, "TRUE");
		Config.set(Key.UNMATCHED_CLICKHOUSE_URL, "jdbc:ch://127.0.0.1:1/unused");
		Config.set(Key.BACKFILL_ENABLED, "TRUE");
		Config.set(Key.BACKFILL_ROLE, "BOTH");
		Config.set(Key.BACKFILL_BATCH_SECONDS, "0");
		Config.set(Key.BACKFILL_BATCH_SIZE, "50");
		http = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
		http.createContext("/", exchange -> {
			Path file = directory.resolve(exchange.getRequestURI().getPath().substring(1));
			byte[] bytes = Files.readAllBytes(file);
			exchange.getResponseHeaders().add("Content-Type", "audio/wav");
			exchange.sendResponseHeaders(200, bytes.length);
			exchange.getResponseBody().write(bytes);
			exchange.close();
		});
		http.start();
		baseUrl = "http://127.0.0.1:" + http.getAddress().getPort() + "/";
	}

	@AfterEach
	void cleanUp() {
		http.stop(0);
		OlafStorageMemory.getInstance().clear();
	}

	@Test
	void newTrackIsFoundInColdRecordingAfterStoreAndDuplicateStoreDoesNotRepeat() throws Exception {
		Path track = directory.resolve("DEA000000001.wav");
		run("ffmpeg", "-v", "error", "-f", "lavfi", "-i", "anoisesrc=d=60:c=white:r=16000:s=4242",
				"-ac", "1", "-y", track.toString());
		Path recording = directory.resolve("recording.wav");
		run("ffmpeg", "-v", "error",
				"-f", "lavfi", "-i", "anoisesrc=d=40:c=pink:r=16000:s=7",
				"-i", track.toString(),
				"-f", "lavfi", "-i", "anoisesrc=d=40:c=brown:r=16000:s=9",
				"-filter_complex", "[0][1][2]concat=n=3:v=0:a=1",
				"-ac", "1", "-ar", "16000", "-y", recording.toString());
		OlafUnmatchedStorageMemory storage = new OlafUnmatchedStorageMemory();
		storage.insertCold("rec-A", new OlafStrategy().toFingerprints(recording.toString()));

		PanakoRedisStreamWorker worker = new PanakoRedisStreamWorker(new OlafStrategy(), new ReentrantLock(), 50,
				"stage1", new UnmatchedFingerprints(() -> Optional.of(storage)));
		Thread thread = new Thread(worker, "backfill-test-worker");
		thread.setDaemon(true);
		thread.start();
		try {
			String store = "{\"audio_url\":\"" + baseUrl + "DEA000000001.wav\",\"filename\":\"DEA000000001.wav\","
					+ "\"request_id\":\"req-1\"}";
			xadd(STORE_REQ, "req-1", store);
			String stored = await(STORE_RESP, 1).get(0);
			assertTrue(stored.contains("\"status\":\"ok\""), stored);

			String result = await(BACKFILL_RESP, 1).get(0);
			assertTrue(result.contains("\"status\":\"ok\""), result);
			assertTrue(result.contains("\"isrc\":\"DEA000000001\""), result);
			assertTrue(result.contains("\"matches_count\":1"), result);
			assertTrue(result.contains("\"recording_id\":\"rec-A\""), result);
			assertEquals(40, number(result, "query_start_seconds"), 2.0);
			assertEquals(100, number(result, "query_end_seconds"), 2.0);
			assertEquals(0, number(result, "match_start_seconds"), 2.0);

			// A second store of the same file is not new: no second backfill request.
			xadd(STORE_REQ, "req-2", store.replace("req-1", "req-2"));
			String again = await(STORE_RESP, 2).get(1);
			assertFalse(again.contains("\"status\":\"ok\""), again);
			Thread.sleep(300);
			try (Jedis j = pool.getResource()) { assertEquals(1, j.xlen(BACKFILL_REQ)); }

			// A track found nowhere publishes nothing: the next response is the error below.
			Path other = directory.resolve("DEA000000002.wav");
			run("ffmpeg", "-v", "error", "-f", "lavfi", "-i", "anoisesrc=d=60:c=white:r=16000:s=999",
					"-ac", "1", "-y", other.toString());
			xadd(BACKFILL_REQ, "78", "{\"resource_id\":78,\"isrc\":\"DEA000000002\",\"filename\":\"DEA000000002.wav\","
					+ "\"audio_url\":\"" + baseUrl + "DEA000000002.wav\"}");

			// A request without audio names the track in its error.
			xadd(BACKFILL_REQ, "77", "{\"resource_id\":77,\"isrc\":\"X\",\"filename\":\"x.wav\"}");
			String error = await(BACKFILL_RESP, 2).get(1);
			assertTrue(error.contains("\"status\":\"error\""), error);
			assertTrue(error.contains("\"resource_id\":77"), error);
			Thread.sleep(300);
			try (Jedis j = pool.getResource()) { assertEquals(2, j.xlen(BACKFILL_RESP), "no message for the empty result"); }
		} finally {
			worker.stop();
			thread.join(8000);
		}
	}

	@Test
	void dedicatedBackfillWorkerHandlesRequestsPublishedByStoreWorker() throws Exception {
		Path track = directory.resolve("DEA000000003.wav");
		run("ffmpeg", "-v", "error", "-f", "lavfi", "-i", "anoisesrc=d=60:c=white:r=16000:s=4243",
				"-ac", "1", "-y", track.toString());
		Path recording = directory.resolve("recording-split.wav");
		run("ffmpeg", "-v", "error",
				"-f", "lavfi", "-i", "anoisesrc=d=40:c=pink:r=16000:s=17",
				"-i", track.toString(),
				"-filter_complex", "[0][1]concat=n=2:v=0:a=1",
				"-ac", "1", "-ar", "16000", "-y", recording.toString());
		OlafUnmatchedStorageMemory storage = new OlafUnmatchedStorageMemory();
		storage.insertCold("rec-B", new OlafStrategy().toFingerprints(recording.toString()));

		Config.set(Key.BACKFILL_ROLE, "PUBLISH");
		PanakoRedisStreamWorker storeWorker = new PanakoRedisStreamWorker(new OlafStrategy(), new ReentrantLock(), 50,
				"stage1", new UnmatchedFingerprints(() -> Optional.of(storage)));
		Thread storeThread = new Thread(storeWorker, "store-only-worker");
		storeThread.setDaemon(true);
		storeThread.start();
		Thread backfillThread = null;
		PanakoRedisStreamWorker backfillWorker = null;
		try {
			String store = "{\"audio_url\":\"" + baseUrl + "DEA000000003.wav\",\"filename\":\"DEA000000003.wav\","
					+ "\"request_id\":\"req-9\"}";
			xadd(STORE_REQ, "req-9", store);
			assertTrue(await(STORE_RESP, 1).get(0).contains("\"status\":\"ok\""));
			await(BACKFILL_REQ, 1);
			// The store worker publishes but never consumes: no result yet.
			Thread.sleep(1500);
			try (Jedis j = pool.getResource()) { assertEquals(0, j.xlen(BACKFILL_RESP)); }

			Config.set(Key.BACKFILL_ROLE, "CONSUME");
			backfillWorker = new PanakoRedisStreamWorker(new OlafStrategy(), new ReentrantLock(), 50,
					"stage1", new UnmatchedFingerprints(() -> Optional.of(storage)));
			backfillThread = new Thread(backfillWorker, "backfill-only-worker");
			backfillThread.setDaemon(true);
			backfillThread.start();
			String result = await(BACKFILL_RESP, 1).get(0);
			assertTrue(result.contains("\"recording_id\":\"rec-B\""), result);
			assertEquals(40, number(result, "query_start_seconds"), 2.0);

			// The backfill-only worker does not take store requests.
			xadd(STORE_REQ, "req-10", store.replace("req-9", "req-10"));
			assertEquals(2, await(STORE_RESP, 2).size());
		} finally {
			storeWorker.stop();
			if (backfillWorker != null) backfillWorker.stop();
			storeThread.join(8000);
			if (backfillThread != null) backfillThread.join(8000);
		}
	}

	@Test
	void batchWorkerAnswersEveryRequestOfABatchWithOneSearch() throws Exception {
		Path a = directory.resolve("DEA000000011.wav");
		Path b = directory.resolve("DEA000000012.wav");
		Path absent = directory.resolve("DEA000000013.wav");
		run("ffmpeg", "-v", "error", "-f", "lavfi", "-i", "anoisesrc=d=60:c=white:r=16000:s=111", "-ac", "1", "-y", a.toString());
		run("ffmpeg", "-v", "error", "-f", "lavfi", "-i", "anoisesrc=d=60:c=white:r=16000:s=222", "-ac", "1", "-y", b.toString());
		run("ffmpeg", "-v", "error", "-f", "lavfi", "-i", "anoisesrc=d=60:c=white:r=16000:s=333", "-ac", "1", "-y", absent.toString());
		Path recording = directory.resolve("recording-batch.wav");
		run("ffmpeg", "-v", "error",
				"-f", "lavfi", "-i", "anoisesrc=d=30:c=pink:r=16000:s=27",
				"-i", a.toString(),
				"-f", "lavfi", "-i", "anoisesrc=d=20:c=brown:r=16000:s=29",
				"-i", b.toString(),
				"-filter_complex", "[0][1][2][3]concat=n=4:v=0:a=1",
				"-ac", "1", "-ar", "16000", "-y", recording.toString());
		OlafUnmatchedStorageMemory storage = new OlafUnmatchedStorageMemory();
		storage.insertCold("rec-C", new OlafStrategy().toFingerprints(recording.toString()));

		Config.set(Key.BACKFILL_ROLE, "CONSUME");
		Config.set(Key.BACKFILL_BATCH_SECONDS, "4");
		for (int i = 1; i <= 3; i++) {
			String isrc = "DEA00000001" + i;
			xadd(BACKFILL_REQ, String.valueOf(i), "{\"resource_id\":" + i + ",\"isrc\":\"" + isrc + "\",\"filename\":\""
					+ isrc + ".wav\",\"audio_url\":\"" + baseUrl + isrc + ".wav\"}");
		}
		xadd(BACKFILL_REQ, "4", "{\"resource_id\":4,\"isrc\":\"X\",\"filename\":\"x.wav\"}");

		PanakoRedisStreamWorker worker = new PanakoRedisStreamWorker(new OlafStrategy(), new ReentrantLock(), 50,
				"stage1", new UnmatchedFingerprints(() -> Optional.of(storage)));
		Thread thread = new Thread(worker, "backfill-batch-worker");
		thread.setDaemon(true);
		thread.start();
		try {
			List<String> results = await(BACKFILL_RESP, 3);
			String all = String.join("\n", results);
			assertTrue(all.contains("\"resource_id\":4") && all.contains("\"status\":\"error\""), all);
			String foundA = results.stream().filter(r -> r.contains("\"resource_id\":1,")).findFirst().orElseThrow();
			String foundB = results.stream().filter(r -> r.contains("\"resource_id\":2,")).findFirst().orElseThrow();
			assertEquals(30, number(foundA, "query_start_seconds"), 2.0);
			assertEquals(110, number(foundB, "query_start_seconds"), 2.0);
			Thread.sleep(500);
			try (Jedis j = pool.getResource()) {
				assertEquals(3, j.xlen(BACKFILL_RESP), "the absent track publishes nothing");
				assertEquals(0, j.xpending(BACKFILL_REQ, "panako-workers").getTotal(), "every batch entry is acknowledged");
			}
		} finally {
			worker.stop();
			thread.join(8000);
		}
	}

	@Test
	void failedBatchSearchIsRetriedBeforeAnErrorIsPublished() throws Exception {
		Path track = directory.resolve("DEA000000021.wav");
		run("ffmpeg", "-v", "error", "-f", "lavfi", "-i", "anoisesrc=d=20:c=white:r=16000:s=21", "-ac", "1", "-y", track.toString());
		OlafUnmatchedStorageMemory memory = new OlafUnmatchedStorageMemory();
		be.panako.strategy.olaf.storage.OlafUnmatchedStorage failing = new be.panako.strategy.olaf.storage.OlafUnmatchedStorage() {
			@Override public void insertHot(String r, List<be.panako.strategy.olaf.OlafFingerprint> p) { }
			@Override public List<be.panako.strategy.olaf.OlafFingerprint> readHot(String r) { return List.of(); }
			@Override public void insertCold(String r, List<be.panako.strategy.olaf.OlafFingerprint> p) { }
			@Override public List<ColdHit> findCold(java.util.Collection<Long> h) { return List.of(); }
			@Override public void findColdBatch(List<BatchPrint> prints, int maxPerHash, int binBlocks, int minHits,
												int spanBins, java.util.function.Consumer<List<BatchHit>> perTrack) {
				throw new IllegalStateException("Read timed out");
			}
		};
		Config.set(Key.BACKFILL_ROLE, "CONSUME");
		Config.set(Key.BACKFILL_BATCH_SECONDS, "1");
		xadd(BACKFILL_REQ, "21", "{\"resource_id\":21,\"isrc\":\"DEA000000021\",\"filename\":\"DEA000000021.wav\","
				+ "\"audio_url\":\"" + baseUrl + "DEA000000021.wav\"}");
		PanakoRedisStreamWorker worker = new PanakoRedisStreamWorker(new OlafStrategy(), new ReentrantLock(), 50,
				"stage1", new UnmatchedFingerprints(() -> Optional.of(failing)));
		Thread thread = new Thread(worker, "backfill-retry-worker");
		thread.setDaemon(true);
		thread.start();
		try {
			String error = await(BACKFILL_RESP, 1).get(0);
			assertTrue(error.contains("\"status\":\"error\"") && error.contains("\"resource_id\":21"), error);
			Thread.sleep(500);
			try (Jedis j = pool.getResource()) {
				assertEquals(3, j.xlen(BACKFILL_REQ), "original request plus two retries");
				assertEquals(1, j.xlen(BACKFILL_RESP), "one error after the last attempt only");
				assertEquals(0, j.xpending(BACKFILL_REQ, "panako-workers").getTotal());
			}
		} finally {
			worker.stop();
			thread.join(8000);
		}
	}

	private static void xadd(String stream, String key, String value) {
		try (Jedis j = pool.getResource()) {
			j.xadd(stream, StreamEntryID.NEW_ENTRY, Map.of("key", key, "value", value));
		}
	}

	private static List<String> await(String stream, int count) throws Exception {
		long deadline = System.currentTimeMillis() + 60000;
		while (System.currentTimeMillis() < deadline) {
			try (Jedis j = pool.getResource()) {
				List<StreamEntry> r = j.xrange(stream, (StreamEntryID) null, (StreamEntryID) null);
				if (r.size() >= count) {
					return r.stream().map(e -> e.getFields().get("value")).collect(java.util.stream.Collectors.toList());
				}
			}
			Thread.sleep(50);
		}
		fail("Expected " + count + " entries on " + stream);
		return null;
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
