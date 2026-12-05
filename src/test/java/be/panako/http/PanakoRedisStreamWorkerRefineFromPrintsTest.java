package be.panako.http;

import be.panako.strategy.olaf.OlafFingerprint;
import be.panako.strategy.olaf.OlafStrategy;
import be.panako.strategy.olaf.storage.OlafStorageMemory;
import be.panako.strategy.olaf.storage.OlafUnmatchedStorageMemory;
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
import java.util.Optional;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.locks.ReentrantLock;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

import static org.junit.jupiter.api.Assertions.*;

/**
 * Refine with REFINE_SOURCE=AUTO through a real redis-server: a track added to the
 * catalog after Stage-1 is found in the stored gap fingerprints without audio, and
 * only what stays unrecognized reaches the cold table.
 */
class PanakoRedisStreamWorkerRefineFromPrintsTest {
	private static final String REFINE_REQ = "panako.monitor.refine.request";
	private static final String REFINE_RESP = "panako.monitor.refine.response";
	private static final int TRACK_START = 40;
	private static final int TRACK_END = 100;
	private static final int DURATION = 140;
	private static final Key[] KEYS = {Key.UNMATCHED_ENABLED, Key.UNMATCHED_CLICKHOUSE_URL, Key.REFINE_SOURCE};

	private static Process redis;
	private static JedisPool pool;
	private static final Map<Key, String> previous = new java.util.EnumMap<>(Key.class);

	@TempDir Path directory;
	private OlafUnmatchedStorageMemory storage;
	private Path track;
	private Path recording;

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
		Config config = Config.getInstance();
		config.set(Key.OLAF_STORAGE, "MEMORY");
		config.set(Key.OLAF_CACHE_TO_FILE, "FALSE");
		config.set(Key.OLAF_USE_CACHED_PRINTS, "FALSE");
		Config.set(Key.UNMATCHED_ENABLED, "TRUE");
		Config.set(Key.UNMATCHED_CLICKHOUSE_URL, "jdbc:ch://127.0.0.1:1/unused");
		Config.set(Key.REFINE_SOURCE, "AUTO");
		storage = new OlafUnmatchedStorageMemory();
		track = directory.resolve("track.wav");
		recording = directory.resolve("recording.wav");
		run("ffmpeg", "-v", "error", "-f", "lavfi",
				"-i", "anoisesrc=d=" + (TRACK_END - TRACK_START) + ":c=white:r=16000:s=4242",
				"-ac", "1", "-y", track.toString());
		run("ffmpeg", "-v", "error",
				"-f", "lavfi", "-i", "anoisesrc=d=" + TRACK_START + ":c=pink:r=16000:s=7",
				"-i", track.toString(),
				"-f", "lavfi", "-i", "anoisesrc=d=" + (DURATION - TRACK_END) + ":c=brown:r=16000:s=9",
				"-filter_complex", "[0][1][2]concat=n=3:v=0:a=1",
				"-ac", "1", "-ar", "16000", "-y", recording.toString());
	}

	@AfterEach
	void clearCatalog() {
		OlafStorageMemory.getInstance().clear();
	}

	@Test
	void trackAddedAfterStage1IsFoundFromStoredPrintsAndRestGoesCold() throws Exception {
		OlafStrategy strategy = new OlafStrategy();
		UnmatchedFingerprints unmatched = new UnmatchedFingerprints(() -> Optional.of(storage));
		// Stage-1 recognized nothing: the whole recording is one gap.
		assertTrue(unmatched.storeGaps("rec-A", strategy, recording.toString(), DURATION, List.of()));
		// The track reaches the catalog after Stage-1.
		strategy.store(track.toString(), track.getFileName().toString());

		String value = refine(strategy, unmatched, "rec-A",
				"[{\"start_seconds\":20,\"end_seconds\":130}]");
		assertTrue(value.contains("\"source\":\"fingerprints\""), value);
		assertTrue(value.contains("\"unmatched_cold_stored\":true"), value);
		assertTrue(value.contains("\"unique_tracks_count\":1"), value);
		assertTrue(value.contains("\"waveform\":[]"), value);
		assertEquals(TRACK_START, number(value, "query_start_seconds"), 2.0);
		assertEquals(TRACK_END, number(value, "query_end_seconds"), 2.0);

		double perBlock = UnmatchedGaps.secondsPerBlock();
		List<OlafFingerprint> cold = storage.readCold("rec-A");
		assertTrue(cold.stream().noneMatch(p -> p.t1 * perBlock > TRACK_START + 2 && p.t1 * perBlock < TRACK_END - 2),
				"The found track does not go cold");
		assertTrue(cold.stream().anyMatch(p -> p.t1 * perBlock < 20), "Prints outside the segments stay unrecognized");
		assertTrue(cold.stream().anyMatch(p -> p.t1 * perBlock > TRACK_END + 2));
	}

	@Test
	void withoutStoredPrintsAutoFallsBackToAudio() throws Exception {
		UnmatchedFingerprints unmatched = new UnmatchedFingerprints(() -> Optional.of(storage));
		String value = refine(new OlafStrategy(), unmatched, "rec-B", "null");
		assertTrue(value.contains("\"status\":\"error\""), value);
		assertTrue(value.contains("Missing 'audio_url'"), value);
	}

	@Test
	void audioSourceNeverReadsStoredPrints() throws Exception {
		Config.set(Key.REFINE_SOURCE, "AUDIO");
		OlafStrategy strategy = new OlafStrategy();
		UnmatchedFingerprints unmatched = new UnmatchedFingerprints(() -> Optional.of(storage));
		assertTrue(unmatched.storeGaps("rec-C", strategy, recording.toString(), DURATION, List.of()));
		String value = refine(strategy, unmatched, "rec-C", "null");
		assertTrue(value.contains("Missing 'audio_url'"), value);
		assertTrue(storage.readCold("rec-C").isEmpty());
	}

	private String refine(OlafStrategy strategy, UnmatchedFingerprints unmatched, String id, String segments)
			throws Exception {
		PanakoRedisStreamWorker worker = new PanakoRedisStreamWorker(strategy, new ReentrantLock(), 10, "refine", unmatched);
		Thread thread = new Thread(worker, "refine-test-worker");
		thread.setDaemon(true);
		thread.start();
		try {
			String task = "{\"recording_id\":\"" + id + "\",\"audio_url\":null,\"filename\":null,\"segments\":" + segments + "}";
			try (Jedis j = pool.getResource()) {
				j.xadd(REFINE_REQ, StreamEntryID.NEW_ENTRY, Map.of("key", id, "value", task));
			}
			long deadline = System.currentTimeMillis() + 60000;
			while (System.currentTimeMillis() < deadline) {
				try (Jedis j = pool.getResource()) {
					List<StreamEntry> r = j.xrange(REFINE_RESP, (StreamEntryID) null, (StreamEntryID) null);
					if (!r.isEmpty()) return r.get(0).getFields().get("value");
				}
				Thread.sleep(50);
			}
			fail("No refine response for " + id);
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
