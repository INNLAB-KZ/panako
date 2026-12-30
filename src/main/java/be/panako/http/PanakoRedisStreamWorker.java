package be.panako.http;

import be.panako.strategy.QueryResult;
import be.panako.strategy.QueryResultHandler;
import be.panako.strategy.Strategy;
import be.panako.strategy.olaf.OlafFingerprint;
import be.panako.strategy.olaf.storage.OlafStorageClickHouse;
import be.panako.strategy.panako.storage.PanakoStorageClickHouse;
import be.panako.util.Config;
import be.panako.util.FileUtils;
import be.panako.util.Key;
import redis.clients.jedis.HostAndPort;
import redis.clients.jedis.JedisPool;
import redis.clients.jedis.JedisPoolConfig;
import redis.clients.jedis.Jedis;
import redis.clients.jedis.params.XAddParams;
import redis.clients.jedis.resps.StreamEntry;
import redis.clients.jedis.StreamEntryID;

import java.io.IOException;
import java.net.URI;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.AbstractMap;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.locks.ReentrantLock;
import java.util.logging.Level;
import java.util.logging.Logger;

/**
 * Redis Streams consumer/producer for async store and monitor operations.
 *
 * <p>Parallel to {@link PanakoKafkaWorker} but uses Redis Streams as the queue
 * instead of Kafka. Stream names match the Kafka topic names so the same
 * orchestrator schema works for both backends.</p>
 *
 * <p>Per-task lifecycle:</p>
 * <ol>
 *   <li>{@code XREADGROUP} claims one pending entry (blocks up to 5s).</li>
 *   <li>Worker processes the task (store / monitor).</li>
 *   <li>{@code XADD} publishes the result to the response stream.</li>
 *   <li>{@code XACK} acknowledges the input message.</li>
 * </ol>
 * <p>On crash, the message stays in the consumer group's Pending Entries List
 * and is reclaimed via {@code XAUTOCLAIM} after {@code REDIS_CLAIM_IDLE_MS}
 * (default 10 min). Active tasks refresh their pending-entry idle time. Fresh
 * and reclaimed tasks execute sequentially within each Redis worker.</p>
 *
 * <p>Stream names (configurable via env, defaults shown):</p>
 * <ul>
 *   <li>{@code panako.monitor.request} / {@code panako.monitor.response}</li>
 *   <li>{@code panako.monitor.refine.request} / {@code panako.monitor.refine.response} (refine mode)</li>
 *   <li>{@code panako.monitor.priority.request} (opt-in via {@code PANAKO_PRIORITY_ENABLED=true}, Stage-1 monitor workers only; polled before the regular queue)</li>
 *   <li>{@code panako-store-requests} / {@code panako-store-results}</li>
 * </ul>
 */
public class PanakoRedisStreamWorker implements Runnable {

	private static final Logger LOG = Logger.getLogger(PanakoRedisStreamWorker.class.getName());

	public static final String MODE_STAGE1 = PanakoKafkaWorker.MODE_STAGE1;
	public static final String MODE_REFINE = PanakoKafkaWorker.MODE_REFINE;
	public static final String MODE_BOTH = PanakoKafkaWorker.MODE_BOTH;
	public static final String MODE_DEVICE = PanakoKafkaWorker.MODE_DEVICE;

	private static final String DEFAULT_GROUP = "panako-workers";
	private static final String DEFAULT_PRIORITY_REQUEST_STREAM = "panako.monitor.priority.request";
	private static final String REFINE_GROUP = "panako-worker-refine";
	private static final String REFINE_REQUEST_STREAM = "panako.monitor.refine.request";
	private static final String REFINE_RESPONSE_STREAM = "panako.monitor.refine.response";
	private static final String DEVICE_GROUP = "panako-device-workers";
	private static final String DEFAULT_DEVICE_REQUEST_STREAM = "panako.device.request";
	private static final String DEFAULT_DEVICE_RESPONSE_STREAM = "panako.device.response";
	private static final String DEFAULT_DEVICE_COMPARE_REQUEST_STREAM = "panako.device.compare.request";
	private static final String DEFAULT_DEVICE_COMPARE_RESPONSE_STREAM = "panako.device.compare.response";
	private static final long DEVICE_METADATA_CACHE_TTL_MS = 5 * 60_000L;
	private static final int DEVICE_METADATA_CACHE_MAX_ENTRIES = 10_000;
	/** Stream for olaf_metadata patch operations (rename, etc) — kept separate from
	 *  the indexing path so patches don't compete with audio downloads/fingerprinting. */
	private static final String DEFAULT_PATCH_REQUEST_STREAM = "panako-store-patch";
	private static final String DEFAULT_PATCH_RESULT_STREAM = "panako-store-patch-results";

	private final Strategy strategy;
	private final ReentrantLock writeLock;
	private final long maxBytes;
	private final String workerMode;
	private final String groupId;
	private final String consumerName;

	private final String storeRequestStream;
	private final String storeResultStream;
	private final String monitorRequestStream;
	private final String monitorResultStream;
	private final String patchRequestStream;
	private final String patchResultStream;
	/** Listening-box chunks; empty string unless {@code workerMode} is {@link #MODE_DEVICE}. */
	private final String deviceRequestStream;
	private final String deviceResponseStream;
	private final String deviceCompareRequestStream;
	private final String deviceCompareResponseStream;

	private final List<String> subscribedStreams;
	/** Urgent Stage-1 stream; empty string when this worker does not handle priority. */
	private final String priorityRequestStream;

	private final JedisPool pool;
	private final long claimIdleMs;
	private final long blockMs;

	private volatile boolean running = true;
	private final CountDownLatch stopRequested = new CountDownLatch(1);
	private volatile CountDownLatch stopped = new CountDownLatch(0);
	private final RedisTaskDispatcher dispatcher;

	private final MatchValidator validator = new MatchValidator();
	/**
	 * Unmatched fingerprints: Stage-1 stores gaps of full scans; refine with
	 * {@code REFINE_SOURCE=AUTO} reads them. {@code null} when not used by this worker.
	 */
	private final UnmatchedFingerprints unmatched;
	/** Refine scans stored gap fingerprints first and downloads audio only when none are stored. */
	private final boolean refineFromPrints;
	/** Backfill is configured for this worker (publish, consume, or both; see {@code BACKFILL_ROLE}). */
	private final boolean backfillEnabled;
	/** Publishes a backfill request after each new store. */
	private final boolean backfillPublish;
	/** Consumes the backfill request stream; a {@code CONSUME} worker reads nothing else. */
	private final boolean backfillConsume;
	private final String backfillRequestStream;
	private final String backfillResponseStream;
	/** match_percentage threshold above which the upload is treated as a duplicate of an already-indexed track. */
	private static final double CONTENT_DUP_MATCH_PERCENTAGE = 0.99;

	private static String getEnvOrDefault(String name, String defaultValue) {
		String val = System.getProperty(name);
		if (val == null) val = System.getenv(name);
		if (val == null || val.trim().isEmpty()) return defaultValue;
		return val.trim();
	}

	public PanakoRedisStreamWorker(Strategy strategy, ReentrantLock writeLock,
								   int maxUploadSizeMB, String workerMode) {
		this(strategy, writeLock, maxUploadSizeMB, workerMode, null);
	}

	/** @param unmatchedOverride used instead of the configured unmatched storage when not {@code null} (tests) */
	PanakoRedisStreamWorker(Strategy strategy, ReentrantLock writeLock, int maxUploadSizeMB, String workerMode,
							UnmatchedFingerprints unmatchedOverride) {
		this.strategy = strategy;
		this.writeLock = writeLock;
		this.maxBytes = (long) maxUploadSizeMB * 1024L * 1024L;
		this.workerMode = workerMode == null ? MODE_STAGE1 : workerMode.toLowerCase();
		this.refineFromPrints = this.workerMode.equals(MODE_REFINE)
				&& "AUTO".equalsIgnoreCase(Config.get(Key.REFINE_SOURCE).trim())
				&& UnmatchedFingerprints.enabledInConfig();
		String kafkaMode = Config.get(Key.KAFKA_MODE).toUpperCase();
		this.backfillEnabled = !this.workerMode.equals(MODE_REFINE) && !this.workerMode.equals(MODE_DEVICE)
				&& (kafkaMode.equals("ALL") || kafkaMode.equals("STORE"))
				&& Config.getBoolean(Key.BACKFILL_ENABLED)
				&& UnmatchedFingerprints.enabledInConfig();
		String backfillRole = Config.get(Key.BACKFILL_ROLE).trim().toUpperCase(Locale.ROOT);
		this.backfillPublish = backfillEnabled && !backfillRole.equals("CONSUME");
		this.backfillConsume = backfillEnabled && !backfillRole.equals("PUBLISH");
		this.backfillRequestStream = backfillEnabled ? Config.get(Key.BACKFILL_REQUEST_STREAM) : "";
		this.backfillResponseStream = backfillEnabled ? Config.get(Key.BACKFILL_RESPONSE_STREAM) : "";
		this.unmatched = (this.workerMode.equals(MODE_STAGE1) && UnmatchedFingerprints.enabledInConfig())
				|| refineFromPrints || backfillConsume
				? (unmatchedOverride != null ? unmatchedOverride : UnmatchedFingerprints.fromConfig()) : null;

		String mode = Config.get(Key.KAFKA_MODE).toUpperCase();
		boolean device = this.workerMode.equals(MODE_DEVICE);
		this.deviceRequestStream = device
				? getEnvOrDefault("PANAKO_DEVICE_REQUEST_STREAM", DEFAULT_DEVICE_REQUEST_STREAM) : "";
		this.deviceResponseStream = device
				? getEnvOrDefault("PANAKO_DEVICE_RESPONSE_STREAM", DEFAULT_DEVICE_RESPONSE_STREAM) : "";
		this.deviceCompareRequestStream = device
				? getEnvOrDefault("PANAKO_DEVICE_COMPARE_REQUEST_STREAM", DEFAULT_DEVICE_COMPARE_REQUEST_STREAM) : "";
		this.deviceCompareResponseStream = device
				? getEnvOrDefault("PANAKO_DEVICE_COMPARE_RESPONSE_STREAM", DEFAULT_DEVICE_COMPARE_RESPONSE_STREAM) : "";
		if (device) {
			// Fingerprint chunks only: no store, patch, monitor or backfill streams.
			this.storeRequestStream = "";
			this.storeResultStream = "";
			this.monitorRequestStream = "";
			this.monitorResultStream = "";
			this.patchRequestStream = "";
			this.patchResultStream = "";
			this.groupId = getEnvOrDefault("PANAKO_DEVICE_GROUP_ID", DEVICE_GROUP);
		} else if (this.workerMode.equals(MODE_REFINE)) {
			this.storeRequestStream = "";
			this.storeResultStream = "";
			this.monitorRequestStream = REFINE_REQUEST_STREAM;
			this.monitorResultStream = REFINE_RESPONSE_STREAM;
			this.patchRequestStream = "";
			this.patchResultStream = "";
			this.groupId = REFINE_GROUP;
		} else {
			this.storeRequestStream = Config.get(Key.KAFKA_STORE_REQUEST_TOPIC);
			this.storeResultStream = Config.get(Key.KAFKA_STORE_RESULT_TOPIC);
			this.monitorRequestStream = Config.get(Key.KAFKA_REQUEST_TOPIC);
			this.monitorResultStream = Config.get(Key.KAFKA_RESPONSE_TOPIC);
			this.patchRequestStream = getEnvOrDefault("REDIS_PATCH_REQUEST_STREAM", DEFAULT_PATCH_REQUEST_STREAM);
			this.patchResultStream = getEnvOrDefault("REDIS_PATCH_RESULT_STREAM", DEFAULT_PATCH_RESULT_STREAM);
			this.groupId = getEnvOrDefault("REDIS_GROUP_ID", DEFAULT_GROUP);
		}

		List<String> streams = new ArrayList<>();
		if (device) {
			streams.add(deviceRequestStream);
			streams.add(deviceCompareRequestStream);
		} else if (this.workerMode.equals(MODE_REFINE)) {
			streams.add(monitorRequestStream);
		} else if (backfillConsume && !backfillPublish) {
			// Dedicated backfill worker: a slow cold search never holds up store requests.
			streams.add(backfillRequestStream);
		} else {
			if (mode.equals("ALL") || mode.equals("STORE")) {
				streams.add(storeRequestStream);
				if (Boolean.parseBoolean(getEnvOrDefault("REDIS_STORE_PATCH_ENABLED", "true"))) {
					streams.add(patchRequestStream);
				}
			}
			if (mode.equals("ALL") || mode.equals("MONITOR")) streams.add(monitorRequestStream);
			if (backfillConsume) streams.add(backfillRequestStream);
		}
		this.subscribedStreams = streams;

		// Opt-in per container; only Stage-1 workers that handle monitor may touch the priority stream.
		boolean priorityEnabled = Boolean.parseBoolean(getEnvOrDefault("PANAKO_PRIORITY_ENABLED", "false"))
				&& this.workerMode.equals(MODE_STAGE1)
				&& (mode.equals("ALL") || mode.equals("MONITOR"));
		this.priorityRequestStream = priorityEnabled
				? getEnvOrDefault("PANAKO_PRIORITY_REQUEST_STREAM", DEFAULT_PRIORITY_REQUEST_STREAM)
				: "";

		String host = getEnvOrDefault("REDIS_HOST", "127.0.0.1");
		int port = Integer.parseInt(getEnvOrDefault("REDIS_PORT", "6379"));
		String password = getEnvOrDefault("REDIS_PASSWORD", "");
		int poolSize = Integer.parseInt(getEnvOrDefault("REDIS_POOL_SIZE", "8"));
		int timeoutMs = Integer.parseInt(getEnvOrDefault("REDIS_TIMEOUT_MS", "10000"));

		this.claimIdleMs = Long.parseLong(getEnvOrDefault("REDIS_CLAIM_IDLE_MS", "600000")); // 10 min
		this.blockMs = Long.parseLong(getEnvOrDefault("REDIS_BLOCK_MS", "5000"));

		JedisPoolConfig poolConfig = new JedisPoolConfig();
		poolConfig.setMaxTotal(Math.max(3, poolSize)); // processing, result publication, heartbeat
		poolConfig.setMaxIdle(poolSize);
		poolConfig.setMinIdle(1);
		poolConfig.setTestOnBorrow(false);
		poolConfig.setTestWhileIdle(true);

		redis.clients.jedis.DefaultJedisClientConfig.Builder cfgBuilder = redis.clients.jedis.DefaultJedisClientConfig.builder()
				.connectionTimeoutMillis(timeoutMs)
				.socketTimeoutMillis(timeoutMs);
		if (!password.isEmpty()) {
			cfgBuilder.password(password);
		}
		this.pool = new JedisPool(poolConfig, new HostAndPort(host, port), cfgBuilder.build());

		String hostName;
		try {
			hostName = java.net.InetAddress.getLocalHost().getHostName();
		} catch (Exception e) {
			hostName = "panako";
		}
		this.consumerName = hostName + "-" + ProcessHandle.current().pid() + "-" + Thread.currentThread().getId();

		// Create consumer groups (idempotent — ignore BUSYGROUP)
		try (Jedis jedis = pool.getResource()) {
			for (String stream : subscribedStreams) {
				try {
					// Backfill requests are published by store workers, possibly before any
					// consumer exists: start that group at the beginning so none are skipped.
					StreamEntryID start = stream.equals(backfillRequestStream)
							? new StreamEntryID(0, 0) : StreamEntryID.XGROUP_LAST_ENTRY;
					jedis.xgroupCreate(stream, groupId, start, true);
					LOG.info("Created Redis consumer group '" + groupId + "' on stream '" + stream + "'");
				} catch (Exception e) {
					if (e.getMessage() != null && e.getMessage().contains("BUSYGROUP")) {
						LOG.fine("Consumer group '" + groupId + "' already exists on '" + stream + "'");
					} else {
						LOG.log(Level.WARNING, "Failed to create consumer group on '" + stream + "'", e);
					}
				}
			}
		}
		if (!priorityRequestStream.isEmpty()) {
			try (Jedis jedis = pool.getResource()) {
				try {
					jedis.xgroupCreate(priorityRequestStream, groupId, new StreamEntryID(0, 0), true);
					LOG.info("Created Redis consumer group '" + groupId + "' on priority stream '" + priorityRequestStream + "'");
				} catch (Exception e) {
					if (e.getMessage() != null && e.getMessage().contains("BUSYGROUP")) {
						LOG.fine("Consumer group '" + groupId + "' already exists on '" + priorityRequestStream + "'");
					} else {
						LOG.log(Level.WARNING, "Failed to create consumer group on '" + priorityRequestStream + "'", e);
					}
				}
			}
		}
		this.dispatcher = new RedisTaskDispatcher(pool, groupId, consumerName,
				subscribedStreams, priorityRequestStream, claimIdleMs, blockMs);
		if (device && "OLAF".equalsIgnoreCase(Config.get(Key.STRATEGY))
				&& "CLICKHOUSE".equalsIgnoreCase(Config.get(Key.OLAF_STORAGE))) {
			OlafStorageClickHouse.enableMetadataCache(DEVICE_METADATA_CACHE_TTL_MS, DEVICE_METADATA_CACHE_MAX_ENTRIES);
			LOG.info("Redis device metadata cache enabled (TTL " + DEVICE_METADATA_CACHE_TTL_MS
					+ " ms, max " + DEVICE_METADATA_CACHE_MAX_ENTRIES + " entries)");
		}
	}

	public void stop() {
		running = false;
		try { pool.close(); } catch (Exception ignored) {}
	}

	public void requestStop() {
		running = false;
		dispatcher.requestStop();
		stopRequested.countDown();
	}

	public boolean awaitStopped(long timeoutMs) throws InterruptedException {
		return stopped.await(timeoutMs, TimeUnit.MILLISECONDS);
	}

	public String releaseRunningTask() {
		return dispatcher.releaseActive();
	}

	/** Give all workers one shared grace period, keeping busy workers' pools open for publication and ACK. */
	static int shutdownAll(List<PanakoRedisStreamWorker> workers, long waitMs) {
		waitMs = Math.max(0, waitMs);
		System.out.println("Stopping " + workers.size() + " Redis worker(s), waiting up to " + waitMs + " ms");
		for (PanakoRedisStreamWorker worker : workers) worker.requestStop();

		long deadline = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(waitMs);
		List<PanakoRedisStreamWorker> stoppedWorkers = new ArrayList<>();
		List<PanakoRedisStreamWorker> busyWorkers = new ArrayList<>();
		boolean interrupted = false;
		for (PanakoRedisStreamWorker worker : workers) {
			long remainingMs = Math.max(0, TimeUnit.NANOSECONDS.toMillis(deadline - System.nanoTime()));
			boolean done;
			try {
				done = worker.awaitStopped(remainingMs);
			} catch (InterruptedException e) {
				interrupted = true;
				deadline = System.nanoTime();
				done = worker.stopped.getCount() == 0;
			}
			if (done) stoppedWorkers.add(worker);
			else busyWorkers.add(worker);
		}
		for (PanakoRedisStreamWorker worker : stoppedWorkers) worker.stop();

		int released = 0;
		for (PanakoRedisStreamWorker worker : busyWorkers) {
			String status;
			try {
				String task = worker.releaseRunningTask();
				if (task != null) released++;
				status = task == null ? "no active task to release" : "released " + task;
			} catch (Exception e) {
				status = "release failed: " + e;
			}
			System.out.println("Redis worker " + worker.consumerName + " still running, " + status);
		}
		System.out.println("Redis shutdown: " + stoppedWorkers.size() + " worker(s) stopped, "
				+ released + " task(s) released");
		if (interrupted) Thread.currentThread().interrupt();
		return busyWorkers.size();
	}

	@Override
	public void run() {
		stopped = new CountDownLatch(1);
		try {
			runWorker();
		} finally {
			stopped.countDown();
		}
	}

	private void runWorker() {
		LOG.info("Redis worker started (worker_mode=" + workerMode + ", group=" + groupId
				+ ", consumer=" + consumerName + ") — listening on " + subscribedStreams);

		// Sweep temp files left behind by prior crashes / kills. Anything older
		// than 15 min cannot be in flight (no live task lives that long), so it
		// is safe to delete. Prevents /tmp from filling the container overlay
		// after successive restarts.
		sweepStaleTempFiles(15);

		// Background: hourly janitor for orphaned temp files.
		Thread janitor = new Thread(() -> {
			while (running) {
				try {
					Thread.sleep(15 * 60_000L);
					sweepStaleTempFiles(60);
				} catch (InterruptedException ie) {
					Thread.currentThread().interrupt();
					return;
				} catch (Exception e) {
					LOG.log(Level.FINE, "Janitor iteration failed", e);
				}
			}
		}, "panako-redis-tmp-janitor-" + workerMode);
		janitor.setDaemon(true);
		janitor.start();

		// Fresh and recovered messages share one synchronous execution path.
		while (running) {
			try {
				dispatcher.processNext(this::processEntry);
			} catch (Exception e) {
				LOG.log(Level.WARNING, "Redis read loop error — will retry after 5s (worker stays alive)", e);
				// A shutdown request wakes the retry wait without interrupting a handler.
				try { stopRequested.await(5, TimeUnit.SECONDS); } catch (InterruptedException ie) {
					Thread.currentThread().interrupt();
					break;
				}
			}
		}

		LOG.info("Redis worker stopped");
	}

	private void processEntry(Jedis jedis, String stream, StreamEntry entry) {
		Map<String, String> fields = entry.getFields();
		String body = fields.get("value");
		if (body == null) body = fields.getOrDefault("payload", "");
		String key = fields.get("key");

		if (!deviceRequestStream.isEmpty() && stream.equals(deviceRequestStream)) {
			handleDeviceChunk(key, body);
			return;
		}
		if (!deviceCompareRequestStream.isEmpty() && stream.equals(deviceCompareRequestStream)) {
			handleDeviceCompare(key, body);
			return;
		}
		try {
			if (stream.equals(storeRequestStream)) {
				handleStoreRequest(key, body);
			} else if (stream.equals(monitorRequestStream)
					|| (!priorityRequestStream.isEmpty() && stream.equals(priorityRequestStream))) {
				handleMonitorRequest(key, body);
			} else if (stream.equals(patchRequestStream)) {
				handlePatchRequest(key, body);
			} else if (backfillConsume && stream.equals(backfillRequestStream)) {
				if (Config.getInt(Key.BACKFILL_BATCH_SECONDS) > 0) handleBackfillBatch(stream, entry);
				else handleBackfillRequest(key, body);
			} else {
				LOG.warning("Unknown stream: " + stream);
			}
		} catch (Exception e) {
			LOG.log(Level.SEVERE, "Redis message processing failed", e);
			String responseStream;
			if (stream.equals(storeRequestStream)) responseStream = storeResultStream;
			else if (stream.equals(patchRequestStream)) responseStream = patchResultStream;
			else if (backfillConsume && stream.equals(backfillRequestStream)) responseStream = backfillResponseStream;
			else responseStream = monitorResultStream;
			try {
				if (responseStream.equals(backfillResponseStream)) sendBackfillError(key, e.getMessage());
				else sendError(responseStream, key, e.getMessage());
			} catch (Exception sendErr) {
				LOG.log(Level.WARNING, "Failed to send error response", sendErr);
				throw new IllegalStateException("Failed to publish Redis error result", sendErr);
			}
		}
	}

	// ─────────────────────────────────────────────────────────────────────
	// Task handlers — mirror PanakoKafkaWorker.handleStoreRequest / handleMonitorRequest
	// ─────────────────────────────────────────────────────────────────────

	private void handleStoreRequest(String key, String body) {
		String audioUrl = extractJsonString(body, "audio_url");
		String filename = extractJsonString(body, "filename");
		String title = extractJsonString(body, "title");
		String requestId = extractJsonString(body, "recording_id");
		if (requestId == null) requestId = extractJsonString(body, "request_id");
		if (requestId == null) requestId = key;

		if (audioUrl == null || audioUrl.isEmpty()) {
			sendError(storeResultStream, requestId, "Missing 'audio_url'");
			return;
		}
		if (filename == null || filename.isEmpty()) {
			filename = filenameFromUrl(audioUrl);
		}
		if (filename == null || filename.isEmpty()) {
			filename = "audio.mp3";
		}

		Path audioFile = null;
		try {
			Path tempFile = Files.createTempFile("panako_redis_dl_", "_" + filename);
			try {
				HttpUtil.downloadWithRetry(audioUrl, tempFile, maxBytes);
			} catch (IOException e) {
				Files.deleteIfExists(tempFile);
				sendError(storeResultStream, requestId, "Download failed: " + e.getMessage());
				return;
			}

			audioFile = tempFile.resolveSibling(filename);
			Files.move(tempFile, audioFile, java.nio.file.StandardCopyOption.REPLACE_EXISTING);

			String filePath = audioFile.toAbsolutePath().toString();
			int identifier = FileUtils.getIdentifier(filePath);
			String isrc = HttpUtil.extractIsrc(filename);

			// Skip indexing when the downloaded audio is empty.
			if (Files.size(audioFile) == 0) {
				LOG.warning("Empty audio (0 bytes) from " + audioUrl + " — skipping indexing");
				StringBuilder json = new StringBuilder();
				json.append("{\"status\":\"skipped_empty\"");
				json.append(",\"request_id\":\"").append(HttpUtil.escapeJson(requestId != null ? requestId : "")).append("\"");
				json.append(",\"identifier\":").append(identifier);
				json.append(",\"isrc\":\"").append(HttpUtil.escapeJson(isrc)).append("\"");
				json.append(",\"filename\":\"").append(HttpUtil.escapeJson(filename)).append("\"");
				json.append(",\"title\":").append(StoreFingerprintsHandler.jsonNullableString(title));
				json.append(",\"audio_url\":\"").append(HttpUtil.escapeJson(audioUrl)).append("\"");
				json.append("}");
				send(storeResultStream, requestId, json.toString());
				return;
			}

			if (strategy.hasResource(filePath)) {
				double[] meta = HttpUtil.parseMetadata(strategy.metadata(filePath));
				if (meta != null && meta[0] > 0 && meta[1] > 0) {
					StringBuilder json = new StringBuilder();
					json.append("{\"status\":\"already_exists\"");
					json.append(",\"request_id\":\"").append(HttpUtil.escapeJson(requestId != null ? requestId : "")).append("\"");
					json.append(",\"identifier\":").append(identifier);
					json.append(",\"isrc\":\"").append(HttpUtil.escapeJson(isrc)).append("\"");
					json.append(",\"filename\":\"").append(HttpUtil.escapeJson(filename)).append("\"");
					json.append(",\"title\":").append(StoreFingerprintsHandler.jsonNullableString(title));
					json.append(",\"audio_url\":\"").append(HttpUtil.escapeJson(audioUrl)).append("\"");
					json.append(",\"duration_seconds\":").append(HttpUtil.formatOneDecimal(meta[0]));
					json.append(",\"fingerprints_count\":").append((int) meta[1]);
					json.append("}");
					send(storeResultStream, requestId, json.toString());
					return;
				}
				writeLock.lock();
				try { StoreResourceCleanup.delete(strategy, filePath, identifier); } finally { writeLock.unlock(); }
			}

			// Content-based duplicate check: same audio already indexed under a different
			// path/ISRC. Query the index and short-circuit when a validated match reports
			// at least CONTENT_DUP_MATCH_PERCENTAGE of seconds covered.
			QueryResult contentDup = findContentDuplicate(filePath);
			if (contentDup != null) {
				LOG.info("Content duplicate for " + filename
						+ " — matches refId=" + contentDup.refIdentifier
						+ " at " + HttpUtil.formatPercentage(contentDup.percentOfSecondsWithMatches) + "%");
				String matchedIsrc = HttpUtil.extractIsrc(contentDup.refPath);
				String[] extras = QueryHandler.lookupExtras(contentDup.refIdentifier);
				StringBuilder json = new StringBuilder();
				json.append("{\"status\":\"already_indexed_match\"");
				json.append(",\"request_id\":\"").append(HttpUtil.escapeJson(requestId != null ? requestId : "")).append("\"");
				json.append(",\"identifier\":").append(contentDup.refIdentifier);
				json.append(",\"isrc\":\"").append(HttpUtil.escapeJson(matchedIsrc)).append("\"");
				json.append(",\"filename\":\"").append(HttpUtil.escapeJson(contentDup.refPath)).append("\"");
				json.append(",\"title\":").append(StoreFingerprintsHandler.jsonNullableString(extras[0]));
				json.append(",\"audio_url\":").append(StoreFingerprintsHandler.jsonNullableString(extras[1]));
				json.append(",\"match_percentage\":").append(HttpUtil.formatPercentage(contentDup.percentOfSecondsWithMatches));
				json.append(",\"submitted_filename\":\"").append(HttpUtil.escapeJson(filename)).append("\"");
				json.append(",\"submitted_audio_url\":\"").append(HttpUtil.escapeJson(audioUrl)).append("\"");
				json.append(",\"submitted_isrc\":\"").append(HttpUtil.escapeJson(isrc)).append("\"");
				json.append("}");
				send(storeResultStream, requestId, json.toString());
				return;
			}

			long startTime = System.currentTimeMillis();
			writeLock.lock();
			double durationInSeconds;
			try {
				durationInSeconds = strategy.store(filePath, filename);
			} finally {
				writeLock.unlock();
			}
			long processingTimeMs = System.currentTimeMillis() - startTime;
			double[] storedMeta = HttpUtil.parseMetadata(strategy.metadata(filePath));
			int fpCount = storedMeta != null ? (int) storedMeta[1] : 0;

			persistExtras(identifier, filename, (float) durationInSeconds, fpCount, title, audioUrl);

			StringBuilder json = new StringBuilder();
			json.append("{\"status\":\"ok\"");
			json.append(",\"request_id\":\"").append(HttpUtil.escapeJson(requestId != null ? requestId : "")).append("\"");
			json.append(",\"identifier\":").append(identifier);
			json.append(",\"isrc\":\"").append(HttpUtil.escapeJson(isrc)).append("\"");
			json.append(",\"filename\":\"").append(HttpUtil.escapeJson(filename)).append("\"");
			json.append(",\"title\":").append(StoreFingerprintsHandler.jsonNullableString(title));
			json.append(",\"audio_url\":\"").append(HttpUtil.escapeJson(audioUrl)).append("\"");
			json.append(",\"duration_seconds\":").append(HttpUtil.formatOneDecimal(durationInSeconds));
			json.append(",\"fingerprints_count\":").append(fpCount);
			json.append(",\"processing_time_ms\":").append(processingTimeMs);
			json.append("}");
			send(storeResultStream, requestId, json.toString());
			LOG.info("Redis store completed: " + filename + " in " + processingTimeMs + "ms");
			if (backfillPublish) publishBackfillRequest(identifier, isrc, filename, audioUrl);

		} catch (Exception e) {
			LOG.log(Level.SEVERE, "Redis store failed for " + audioUrl, e);
			sendError(storeResultStream, requestId, e.getMessage());
		} finally {
			if (audioFile != null) {
				try { Files.deleteIfExists(audioFile); } catch (IOException ignored) {}
			}
		}
	}

	/**
	 * A listening-box chunk: monitor windows over the fingerprints in the request, no download and
	 * no storage writes. The response is keyed by {@code chunk_id}. A failed publication is thrown,
	 * so the message is not acknowledged and is delivered again.
	 */
	private void handleDeviceChunk(String key, String body) {
		long started = System.nanoTime();
		DeviceChunks.Chunk chunk;
		try {
			chunk = DeviceChunks.parse(body);
		} catch (IllegalArgumentException e) {
			LOG.warning("Redis device chunk rejected (key=" + key + "): " + e.getMessage());
			send(deviceResponseStream, key, DeviceChunks.error(body, e.getMessage()));
			return;
		}
		String json;
		try {
			json = DeviceChunks.recognize(strategy, chunk);
		} catch (Exception e) {
			LOG.log(Level.SEVERE, "Redis device chunk failed: " + chunk.chunkId, e);
			send(deviceResponseStream, chunk.chunkId, DeviceChunks.error(body, e.getMessage()));
			return;
		}
		send(deviceResponseStream, chunk.chunkId, json);
		long elapsedMs = (System.nanoTime() - started) / 1_000_000;
		LOG.info("Redis device chunk " + chunk.chunkId + ": " + chunk.prints.size() + " prints, " + elapsedMs + " ms");
	}

	private void handleDeviceCompare(String key, String body) {
		DeviceCompareRequest request;
		try {
			request = DeviceCompareRequest.parse(body, true);
		} catch (IllegalArgumentException e) {
			String id = DeviceCompareRequest.errorId(body);
			send(deviceCompareResponseStream, id == null || id.isBlank() ? key : id, DeviceCompare.error(id, e.getMessage()));
			return;
		}
		String json;
		try {
			json = DeviceCompare.compare(request);
		} catch (RuntimeException e) {
			LOG.log(Level.SEVERE, "Redis device comparison failed: " + request.requestId, e);
			json = DeviceCompare.error(request.requestId, "Comparison failed");
		}
		// A failed XADD must reach the dispatcher and leave the request pending.
		send(deviceCompareResponseStream, request.requestId, json);
	}

	private void handleMonitorRequest(String key, String body) {
		String audioUrl = extractJsonString(body, "audio_url");
		String recordingId = extractJsonString(body, "recording_id");
		if (recordingId == null) recordingId = key;
		List<int[]> segments = extractSegments(body);

		if (refineFromPrints) {
			List<OlafFingerprint> hot = unmatched.readHot(recordingId);
			if (!hot.isEmpty()) {
				handleRefineFromPrints(recordingId, segments, hot);
				return;
			}
			LOG.info("No stored fingerprints for " + recordingId + "; refining from audio");
		}

		if (audioUrl == null || audioUrl.isEmpty()) {
			sendError(monitorResultStream, recordingId, "Missing 'audio_url'");
			return;
		}

		String filename = extractJsonString(body, "filename");
		if (filename == null || filename.isEmpty()) {
			filename = filenameFromUrl(audioUrl);
		}
		if (filename == null || filename.isEmpty()) {
			filename = "audio.mp3";
		}

		Path audioFile = null;
		try {
			Path tempFile = Files.createTempFile("panako_redis_monitor_", "_" + filename);
			try {
				AudioDownloadRouter.download(audioUrl, tempFile, maxBytes);
			} catch (IOException e) {
				Files.deleteIfExists(tempFile);
				sendError(monitorResultStream, recordingId, "Download failed: " + e.getMessage());
				return;
			}
			audioFile = tempFile;

			long startTime = System.currentTimeMillis();
			String filePath = audioFile.toAbsolutePath().toString();

			double totalDuration = MonitorHandler.getAudioDuration(filePath);
			List<QueryResult> allResults;

			if (segments != null && !segments.isEmpty()) {
				allResults = new ArrayList<>();
				for (int[] seg : segments) {
					int segStart = seg[0];
					int segDuration = seg[1] - seg[0];
					if (segDuration <= 0) continue;

					Path chunk = null;
					try {
						chunk = MonitorHandler.extractAudioChunkDouble(filePath, segStart, segDuration);
						List<QueryResult> segResults = MonitorHandler.monitorWithAbsoluteTimes(strategy, chunk.toAbsolutePath().toString());
						for (QueryResult r : segResults) {
							allResults.add(new QueryResult(
									r.queryPath, r.queryStart + segStart, r.queryStop + segStart,
									r.refPath, r.refIdentifier, r.refStart, r.refStop,
									r.score, r.timeFactor, r.frequencyFactor,
									r.percentOfSecondsWithMatches));
						}
					} catch (IOException e) {
						throw new IOException("Failed refine segment [" + segStart + "-" + seg[1] + "s]", e);
					} finally {
						if (chunk != null) {
							try { Files.deleteIfExists(chunk); } catch (IOException ignored) {}
						}
					}
				}
				LOG.info("Redis monitor (segments mode): " + segments.size() + " segments for " + recordingId);
			} else {
				allResults = MonitorHandler.monitorWithAbsoluteTimes(strategy, filePath);
			}

			long processingTimeMs = System.currentTimeMillis() - startTime;

			List<MonitorHandler.MergedMatch> merged = MonitorHandler.computeMergedMatches(strategy, allResults, filePath);
			String monitorJson = MonitorHandler.buildResponseJson(merged, filePath, processingTimeMs);
			// Gaps go to the hot table before the response, so a refine task started from
			// the response finds them. Only full scans: a segments request has no gaps of its own.
			String unmatchedField = "";
			if (unmatched != null && (segments == null || segments.isEmpty())) {
				boolean stored = unmatched.storeGaps(recordingId, strategy, filePath, totalDuration, merged);
				unmatchedField = "\"unmatched_stored\":" + stored + ",";
			}
			String json = "{\"recording_id\":\"" + HttpUtil.escapeJson(recordingId != null ? recordingId : "") + "\"," +
					"\"duration_seconds\":" + HttpUtil.formatOneDecimal(totalDuration) + "," +
					(refineFromPrints ? "\"source\":\"audio\"," : "") +
					unmatchedField +
					monitorJson.substring(1);

			send(monitorResultStream, recordingId, json);
			LOG.info("Redis monitor completed: " + filename + " in " + processingTimeMs + "ms");

		} catch (Exception e) {
			LOG.log(Level.SEVERE, "Redis monitor failed for " + audioUrl, e);
			sendError(monitorResultStream, recordingId, e.getMessage());
		} finally {
			if (audioFile != null) {
				try { Files.deleteIfExists(audioFile); } catch (IOException ignored) {}
			}
		}
	}

	/** Best effort: the store already succeeded and its result is published. */
	private void publishBackfillRequest(int identifier, String isrc, String filename, String audioUrl) {
		String request = "{\"resource_id\":" + identifier
				+ ",\"isrc\":\"" + HttpUtil.escapeJson(isrc) + "\""
				+ ",\"filename\":\"" + HttpUtil.escapeJson(filename) + "\""
				+ ",\"audio_url\":\"" + HttpUtil.escapeJson(audioUrl) + "\"}";
		try {
			send(backfillRequestStream, String.valueOf(identifier), request);
		} catch (Exception e) {
			LOG.log(Level.WARNING, "Could not publish backfill request for " + identifier, e);
		}
	}

	/**
	 * Finds a newly stored track in the cold unmatched fingerprints. The track is
	 * downloaded again: reading its prints from {@code olaf_fingerprints} by
	 * resource would scan the whole catalog, which is ordered by hash.
	 */
	private void handleBackfillRequest(String key, String body) {
		Long resourceId = extractJsonLong(body, "resource_id");
		String isrc = extractJsonString(body, "isrc");
		String filename = extractJsonString(body, "filename");
		String audioUrl = extractJsonString(body, "audio_url");
		String responseKey = resourceId != null ? String.valueOf(resourceId) : key;
		if (audioUrl == null || audioUrl.isEmpty()) {
			sendBackfillError(responseKey, "Missing 'audio_url'");
			return;
		}
		if (!(strategy instanceof be.panako.strategy.olaf.OlafStrategy)) {
			sendBackfillError(responseKey, "Backfill requires the OLAF strategy");
			return;
		}
		Path trackFile = null;
		try {
			trackFile = Files.createTempFile("panako_backfill_", "_" + (filename != null ? filename : "track"));
			try {
				AudioDownloadRouter.download(audioUrl, trackFile, maxBytes);
			} catch (IOException e) {
				sendBackfillError(responseKey, "Download failed: " + e.getMessage());
				return;
			}
			long startTime = System.currentTimeMillis();
			List<OlafFingerprint> prints =
					((be.panako.strategy.olaf.OlafStrategy) strategy).toFingerprints(trackFile.toAbsolutePath().toString());
			List<BackfillMatcher.Occurrence> found = unmatched.backfill(prints);
			long processingTimeMs = System.currentTimeMillis() - startTime;
			if (found.isEmpty()) {
				// Most new tracks are found nowhere; the consumer only needs the hits.
				LOG.info("Redis backfill completed: " + responseKey + " found nowhere in "
						+ processingTimeMs + "ms (not published)");
				return;
			}

			publishBackfillResult(responseKey, resourceId, isrc, filename, found, processingTimeMs);
		} catch (Exception e) {
			LOG.log(Level.SEVERE, "Redis backfill failed for " + responseKey, e);
			sendBackfillError(responseKey, e.getMessage());
		} finally {
			if (trackFile != null) {
				try { Files.deleteIfExists(trackFile); } catch (IOException ignored) {}
			}
		}
	}

	private void publishBackfillResult(String responseKey, Long resourceId, String isrc, String filename,
									   List<BackfillMatcher.Occurrence> found, long processingTimeMs) {
		StringBuilder json = new StringBuilder();
		json.append("{\"status\":\"ok\"");
		json.append(",\"resource_id\":").append(resourceId != null ? String.valueOf(resourceId) : "null");
		json.append(",\"isrc\":").append(StoreFingerprintsHandler.jsonNullableString(isrc));
		json.append(",\"filename\":").append(StoreFingerprintsHandler.jsonNullableString(filename));
		json.append(",\"processing_time_ms\":").append(processingTimeMs);
		json.append(",\"matches_count\":").append(found.size());
		json.append(",\"matches\":[");
		for (int i = 0; i < found.size(); i++) {
			BackfillMatcher.Occurrence o = found.get(i);
			if (i > 0) json.append(',');
			json.append("{\"recording_id\":\"").append(HttpUtil.escapeJson(o.recordingId)).append("\"");
			json.append(",\"query_start_seconds\":").append(String.format(Locale.ROOT, "%.1f", o.queryStart));
			json.append(",\"query_end_seconds\":").append(String.format(Locale.ROOT, "%.1f", o.queryEnd));
			json.append(",\"match_start_seconds\":").append(String.format(Locale.ROOT, "%.1f", o.refStart));
			json.append(",\"match_end_seconds\":").append(String.format(Locale.ROOT, "%.1f", o.refEnd));
			json.append(",\"score\":").append(o.score);
			json.append(",\"match_percentage\":").append(String.format(Locale.ROOT, "%.3f", o.matchPercentage));
			json.append(",\"time_factor\":").append(String.format(Locale.ROOT, "%.3f", o.timeFactor));
			json.append('}');
		}
		json.append("]}");
		send(backfillResponseStream, responseKey, json.toString());
		LOG.info("Redis backfill completed: " + responseKey + " found in " + found.size()
				+ " places in " + processingTimeMs + "ms");
	}

	/** One request of a backfill batch. */
	private static final class BackfillItem {
		final Map<String, String> fields;
		final String responseKey;
		final Long resourceId;
		final String isrc;
		final String filename;

		BackfillItem(Map<String, String> fields, String responseKey, Long resourceId, String isrc, String filename) {
			this.fields = fields;
			this.responseKey = responseKey;
			this.resourceId = resourceId;
			this.isrc = isrc;
			this.filename = filename;
		}
	}

	/** A failed batch search is retried this many times before the requests get an error. */
	static final int BACKFILL_ATTEMPTS = 3;

	/**
	 * Collects backfill requests until {@code BACKFILL_BATCH_SECONDS} after the first
	 * one was published, or until {@code BACKFILL_BATCH_SIZE} are collected, then
	 * searches cold once for all tracks. One cold search reads about the same data
	 * whatever the number of tracks, so a batch costs far less than a search per track.
	 * The dispatcher acknowledges the first entry; the others are acknowledged here,
	 * after the batch has been answered.
	 */
	private void handleBackfillBatch(String stream, StreamEntry first) {
		int size = Math.max(1, Config.getInt(Key.BACKFILL_BATCH_SIZE));
		long deadline = first.getID().getTime() + Config.getInt(Key.BACKFILL_BATCH_SECONDS) * 1000L;
		List<StreamEntry> entries = new ArrayList<>();
		entries.add(first);
		long lastRenew = System.currentTimeMillis();
		while (running && entries.size() < size && System.currentTimeMillis() < deadline) {
			long block = Math.max(1, Math.min(5000, deadline - System.currentTimeMillis()));
			try (Jedis jedis = pool.getResource()) {
				List<Map.Entry<String, List<StreamEntry>>> read = jedis.xreadGroup(groupId, consumerName,
						redis.clients.jedis.params.XReadGroupParams.xReadGroupParams()
								.count(size - entries.size()).block((int) block),
						Map.of(stream, StreamEntryID.UNRECEIVED_ENTRY));
				if (read != null) for (Map.Entry<String, List<StreamEntry>> e : read) entries.addAll(e.getValue());
				if (System.currentTimeMillis() - lastRenew > 60_000) {
					renew(jedis, stream, entries);
					lastRenew = System.currentTimeMillis();
				}
			} catch (Exception e) {
				LOG.log(Level.WARNING, "Backfill batch read failed; searching what was collected", e);
				break;
			}
		}

		List<BackfillItem> items = new ArrayList<>();
		java.util.Map<Long, List<OlafFingerprint>> tracks = new java.util.LinkedHashMap<>();
		long started = System.currentTimeMillis();
		for (StreamEntry entry : entries) {
			Map<String, String> fields = entry.getFields();
			String body = fields.get("value") != null ? fields.get("value") : fields.getOrDefault("payload", "");
			Long resourceId = extractJsonLong(body, "resource_id");
			String responseKey = resourceId != null ? String.valueOf(resourceId) : fields.get("key");
			BackfillItem item = new BackfillItem(fields, responseKey, resourceId,
					extractJsonString(body, "isrc"), extractJsonString(body, "filename"));
			items.add(item);
			try {
				tracks.put((long) (items.size() - 1), trackPrints(extractJsonString(body, "audio_url"), item.filename));
			} catch (Exception e) {
				sendBackfillError(responseKey, e.getMessage());
			}
		}
		try {
			try (Jedis jedis = pool.getResource()) { renew(jedis, stream, entries); }
			java.util.Map<Long, List<BackfillMatcher.Occurrence>> found =
					tracks.isEmpty() ? java.util.Collections.emptyMap() : unmatched.backfillBatch(tracks);
			long processingTimeMs = System.currentTimeMillis() - started;
			for (Long index : tracks.keySet()) {
				BackfillItem item = items.get(index.intValue());
				List<BackfillMatcher.Occurrence> occurrences = found.get(index);
				if (occurrences == null || occurrences.isEmpty()) {
					LOG.info("Redis backfill completed: " + item.responseKey + " found nowhere in batch of "
							+ tracks.size() + " in " + processingTimeMs + "ms (not published)");
				} else {
					publishBackfillResult(item.responseKey, item.resourceId, item.isrc, item.filename,
							occurrences, processingTimeMs);
				}
			}
		} catch (Exception e) {
			LOG.log(Level.SEVERE, "Redis backfill batch of " + tracks.size() + " failed", e);
			// A failed search says nothing about the tracks: queue them again, and only
			// report an error once the attempts are used up.
			for (Long index : tracks.keySet()) {
				BackfillItem item = items.get(index.intValue());
				int attempt = 1;
				try { attempt = Integer.parseInt(item.fields.getOrDefault("attempt", "1")); } catch (NumberFormatException ignored) {}
				if (attempt >= BACKFILL_ATTEMPTS) {
					sendBackfillError(item.responseKey, e.getMessage());
					continue;
				}
				try (Jedis jedis = pool.getResource()) {
					Map<String, String> retry = new HashMap<>(item.fields);
					retry.put("attempt", String.valueOf(attempt + 1));
					jedis.xadd(stream, XAddParams.xAddParams().maxLen(100000).approximateTrimming(), retry);
				} catch (Exception requeue) {
					LOG.log(Level.WARNING, "Could not queue backfill request " + item.responseKey + " again", requeue);
					sendBackfillError(item.responseKey, e.getMessage());
				}
			}
		} finally {
			if (entries.size() > 1) {
				try (Jedis jedis = pool.getResource()) {
					StreamEntryID[] ids = entries.subList(1, entries.size()).stream()
							.map(StreamEntry::getID).toArray(StreamEntryID[]::new);
					jedis.xack(stream, groupId, ids);
				} catch (Exception e) {
					LOG.log(Level.WARNING, "Could not acknowledge backfill batch entries", e);
				}
			}
		}
	}

	/** Keeps the batch entries owned by this consumer so no reclaim takes them mid-batch. */
	private void renew(Jedis jedis, String stream, List<StreamEntry> entries) {
		StreamEntryID[] ids = entries.stream().map(StreamEntry::getID).toArray(StreamEntryID[]::new);
		jedis.xclaimJustId(stream, groupId, consumerName, 0,
				redis.clients.jedis.params.XClaimParams.xClaimParams(), ids);
	}

	/** Downloads a track and returns its prints; the temp file is always removed. */
	private List<OlafFingerprint> trackPrints(String audioUrl, String filename) throws IOException {
		if (audioUrl == null || audioUrl.isEmpty()) throw new IllegalArgumentException("Missing 'audio_url'");
		if (!(strategy instanceof be.panako.strategy.olaf.OlafStrategy)) {
			throw new IllegalStateException("Backfill requires the OLAF strategy");
		}
		Path trackFile = Files.createTempFile("panako_backfill_", "_" + (filename != null ? filename : "track"));
		try {
			try {
				AudioDownloadRouter.download(audioUrl, trackFile, maxBytes);
			} catch (IOException e) {
				throw new IOException("Download failed: " + e.getMessage(), e);
			}
			return ((be.panako.strategy.olaf.OlafStrategy) strategy).toFingerprints(trackFile.toAbsolutePath().toString());
		} finally {
			Files.deleteIfExists(trackFile);
		}
	}

	/**
	 * Refine from the gap fingerprints Stage-1 stored: no download and no waveform.
	 * Scans the requested segments (or every stored print) with the configured
	 * windows, then stores what is still unrecognized in the cold table. The second
	 * pass and boundary refinement need audio and are skipped here. Without audio the
	 * recording length is not known, so {@code duration_seconds} is the time of the
	 * last stored print or segment end.
	 */
	private void handleRefineFromPrints(String recordingId, List<int[]> segments, List<OlafFingerprint> hot) {
		try {
			long startTime = System.currentTimeMillis();
			FingerprintWindows windows = new FingerprintWindows(recordingId, hot);
			int stepSize = Config.getInt(Key.MONITOR_STEP_SIZE);
			int overlap = Config.getInt(Key.MONITOR_OVERLAP);
			double duration = hot.get(hot.size() - 1).t1 * UnmatchedGaps.secondsPerBlock();
			List<QueryResult> allResults = new ArrayList<>();
			if (segments != null && !segments.isEmpty()) {
				for (int[] seg : segments) {
					if (seg[1] - seg[0] <= 0) continue;
					duration = Math.max(duration, seg[1]);
					allResults.addAll(MonitorHandler.scanWindows(strategy, windows, seg[0], seg[1], stepSize, overlap));
				}
			} else {
				allResults.addAll(MonitorHandler.scanWindows(strategy, windows, 0, duration, stepSize, overlap));
			}
			long processingTimeMs = System.currentTimeMillis() - startTime;

			List<MonitorHandler.MergedMatch> merged = MonitorHandler.computeMergedMatches(strategy, allResults, null);
			String monitorJson = MonitorHandler.buildResponseJson(merged, null, processingTimeMs);
			boolean coldStored = unmatched.storeCold(recordingId, hot, merged);
			String json = "{\"recording_id\":\"" + HttpUtil.escapeJson(recordingId) + "\"," +
					"\"duration_seconds\":" + HttpUtil.formatOneDecimal(duration) + "," +
					"\"source\":\"fingerprints\"," +
					"\"unmatched_cold_stored\":" + coldStored + "," +
					monitorJson.substring(1);
			send(monitorResultStream, recordingId, json);
			LOG.info("Redis refine from " + hot.size() + " stored fingerprints completed: " + recordingId
					+ " in " + processingTimeMs + "ms");
		} catch (Exception e) {
			LOG.log(Level.SEVERE, "Redis refine from stored fingerprints failed for " + recordingId, e);
			sendError(monitorResultStream, recordingId, e.getMessage());
		}
	}

	/**
	 * Run a fingerprint query against the existing index. Return the first validated
	 * match whose {@code percentOfSecondsWithMatches} is at least
	 * {@link #CONTENT_DUP_MATCH_PERCENTAGE}, or {@code null} when no such match
	 * exists.
	 */
	private QueryResult findContentDuplicate(String filePath) {
		if (Config.get(Key.STRATEGY).equalsIgnoreCase("OLAF")) {
			double duration = be.panako.util.AudioFileUtils.audioFileDurationInSeconds(new java.io.File(filePath));
			if (duration > LongAudioDuplicateCheck.SAMPLE_SECONDS) return LongAudioDuplicateCheck.find(strategy, validator, filePath, duration);
		}
		int maxResults = Config.getInt(Key.NUMBER_OF_QUERY_RESULTS);
		List<QueryResult> results = new ArrayList<>();
		strategy.query(filePath, maxResults, new HashSet<>(), new QueryResultHandler() {
			@Override public void handleQueryResult(QueryResult r) { results.add(r); }
			@Override public void handleEmptyResult(QueryResult r) { }
		});
		if (results.isEmpty()) return null;
		double queryDuration = results.get(0).queryStop > 0 ? results.get(0).queryStop : 0;
		for (QueryResult r : results) {
			if (!validator.validateQuality(r)) continue;
			if (!validator.validate(r, queryDuration)) continue;
			double refDuration = r.refStop > 0 ? r.refStop : 0;
			if (!validator.validateDuration(r, queryDuration, refDuration)) continue;
			if (r.percentOfSecondsWithMatches >= CONTENT_DUP_MATCH_PERCENTAGE) {
				return r;
			}
		}
		return null;
	}

	/**
	 * Dispatch on {@code action} for patch requests received on
	 * {@code panako-store-patch}. Currently supports {@code "rename"} which
	 * updates {@code olaf_metadata.path} for an existing row without re-running
	 * fingerprinting. Responses are XADDed to {@code panako-store-patch-results}.
	 */
	private void handlePatchRequest(String key, String body) {
		String requestId = extractJsonString(body, "request_id");
		if (requestId == null) requestId = extractJsonString(body, "recording_id");
		if (requestId == null) requestId = key;

		String action = extractJsonString(body, "action");
		if (action == null) action = "rename";

		if (action.equalsIgnoreCase("rename")) {
			handleRenameRequest(key, body, requestId);
		} else if (action.equalsIgnoreCase("delete")) {
			handleDeleteRequest(key, body, requestId);
		} else {
			sendError(patchResultStream, requestId, "Unknown patch action: " + action);
		}
	}

	/**
	 * Apply a {@code delete} patch: remove all fingerprints and metadata rows
	 * for the given {@code identifier} (Int64 resource_id) or {@code path}
	 * (hashed via {@link FileUtils#getIdentifier}). No audio file required.
	 */
	private void handleDeleteRequest(String key, String body, String requestId) {
		Long identifier = extractJsonLong(body, "identifier");
		if (identifier == null) identifier = extractJsonLong(body, "resource_id");
		String path = extractJsonString(body, "path");
		if (path == null) path = extractJsonString(body, "old_path");
		long resourceId;
		if (identifier != null) {
			resourceId = identifier;
		} else if (path != null && !path.isEmpty()) {
			resourceId = FileUtils.getIdentifier(path);
		} else {
			sendError(patchResultStream, requestId, "Must provide 'identifier' or 'path'");
			return;
		}

		long rowsBefore = DeleteByIdHandler.deleteById(resourceId);
		String status = rowsBefore >= 0 ? "deleted" : "delete_failed";
		StringBuilder json = new StringBuilder();
		json.append("{\"status\":\"").append(status).append("\"");
		json.append(",\"action\":\"delete\"");
		json.append(",\"request_id\":\"").append(HttpUtil.escapeJson(requestId != null ? requestId : "")).append("\"");
		json.append(",\"identifier\":").append(resourceId);
		json.append(",\"rows_deleted\":").append(Math.max(rowsBefore, 0));
		json.append("}");
		send(patchResultStream, requestId, json.toString());
		LOG.info("Redis patch " + status + ": resource_id=" + resourceId + " rows=" + rowsBefore);
	}

	/**
	 * Apply a {@code rename} patch: change the {@code path} column for an
	 * existing metadata row identified by {@code identifier} (Int64 resource_id)
	 * or {@code old_path} (hashed via {@link FileUtils#getIdentifier}). The
	 * underlying fingerprints stay attached to the same resource_id.
	 */
	private void handleRenameRequest(String key, String body, String requestId) {
		String newPath = extractJsonString(body, "new_path");
		if (newPath == null || newPath.isEmpty()) {
			sendError(patchResultStream, requestId, "Missing 'new_path'");
			return;
		}
		Long identifier = extractJsonLong(body, "identifier");
		String oldPath = extractJsonString(body, "old_path");
		long resourceId;
		if (identifier != null) {
			resourceId = identifier;
		} else if (oldPath != null && !oldPath.isEmpty()) {
			resourceId = FileUtils.getIdentifier(oldPath);
		} else {
			sendError(patchResultStream, requestId, "Must provide 'identifier' or 'old_path'");
			return;
		}

		boolean updated = RenameMetadataHandler.updatePath(resourceId, newPath);
		String status = updated ? "renamed" : "rename_not_found";
		StringBuilder json = new StringBuilder();
		json.append("{\"status\":\"").append(status).append("\"");
		json.append(",\"action\":\"rename\"");
		json.append(",\"request_id\":\"").append(HttpUtil.escapeJson(requestId != null ? requestId : "")).append("\"");
		json.append(",\"identifier\":").append(resourceId);
		json.append(",\"new_path\":\"").append(HttpUtil.escapeJson(newPath)).append("\"");
		json.append("}");
		send(patchResultStream, requestId, json.toString());
		LOG.info("Redis patch " + status + ": resource_id=" + resourceId + " -> " + newPath);
	}

	private void send(String stream, String key, String value) {
		try (Jedis jedis = pool.getResource()) {
			Map<String, String> fields = new HashMap<>();
			fields.put("key", key != null ? key : "");
			fields.put("value", value);
			jedis.xadd(stream, XAddParams.xAddParams().maxLen(100000).approximateTrimming(), fields);
		} catch (Exception e) {
			LOG.log(Level.SEVERE, "Failed to XADD to stream " + stream, e);
			throw new IllegalStateException("Failed to publish Redis result", e);
		}
	}

	private void sendError(String stream, String key, String message) {
		String json = "{\"status\":\"error\"" +
				",\"recording_id\":\"" + HttpUtil.escapeJson(key != null ? key : "") + "\"" +
				",\"error\":\"" + HttpUtil.escapeJson(message != null ? message : "unknown") + "\"}";
		send(stream, key, json);
	}

	/** Backfill errors name the track ({@code resource_id}), not a recording. */
	private void sendBackfillError(String resourceKey, String message) {
		String id = resourceKey != null && resourceKey.matches("-?[0-9]+") ? resourceKey : "null";
		String json = "{\"status\":\"error\"" +
				",\"resource_id\":" + id +
				",\"error\":\"" + HttpUtil.escapeJson(message != null ? message : "unknown") + "\"}";
		send(backfillResponseStream, resourceKey, json);
	}

	// ─────────────────────────────────────────────────────────────────────
	// Helpers (duplicated from PanakoKafkaWorker to avoid breaking encapsulation)
	// ─────────────────────────────────────────────────────────────────────

	private static List<int[]> extractSegments(String json) {
		if (json == null) return null;
		int idx = json.indexOf("\"segments\"");
		if (idx == -1) return null;
		int arrStart = json.indexOf('[', idx);
		if (arrStart == -1) return null;
		int arrEnd = json.indexOf(']', arrStart);
		if (arrEnd == -1) return null;
		String arrStr = json.substring(arrStart + 1, arrEnd);
		if (arrStr.trim().isEmpty()) return null;
		List<int[]> segments = new ArrayList<>();
		String[] parts = arrStr.split("\\},\\s*\\{");
		for (String part : parts) {
			part = part.replace("{", "").replace("}", "").trim();
			int startSec = extractInt(part, "start_seconds");
			int endSec = extractInt(part, "end_seconds");
			if (startSec >= 0 && endSec > startSec) {
				segments.add(new int[]{startSec, endSec});
			}
		}
		return segments.isEmpty() ? null : segments;
	}

	private static int extractInt(String fragment, String key) {
		int idx = fragment.indexOf("\"" + key + "\"");
		if (idx == -1) return -1;
		int colon = fragment.indexOf(':', idx);
		if (colon == -1) return -1;
		StringBuilder num = new StringBuilder();
		for (int i = colon + 1; i < fragment.length(); i++) {
			char c = fragment.charAt(i);
			if (c == ' ' || c == '\t') continue;
			if (c >= '0' && c <= '9') num.append(c);
			else if (num.length() > 0) break;
		}
		if (num.length() == 0) return -1;
		try { return Integer.parseInt(num.toString()); }
		catch (NumberFormatException e) { return -1; }
	}

	private static void persistExtras(int identifier, String filename, float duration,
									  int fingerprintCount, String title, String audioUrl) {
		boolean titlePresent = title != null && !title.isEmpty();
		boolean urlPresent = audioUrl != null && !audioUrl.isEmpty();
		if (!titlePresent && !urlPresent) return;

		boolean isOlaf = Config.get(Key.STRATEGY).equalsIgnoreCase("OLAF");
		if (isOlaf) {
			if (Config.get(Key.OLAF_STORAGE).equalsIgnoreCase("CLICKHOUSE")) {
				OlafStorageClickHouse.getInstance().storeMetadataExt(
						identifier, filename, duration, fingerprintCount,
						titlePresent ? title : null, urlPresent ? audioUrl : null);
			}
		} else {
			if (Config.get(Key.PANAKO_STORAGE).equalsIgnoreCase("CLICKHOUSE")) {
				PanakoStorageClickHouse.getInstance().storeMetadataExt(
						identifier, filename, duration, fingerprintCount,
						titlePresent ? title : null, urlPresent ? audioUrl : null);
			}
		}
	}

	private static String filenameFromUrl(String urlString) {
		try {
			String path = URI.create(urlString).getPath();
			if (path == null || path.isEmpty() || path.equals("/")) return null;
			int lastSlash = path.lastIndexOf('/');
			String name = lastSlash >= 0 ? path.substring(lastSlash + 1) : path;
			int q = name.indexOf('?');
			if (q > 0) name = name.substring(0, q);
			return name.isEmpty() ? null : name;
		} catch (Exception e) { return null; }
	}

	private static String extractJsonString(String json, String key) {
		if (json == null) return null;
		String search = "\"" + key + "\"";
		int idx = json.indexOf(search);
		if (idx == -1) return null;
		int colon = json.indexOf(':', idx + search.length());
		if (colon == -1) return null;
		int start = colon + 1;
		while (start < json.length() && Character.isWhitespace(json.charAt(start))) start++;
		// A null/non-string value must not consume the following field's name.
		if (start >= json.length() || json.charAt(start) != '"') return null;
		start++;
		int end = start;
		while (end < json.length()) {
			if (json.charAt(end) == '"' && json.charAt(end - 1) != '\\') break;
			end++;
		}
		if (end >= json.length()) return null;
		return json.substring(start, end);
	}

	private static Long extractJsonLong(String json, String key) {
		if (json == null) return null;
		String search = "\"" + key + "\"";
		int idx = json.indexOf(search);
		if (idx == -1) return null;
		int colon = json.indexOf(':', idx + search.length());
		if (colon == -1) return null;
		StringBuilder num = new StringBuilder();
		boolean started = false;
		for (int i = colon + 1; i < json.length(); i++) {
			char c = json.charAt(i);
			if (!started && (c == ' ' || c == '\t' || c == '\n' || c == '\r')) continue;
			if (c == '-' || (c >= '0' && c <= '9')) {
				num.append(c);
				started = true;
			} else if (started) {
				break;
			} else {
				return null;
			}
		}
		if (num.length() == 0) return null;
		try { return Long.parseLong(num.toString()); }
		catch (NumberFormatException e) { return null; }
	}

	/**
	 * Delete stale panako temp files older than {@code olderThanMinutes}.
	 * Covers download temp files, waveform chunks, and segment/refine artefacts.
	 * A previous crash before the finally block left these behind; over enough
	 * restarts they filled the container overlay filesystem.
	 */
	private static void sweepStaleTempFiles(int olderThanMinutes) {
		Path tmp = Path.of(System.getProperty("java.io.tmpdir", "/tmp"));
		long cutoff = System.currentTimeMillis() - (olderThanMinutes * 60_000L);
		String[] prefixes = {"panako_chunk_", "panako_redis_monitor_", "panako_redis_refine_", "panako_url_"};
		int deleted = 0;
		long bytes = 0;
		try (java.util.stream.Stream<Path> paths = Files.list(tmp)) {
			for (Path p : (Iterable<Path>) paths::iterator) {
				String name = p.getFileName().toString();
				boolean match = false;
				for (String pref : prefixes) {
					if (name.startsWith(pref)) { match = true; break; }
				}
				if (!match) continue;
				try {
					if (Files.getLastModifiedTime(p).toMillis() >= cutoff) continue;
					long sz = Files.size(p);
					Files.deleteIfExists(p);
					deleted++;
					bytes += sz;
				} catch (IOException ignored) {}
			}
		} catch (IOException e) {
			LOG.log(Level.FINE, "Temp sweep failed to list " + tmp, e);
			return;
		}
		if (deleted > 0) {
			LOG.info("Temp sweep: removed " + deleted + " stale file(s), " + (bytes / (1024 * 1024)) + " MiB freed");
		}
	}
}
