package be.panako.strategy.olaf.storage;

import be.panako.util.Config;
import be.panako.util.Key;

import java.sql.*;
import java.util.*;
import java.util.concurrent.TimeUnit;
import java.util.logging.Level;
import java.util.logging.Logger;

/**
 * ClickHouse-backed storage for OLAF fingerprints.
 *
 * <p>Schema (auto-created on first use):</p>
 * <pre>
 * CREATE TABLE olaf_fingerprints (
 *     hash       Int64,
 *     resource_id Int32,
 *     t1         Int32
 * ) ENGINE = MergeTree()
 * ORDER BY hash;
 *
 * CREATE TABLE olaf_metadata (
 *     resource_id Int64,
 *     path        String,
 *     duration    Float32,
 *     num_fingerprints Int32,
 *     title       Nullable(String),
 *     audio_url   Nullable(String)
 * ) ENGINE = ReplacingMergeTree()
 * ORDER BY resource_id;
 * </pre>
 *
 * <p>Pre-existing production tables created before {@code title} and
 * {@code audio_url} were introduced must be migrated once by running:</p>
 * <pre>
 * ALTER TABLE olaf_metadata ADD COLUMN IF NOT EXISTS title Nullable(String);
 * ALTER TABLE olaf_metadata ADD COLUMN IF NOT EXISTS audio_url Nullable(String);
 * </pre>
 */
public class OlafStorageClickHouse implements OlafStorage {

	private static final Logger LOG = Logger.getLogger(OlafStorageClickHouse.class.getName());

	private static OlafStorageClickHouse instance;
	private static volatile long metadataCacheTtlNanos;
	private static volatile int metadataCacheMaxEntries;

	private final String jdbcUrl;
	private final List<long[]> storeQueue = new ArrayList<>();
	private final ThreadLocal<List<Long>> queryQueue = ThreadLocal.withInitial(ArrayList::new);
	private final List<long[]> deleteQueue = new ArrayList<>();
	private final Map<Long, CachedMetadata> metadataCache = new LinkedHashMap<>(16, 0.75f, true);
	// Guarded by metadataCache. A local write invalidates any reads still in flight.
	private long metadataRevision;

	private OlafStorageClickHouse() {
		this.jdbcUrl = Config.get(Key.OLAF_CLICKHOUSE_URL);
		initSchema();
	}

	public static synchronized OlafStorageClickHouse getInstance() {
		if (instance == null) {
			instance = new OlafStorageClickHouse();
		}
		return instance;
	}

	/** Opt in to caching for device workers without initializing the storage or connecting to ClickHouse. */
	public static void enableMetadataCache(long ttlMillis, int maxEntries) {
		if (ttlMillis <= 0 || maxEntries <= 0) {
			throw new IllegalArgumentException("Metadata cache TTL and size must be positive");
		}
		metadataCacheMaxEntries = maxEntries;
		metadataCacheTtlNanos = TimeUnit.MILLISECONDS.toNanos(ttlMillis);
	}

	/** For tests only. Restore the default of reading metadata directly from ClickHouse. */
	static void disableMetadataCache() {
		metadataCacheTtlNanos = 0;
		metadataCacheMaxEntries = 0;
	}

	private Connection getConnection() throws SQLException {
		return DriverManager.getConnection(jdbcUrl, connectionProperties());
	}

	/** JDBC timeouts and socket settings shared by every OLAF ClickHouse connection. */
	static Properties connectionProperties() {
		Properties properties = new Properties();
		// JDBC v2 defaults socket_timeout to zero (unbounded). Thread interruption
		// does not unblock a stalled HTTP response body, pinning a worker forever.
		// These are millisecond inactivity limits, not a recording/query deadline.
		// Explicit JDBC URL properties take precedence in driver 0.9.8.
		properties.setProperty("socket_timeout", "60000");
		properties.setProperty("connection_timeout", "5000");
		properties.setProperty("connection_request_timeout", "5000");
		// JDBC 0.9.8 fixes socket buffers at 804800 bytes, disabling Linux TCP
		// autotuning. Host caps can reduce that further and limit distant reads.
		// Zero leaves sizing to the OS in the driver's Apache HTTP transport.
		properties.setProperty("socket_rcvbuf", "0");
		properties.setProperty("socket_sndbuf", "0");
		return properties;
	}

	/** Open a connection with the same timeouts as storage queries. The caller closes it. */
	public Connection openConnection() throws SQLException {
		return getConnection();
	}

	private void initSchema() {
		try (Connection conn = getConnection(); Statement stmt = conn.createStatement()) {
			stmt.execute("CREATE TABLE IF NOT EXISTS olaf_fingerprints (" +
					"hash Int64, " +
					"resource_id Int32, " +
					"t1 Int32" +
					") ENGINE = MergeTree() " +
					"ORDER BY hash " +
					"SETTINGS index_granularity = 8192");

			stmt.execute("CREATE TABLE IF NOT EXISTS olaf_metadata (" +
					"resource_id Int64, " +
					"path String, " +
					"duration Float32, " +
					"num_fingerprints Int32, " +
					"title Nullable(String), " +
					"audio_url Nullable(String)" +
					") ENGINE = ReplacingMergeTree() " +
					"ORDER BY resource_id");

			LOG.info("ClickHouse schema initialized at " + redactJdbcUrl(jdbcUrl));
		} catch (SQLException e) {
			LOG.log(Level.SEVERE, "Failed to initialize ClickHouse schema", e);
			throw new RuntimeException("ClickHouse init failed: " + e.getMessage(), e);
		}
	}

	// ===================== STORE =====================

	@Override
	public void storeMetadata(long resourceID, String resourcePath, float duration, int numberOfFingerprints) {
		storeMetadataExt(resourceID, resourcePath, duration, numberOfFingerprints, null, null);
	}

	/**
	 * Store metadata including the optional descriptive {@code title} and
	 * {@code audio_url} fields. Either of those fields may be {@code null}.
	 *
	 * <p>Uses the same {@code INSERT} statement as {@link #storeMetadata}; the
	 * underlying {@code ReplacingMergeTree} engine deduplicates rows by
	 * {@code resource_id} on background merge, so calling this method after a
	 * previous {@code storeMetadata} (e.g. one issued by upstream strategy
	 * code) safely overwrites the existing entry.</p>
	 */
	public void storeMetadataExt(long resourceID, String resourcePath, float duration, int numberOfFingerprints,
								 String title, String audioUrl) {
		try (Connection conn = getConnection();
			 PreparedStatement ps = conn.prepareStatement(
					 "INSERT INTO olaf_metadata (resource_id, path, duration, num_fingerprints, title, audio_url) VALUES (?, ?, ?, ?, ?, ?)")) {
			ps.setLong(1, resourceID);
			ps.setString(2, resourcePath);
			ps.setFloat(3, duration);
			ps.setInt(4, numberOfFingerprints);
			if (title == null) ps.setNull(5, Types.VARCHAR); else ps.setString(5, title);
			if (audioUrl == null) ps.setNull(6, Types.VARCHAR); else ps.setString(6, audioUrl);
			ps.executeUpdate();
			invalidateMetadata(List.of(resourceID));
		} catch (SQLException e) {
			LOG.log(Level.SEVERE, "Failed to store metadata", e);
			throw new IllegalStateException("Failed to store OLAF metadata", e);
		}
	}

	/**
	 * Update only the {@code path} column of an existing metadata row, identified
	 * by {@code resourceID}. All other columns (duration, num_fingerprints, title,
	 * audio_url) are preserved by re-inserting them. The {@code ReplacingMergeTree}
	 * engine collapses the duplicate row on the next background merge so the
	 * latest insert wins.
	 *
	 * <p>Returns {@code true} when the row was found and a new version with the
	 * updated path was written; {@code false} when no row exists for the given
	 * {@code resourceID} (no-op).</p>
	 *
	 * <p>The underlying fingerprints in {@code olaf_fingerprints} are not touched
	 * — only the descriptive {@code path} label changes.</p>
	 */
	public boolean updateMetadataPath(long resourceID, String newPath) {
		try (Connection conn = getConnection();
			 PreparedStatement select = conn.prepareStatement(
					 "SELECT duration, num_fingerprints, title, audio_url FROM olaf_metadata FINAL WHERE resource_id = ? LIMIT 1")) {
			select.setLong(1, resourceID);
			try (ResultSet rs = select.executeQuery()) {
				if (!rs.next()) return false;
				float duration = rs.getFloat(1);
				int fpCount = rs.getInt(2);
				String title = rs.getString(3);
				if (rs.wasNull()) title = null;
				String audioUrl = rs.getString(4);
				if (rs.wasNull()) audioUrl = null;
				storeMetadataExt(resourceID, newPath, duration, fpCount, title, audioUrl);
				return true;
			}
		} catch (SQLException e) {
			LOG.log(Level.SEVERE, "Failed to update metadata path for resource_id=" + resourceID, e);
			return false;
		}
	}

	/**
	 * Delete all rows for {@code resourceID} from both {@code olaf_fingerprints}
	 * and {@code olaf_metadata}; see {@link #deleteByResourceIds}.
	 *
	 * <p>Returns the fingerprint count recorded in the metadata before deletion,
	 * or {@code -1} on SQL error.</p>
	 */
	public long deleteByResourceId(long resourceID) {
		try {
			return deleteByResourceIds(Collections.singletonList(resourceID)).get(resourceID);
		} catch (IllegalStateException e) {
			LOG.log(Level.SEVERE, "Failed to delete resource_id=" + resourceID, e);
			return -1;
		}
	}

	/**
	 * Delete fingerprints and metadata of several resources with one statement
	 * per table and no per-resource queries.
	 *
	 * <p>{@code resource_id} is not the sort key of {@code olaf_fingerprints}, and
	 * a lightweight delete there is a mutation that rewrites the row mask of the
	 * whole table. On production that takes minutes, far beyond the JDBC socket
	 * timeout, so the fingerprint delete is only queued. The metadata delete is
	 * small and waits for every replica: matches without metadata are dropped by
	 * query and monitor, so a deleted resource stops matching at once. Rows
	 * inserted later are not affected by the queued delete.</p>
	 *
	 * <p>Returns, per resource, the fingerprint count stored in its metadata
	 * ({@code 0} when no metadata exists). Throws when ClickHouse fails, so
	 * callers never report a delete that did not happen; retrying is safe.</p>
	 */
	public Map<Long, Long> deleteByResourceIds(Collection<Long> resourceIDs) {
		Map<Long, Long> counts = new LinkedHashMap<>();
		if (resourceIDs.isEmpty()) return counts;
		StringBuilder ids = new StringBuilder();
		for (long id : resourceIDs) {
			if (counts.put(id, 0L) != null) continue;
			if (ids.length() > 0) ids.append(',');
			ids.append(id);
		}
		try (Connection conn = getConnection(); Statement stmt = conn.createStatement()) {
			try (ResultSet rs = stmt.executeQuery("SELECT resource_id, max(num_fingerprints) FROM olaf_metadata FINAL"
					+ " WHERE resource_id IN (" + ids + ") GROUP BY resource_id")) {
				while (rs.next()) counts.put(rs.getLong(1), Math.max(0L, rs.getLong(2)));
			}
			// Stay below the 60 s socket timeout so the real ClickHouse error reaches the caller.
			stmt.execute("DELETE FROM olaf_metadata WHERE resource_id IN (" + ids + ")"
					+ " SETTINGS lightweight_deletes_sync = 2, max_execution_time = 45");
			invalidateMetadata(counts.keySet());
			stmt.execute("DELETE FROM olaf_fingerprints WHERE resource_id IN (" + ids + ")"
					+ " SETTINGS lightweight_deletes_sync = 0");
			return counts;
		} catch (SQLException e) {
			throw new IllegalStateException("Failed to delete OLAF resources " + ids + ": " + describe(e), e);
		}
	}

	/** The messages of {@code e} and its causes; the JDBC driver keeps the ClickHouse error in a cause. */
	public static String describe(Throwable e) {
		StringBuilder text = new StringBuilder();
		Set<String> seen = new HashSet<>();
		for (Throwable t = e; t != null && seen.size() < 5; t = t.getCause()) {
			String message = t.getMessage();
			if (message == null || !seen.add(message)) continue;
			if (text.length() > 0) text.append(" <- ");
			text.append(message.length() > 500 ? message.substring(0, 500) : message);
		}
		return text.length() == 0 ? e.getClass().getSimpleName() : text.toString();
	}

	@Override
	public void addToStoreQueue(long fingerprintHash, int resourceIdentifier, int t1) {
		storeQueue.add(new long[]{fingerprintHash, resourceIdentifier, t1});
	}

	@Override
	public void processStoreQueue() {
		if (storeQueue.isEmpty()) return;

		try (Connection conn = getConnection();
			 PreparedStatement ps = conn.prepareStatement(
					 "INSERT INTO olaf_fingerprints (hash, resource_id, t1) VALUES (?, ?, ?)")) {
			for (long[] entry : storeQueue) {
				ps.setLong(1, entry[0]);
				ps.setInt(2, (int) entry[1]);
				ps.setInt(3, (int) entry[2]);
				ps.addBatch();
			}
			ps.executeBatch();
			LOG.info("Stored " + storeQueue.size() + " fingerprints to ClickHouse");
		} catch (SQLException e) {
			LOG.log(Level.SEVERE, "Failed to process store queue (" + storeQueue.size() + " items)", e);
			throw new IllegalStateException("Failed to store OLAF fingerprints", e);
		} finally {
			storeQueue.clear();
		}
	}

	@Override
	public void clearStoreQueue() {
		storeQueue.clear();
	}

	// ===================== QUERY =====================

	@Override
	public void addToQueryQueue(long queryHash) {
		queryQueue.get().add(queryHash);
	}

	@Override
	public void processQueryQueue(Map<Long, List<OlafHit>> matchAccumulator, int range, Set<Integer> resourcesToAvoid) {
		queryQueuedHashes(matchAccumulator, range, resourcesToAvoid, null);
	}

	@Override
	public void processQueryQueue(Map<Long, List<OlafHit>> matchAccumulator, int range,
			Set<Integer> resourcesToAvoid, Set<Integer> onlyResources) {
		queryQueuedHashes(matchAccumulator, range, resourcesToAvoid, Objects.requireNonNull(onlyResources));
	}

	private void queryQueuedHashes(Map<Long, List<OlafHit>> matchAccumulator, int range,
			Set<Integer> resourcesToAvoid, Set<Integer> onlyResources) {
		List<Long> queue = queryQueue.get();
		if (queue.isEmpty()) return;

		try (Connection conn = getConnection()) {
			// Build IN clause with hash range expansion
			Set<Long> expandedHashes = new HashSet<>();
			Map<Long, Long> nearToOriginal = new HashMap<>();
			for (long queryHash : queue) {
                checkQueryCancelled();
				for (int delta = -range; delta <= range; delta++) {
					long nearHash = queryHash + delta;
					expandedHashes.add(nearHash);
					nearToOriginal.put(nearHash, queryHash);
				}
			}

			// Query in batches to avoid too-large IN clauses.
			// 10000 caused 4-5M read_rows per query (bloom filter FP rate explodes with big IN sets);
			// 1000 keeps bloom effective and brings p99 from ~18s down to ~2s.
			List<Long> hashList = new ArrayList<>(expandedHashes);
			int batchSize = 1000;

			for (int i = 0; i < hashList.size(); i += batchSize) {
                checkQueryCancelled();
				List<Long> batch = hashList.subList(i, Math.min(i + batchSize, hashList.size()));

				try (Statement stmt = conn.createStatement();
					 ResultSet rs = stmt.executeQuery(buildQuerySql(batch, onlyResources))) {
					int rowCount = 0;
					while (rs.next()) {
                        if ((rowCount++ & 1023) == 0) checkQueryCancelled();
						long dbHash = rs.getLong("hash");
						int resourceID = rs.getInt("resource_id");
						int t1 = rs.getInt("t1");

						if (resourcesToAvoid.contains(resourceID)
								|| (onlyResources != null && !onlyResources.contains(resourceID))) continue;

						Long originalHash = nearToOriginal.get(dbHash);
						if (originalHash == null) continue;

						OlafHit hit = new OlafHit(originalHash, dbHash, t1, resourceID);
						matchAccumulator.computeIfAbsent(originalHash, k -> new ArrayList<>()).add(hit);
					}
				}
			}
            checkQueryCancelled();
		} catch (SQLException e) {
			LOG.log(Level.SEVERE, "Failed to process query queue", e);
			// A failed batch invalidates the entire lookup, including earlier batches.
			matchAccumulator.clear();
			throw new IllegalStateException("Failed to query OLAF fingerprints", e);
		} catch (RuntimeException e) {
			matchAccumulator.clear();
			throw e;
		} finally {
			queue.clear();
		}
	}

	static String buildQuerySql(List<Long> hashes, Set<Integer> onlyResources) {
		StringBuilder sql = new StringBuilder("SELECT hash, resource_id, t1 FROM olaf_fingerprints WHERE hash IN (");
		for (int i = 0; i < hashes.size(); i++) {
			if (i > 0) sql.append(',');
			sql.append(hashes.get(i));
		}
		sql.append(')');
		if (onlyResources == null) return sql.toString();
		if (onlyResources.isEmpty()) return sql.append(" AND 0").toString();

		StringJoiner ids = new StringJoiner(",", " AND resource_id IN (", ")");
		for (int resourceId : onlyResources) {
			ids.add(Integer.toString(resourceId));
		}
		return sql.append(ids).toString();
	}

    private static void checkQueryCancelled() {
        if (Thread.currentThread().isInterrupted()) {
            throw new java.util.concurrent.CancellationException("OLAF query cancelled");
        }
    }

	// ===================== DELETE =====================

	@Override
	public void addToDeleteQueue(long fingerprintHash, int resourceIdentifier, int t1) {
		deleteQueue.add(new long[]{fingerprintHash, resourceIdentifier, t1});
	}

	@Override
	public void processDeleteQueue() {
		if (deleteQueue.isEmpty()) return;

		// Collect resource IDs to delete
		Set<Integer> resourceIds = new HashSet<>();
		for (long[] entry : deleteQueue) {
			resourceIds.add((int) entry[1]);
		}

		try (Connection conn = getConnection(); Statement stmt = conn.createStatement()) {
			for (int resourceId : resourceIds) {
				stmt.execute("ALTER TABLE olaf_fingerprints DELETE WHERE resource_id = " + resourceId);
			}
			LOG.info("Deleted fingerprints for " + resourceIds.size() + " resources from ClickHouse");
		} catch (SQLException e) {
			LOG.log(Level.SEVERE, "Failed to process delete queue", e);
		} finally {
			deleteQueue.clear();
		}
	}

	@Override
	public void deleteMetadata(long resourceID) {
		try (Connection conn = getConnection(); Statement stmt = conn.createStatement()) {
			stmt.execute("ALTER TABLE olaf_metadata DELETE WHERE resource_id = " + resourceID);
			invalidateMetadata(List.of(resourceID));
		} catch (SQLException e) {
			LOG.log(Level.SEVERE, "Failed to delete metadata for " + resourceID, e);
		}
	}

	// ===================== METADATA =====================

	private static final class CachedMetadata {
		private final long loadedAtNanos = System.nanoTime();
		private final OlafResourceMetadataExt row;

		CachedMetadata(OlafResourceMetadataExt row) {
			this.row = row;
		}

		// Keep the mutable base private even on the first read.
		OlafResourceMetadataExt copy() {
			OlafResourceMetadata base = new OlafResourceMetadata();
			base.identifier = row.base.identifier;
			base.path = row.base.path;
			base.duration = row.base.duration;
			base.numFingerprints = row.base.numFingerprints;
			return new OlafResourceMetadataExt(base, row.title, row.audioUrl);
		}
	}

	private void invalidateMetadata(Collection<Long> identifiers) {
		synchronized (metadataCache) {
			metadataRevision++;
			identifiers.forEach(metadataCache::remove);
		}
	}

	@Override
	public OlafResourceMetadata getMetadata(long identifier) {
		OlafResourceMetadataExt ext = getMetadataExt(identifier);
		return ext == null ? null : ext.base;
	}

	/**
	 * Read the full metadata row, including the optional {@code title} and
	 * {@code audio_url} fields. Returns {@code null} when no row exists.
	 */
	public OlafResourceMetadataExt getMetadataExt(long identifier) {
		long ttlNanos = metadataCacheTtlNanos;
		if (ttlNanos == 0) return readMetadataExt(identifier);

		long revision;
		synchronized (metadataCache) {
			CachedMetadata cached = metadataCache.get(identifier);
			if (cached != null) {
				if (System.nanoTime() - cached.loadedAtNanos < ttlNanos) return cached.copy();
				metadataCache.remove(identifier);
			}
			revision = metadataRevision;
		}

		// Do not hold the cache lock while waiting for ClickHouse.
		OlafResourceMetadataExt row = readMetadataExt(identifier);
		if (row == null) return null;
		CachedMetadata loaded = new CachedMetadata(row);
		synchronized (metadataCache) {
			if (revision == metadataRevision) {
				metadataCache.put(identifier, loaded);
				while (metadataCache.size() > metadataCacheMaxEntries) {
					metadataCache.remove(metadataCache.keySet().iterator().next());
				}
			}
		}
		return loaded.copy();
	}

	private OlafResourceMetadataExt readMetadataExt(long identifier) {
		try (Connection conn = getConnection();
			 PreparedStatement ps = conn.prepareStatement(
					 "SELECT resource_id, path, duration, num_fingerprints, title, audio_url FROM olaf_metadata FINAL WHERE resource_id = ?")) {
			ps.setLong(1, identifier);
			try (ResultSet rs = ps.executeQuery()) {
				if (rs.next()) {
					OlafResourceMetadata meta = new OlafResourceMetadata();
					meta.identifier = rs.getInt("resource_id");
					meta.path = rs.getString("path");
					meta.duration = rs.getFloat("duration");
					meta.numFingerprints = rs.getInt("num_fingerprints");
					String title = rs.getString("title");
					if (rs.wasNull()) title = null;
					String audioUrl = rs.getString("audio_url");
					if (rs.wasNull()) audioUrl = null;
					return new OlafResourceMetadataExt(meta, title, audioUrl);
				}
			}
		} catch (SQLException e) {
			LOG.log(Level.SEVERE, "Failed to get metadata for " + identifier, e);
		}
		return null;
	}

	// ===================== STATS =====================

	@Override
	public void printStatistics(boolean printDetailedStats) {
		try (Connection conn = getConnection(); Statement stmt = conn.createStatement()) {
			ResultSet rs = stmt.executeQuery("SELECT count() FROM olaf_fingerprints");
			if (rs.next()) System.out.println("Fingerprints: " + rs.getLong(1));
			rs.close();

			rs = stmt.executeQuery("SELECT count() FROM olaf_metadata FINAL");
			if (rs.next()) System.out.println("Audio items: " + rs.getLong(1));
			rs.close();
		} catch (SQLException e) {
			LOG.log(Level.SEVERE, "Failed to print statistics", e);
		}
	}

	@Override
	public void clear() {
		try (Connection conn = getConnection(); Statement stmt = conn.createStatement()) {
			stmt.execute("TRUNCATE TABLE olaf_fingerprints");
			stmt.execute("TRUNCATE TABLE olaf_metadata");
			synchronized (metadataCache) {
				metadataRevision++;
				metadataCache.clear();
			}
			LOG.info("ClickHouse tables cleared");
		} catch (SQLException e) {
			LOG.log(Level.SEVERE, "Failed to clear tables", e);
		}
	}
	/** Drops the query string (user, password and other options) before logging a JDBC URL. */
	static String redactJdbcUrl(String url) {
		if (url == null) return null;
		int q = url.indexOf('?');
		return q < 0 ? url : url.substring(0, q) + "?<redacted>";
	}
}
