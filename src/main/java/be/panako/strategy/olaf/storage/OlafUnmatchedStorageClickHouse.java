package be.panako.strategy.olaf.storage;

import be.panako.strategy.olaf.OlafFingerprint;

import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.Collection;
import java.util.HashSet;
import java.util.List;
import java.util.Properties;
import java.util.Set;
import java.util.logging.Level;
import java.util.logging.Logger;

/**
 * Unmatched fingerprints in ClickHouse ({@code resources/sql/unmatched_tables.sql}).
 *
 * <p>The tables are created by hand on one server and are not replicated. This class
 * never creates them: it fails at start-up when they are missing, so a worker pointed
 * at the wrong server cannot quietly keep its own copy.</p>
 *
 * <p>Each insert is synchronous ({@code async_insert = 0}) and carries
 * {@code insert_deduplication_token} {@code <recording_id>:hot} or {@code <recording_id>:cold}. With {@code non_replicated_deduplication_window} set
 * on the tables, ClickHouse skips a retried insert for the same recording.</p>
 */
public final class OlafUnmatchedStorageClickHouse implements OlafUnmatchedStorage {

	private static final Logger LOG = Logger.getLogger(OlafUnmatchedStorageClickHouse.class.getName());

	static final String HOT_TABLE = "olaf_unmatched_hot";
	static final String COLD_TABLE = "olaf_unmatched_cold";
	static final String BATCH_TABLE = "olaf_backfill_batch";

	private static OlafUnmatchedStorageClickHouse instance;

	private final String jdbcUrl;

	/** Connects to {@code jdbcUrl} and checks that both tables exist. */
	public OlafUnmatchedStorageClickHouse(String jdbcUrl) {
		this.jdbcUrl = jdbcUrl;
		checkTables();
	}

	static synchronized OlafUnmatchedStorageClickHouse getInstance(String jdbcUrl) {
		if (instance == null || !instance.jdbcUrl.equals(jdbcUrl)) {
			instance = new OlafUnmatchedStorageClickHouse(jdbcUrl);
		}
		return instance;
	}

	private Connection getConnection() throws SQLException {
		return DriverManager.getConnection(jdbcUrl, OlafStorageClickHouse.connectionProperties());
	}

	private void checkTables() {
		try (Connection conn = getConnection(); Statement stmt = conn.createStatement()) {
			for (String table : new String[]{HOT_TABLE, COLD_TABLE}) {
				try (ResultSet rs = stmt.executeQuery("EXISTS TABLE " + table)) {
					if (!rs.next() || rs.getInt(1) != 1) {
						throw new IllegalStateException("Table " + table + " is missing at "
								+ OlafStorageClickHouse.redactJdbcUrl(jdbcUrl)
								+ "; apply resources/sql/unmatched_tables.sql on that server");
					}
				}
			}
			LOG.info("Unmatched fingerprint tables found at " + OlafStorageClickHouse.redactJdbcUrl(jdbcUrl));
		} catch (SQLException e) {
			throw new IllegalStateException("Unmatched fingerprint storage unavailable at "
					+ OlafStorageClickHouse.redactJdbcUrl(jdbcUrl) + ": " + e.getMessage(), e);
		}
	}

	@Override
	public void insertHot(String recordingId, List<OlafFingerprint> prints) {
		insert(HOT_TABLE, recordingId, "hot", prints);
	}

	@Override
	public void insertCold(String recordingId, List<OlafFingerprint> prints) {
		insert(COLD_TABLE, recordingId, "cold", prints);
	}

	private void insert(String table, String recordingId, String store, List<OlafFingerprint> prints) {
		if (prints.isEmpty()) return;
		// Synchronous on purpose: the production profile enables async_insert, and the
		// deduplication token must not depend on how the server buffers inserts.
		String sql = "INSERT INTO " + table + " (recording_id, t_abs, hash) SETTINGS async_insert = 0, insert_deduplication_token = "
				+ quote(recordingId + ":" + store) + " VALUES (?, ?, ?)";
		try (Connection conn = getConnection(); PreparedStatement ps = conn.prepareStatement(sql)) {
			for (OlafFingerprint print : prints) {
				ps.setString(1, recordingId);
				ps.setInt(2, print.t1);
				ps.setLong(3, print.hash());
				ps.addBatch();
			}
			ps.executeBatch();
			LOG.info("Stored " + prints.size() + " unmatched fingerprints (" + store + ") for " + recordingId);
		} catch (SQLException e) {
			LOG.log(Level.WARNING, "Failed to store unmatched fingerprints (" + store + ") for " + recordingId, e);
			throw new IllegalStateException("Failed to store unmatched fingerprints", e);
		}
	}

	/** Recording ids that already have rows in cold. */
	public Set<String> coldRecordingIds() {
		Set<String> ids = new HashSet<>();
		try (Connection conn = getConnection(); Statement stmt = conn.createStatement();
			 ResultSet rs = stmt.executeQuery("SELECT DISTINCT recording_id FROM " + COLD_TABLE)) {
			while (rs.next()) ids.add(rs.getString(1));
		} catch (SQLException e) {
			throw new IllegalStateException("Failed to list cold recordings", e);
		}
		return ids;
	}

	@Override
	public List<OlafFingerprint> readHot(String recordingId) {
		List<OlafFingerprint> prints = new ArrayList<>();
		try (Connection conn = getConnection();
			 PreparedStatement ps = conn.prepareStatement(
					 "SELECT t_abs, hash FROM " + HOT_TABLE + " WHERE recording_id = ? ORDER BY t_abs")) {
			ps.setString(1, recordingId);
			try (ResultSet rs = ps.executeQuery()) {
				while (rs.next()) {
					prints.add(new OlafFingerprint(rs.getLong(2), rs.getInt(1)));
				}
			}
		} catch (SQLException e) {
			throw new IllegalStateException("Failed to read unmatched fingerprints for " + recordingId, e);
		}
		return prints;
	}

	/** Batches of 1000 hashes keep the IN list small, as in {@link OlafStorageClickHouse#processQueryQueue}. */
	@Override
	public List<ColdHit> findCold(Collection<Long> hashes) {
		List<Long> all = new ArrayList<>(new java.util.LinkedHashSet<>(hashes));
		List<ColdHit> hits = new ArrayList<>();
		int batchSize = 1000;
		try (Connection conn = getConnection(); Statement stmt = conn.createStatement()) {
			for (int i = 0; i < all.size(); i += batchSize) {
				StringBuilder sql = new StringBuilder("SELECT recording_id, t_abs, hash FROM " + COLD_TABLE + " WHERE hash IN (");
				List<Long> batch = all.subList(i, Math.min(i + batchSize, all.size()));
				for (int j = 0; j < batch.size(); j++) {
					if (j > 0) sql.append(',');
					sql.append(batch.get(j).longValue());
				}
				sql.append(')');
				try (ResultSet rs = stmt.executeQuery(sql.toString())) {
					while (rs.next()) {
						hits.add(new ColdHit(rs.getString(1), rs.getInt(2), rs.getLong(3)));
					}
				}
			}
		} catch (SQLException e) {
			throw new IllegalStateException("Failed to search unmatched fingerprints", e);
		}
		return hits;
	}

	/**
	 * One backfill batch: upload the batch prints, mark the hashes too common in cold,
	 * then one query that joins cold with the batch, finds the dense offset bins and
	 * returns only the hits near them, ordered by track so they can be matched one
	 * track at a time. The cold table is read three times per batch, whatever the
	 * number of tracks.
	 */
	@Override
	public void findColdBatch(List<BatchPrint> prints, int maxPerHash, int binBlocks, int minHits, int spanBins,
							  java.util.function.Consumer<List<BatchHit>> perTrack) {
		if (prints.isEmpty()) return;
		String batch = quote(java.util.UUID.randomUUID().toString());
		String mine = "batch_id = " + batch + " AND track_id >= 0";
		// Shifting by a multiple of the bin keeps intDiv equal to floor division for
		// negative offsets (a track that started before the recording).
		long shift = (long) binBlocks * 1_000_000L;
		String hits = "SELECT q.track_id AS tr, c.recording_id AS rec, c.t_abs AS t_abs, q.t1 AS t1, c.hash AS hash,"
				+ " toUInt64(intDiv(c.t_abs - q.t1 + " + shift + ", " + binBlocks + ")) AS ob"
				+ " FROM (SELECT recording_id, t_abs, hash FROM " + COLD_TABLE
				+ " WHERE hash IN (SELECT hash FROM " + BATCH_TABLE + " WHERE " + mine + ")"
				+ " AND hash NOT IN (SELECT hash FROM " + BATCH_TABLE + " WHERE batch_id = " + batch + " AND track_id = -1)) AS c"
				+ " INNER JOIN (SELECT track_id, hash, t1 FROM " + BATCH_TABLE + " WHERE " + mine + ") AS q ON c.hash = q.hash";
		String near = "SELECT DISTINCT tr, rec, arrayJoin(arrayMap(x -> toUInt64(ob + x - " + spanBins + "), range("
				+ (2 * spanBins + 1) + "))) AS ob FROM (SELECT tr, rec, ob FROM (" + hits + ")"
				+ " GROUP BY tr, rec, ob HAVING count() >= " + minHits + ")";
		String sql = "SELECT h.tr, h.rec, h.t_abs, h.t1, h.hash FROM (" + hits + ") AS h INNER JOIN (" + near + ") AS s"
				+ " ON h.tr = s.tr AND h.rec = s.rec AND h.ob = s.ob ORDER BY h.tr"
				+ " SETTINGS max_threads = " + BATCH_MAX_THREADS + ", max_execution_time = " + BATCH_TIMEOUT_SECONDS;
		Properties properties = OlafStorageClickHouse.connectionProperties();
		properties.setProperty("socket_timeout", String.valueOf((BATCH_TIMEOUT_SECONDS + 60) * 1000L));
		try (Connection conn = DriverManager.getConnection(jdbcUrl, properties)) {
			try (PreparedStatement ps = conn.prepareStatement("INSERT INTO " + BATCH_TABLE
					+ " (batch_id, track_id, hash, t1) SETTINGS async_insert = 0 VALUES (" + batch + ", ?, ?, ?)")) {
				for (BatchPrint p : prints) {
					ps.setLong(1, p.trackId);
					ps.setLong(2, p.hash);
					ps.setInt(3, p.t1);
					ps.addBatch();
				}
				ps.executeBatch();
			}
			try (Statement stmt = conn.createStatement()) {
				stmt.execute("INSERT INTO " + BATCH_TABLE + " (batch_id, track_id, hash, t1) SELECT " + batch
						+ ", -1, hash, 0 FROM " + COLD_TABLE + " WHERE hash IN (SELECT hash FROM " + BATCH_TABLE
						+ " WHERE " + mine + ") GROUP BY hash HAVING count() > " + maxPerHash
						+ " SETTINGS async_insert = 0, max_threads = " + BATCH_MAX_THREADS);
				try (ResultSet rs = stmt.executeQuery(sql)) {
					List<BatchHit> current = new ArrayList<>();
					long track = Long.MIN_VALUE;
					while (rs.next()) {
						long t = rs.getLong(1);
						if (t != track && !current.isEmpty()) {
							perTrack.accept(current);
							current = new ArrayList<>();
						}
						track = t;
						current.add(new BatchHit(t, rs.getString(2), rs.getInt(3), rs.getInt(4), rs.getLong(5)));
					}
					if (!current.isEmpty()) perTrack.accept(current);
				}
			}
		} catch (SQLException e) {
			throw new IllegalStateException("Failed to search unmatched fingerprints in batch (is "
					+ BATCH_TABLE + " created? see resources/sql/unmatched_tables.sql)", e);
		}
	}

	/** Threads per batch query: the server also answers every monitor worker. */
	static final int BATCH_MAX_THREADS = 16;
	static final int BATCH_TIMEOUT_SECONDS = 1200;

	/** ClickHouse string literal; the token is built from a recording id, which is external input. */
	static String quote(String value) {
		return "'" + value.replace("\\", "\\\\").replace("'", "\\'") + "'";
	}
}
