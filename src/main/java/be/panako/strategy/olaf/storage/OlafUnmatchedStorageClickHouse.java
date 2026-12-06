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

	/** ClickHouse string literal; the token is built from a recording id, which is external input. */
	static String quote(String value) {
		return "'" + value.replace("\\", "\\\\").replace("'", "\\'") + "'";
	}
}
