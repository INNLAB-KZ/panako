package be.panako.strategy.olaf.storage;

import be.panako.strategy.olaf.OlafFingerprint;
import be.panako.util.Config;
import be.panako.util.Key;

import java.util.Collection;
import java.util.List;
import java.util.Optional;

/**
 * Fingerprints of the unrecognized parts of monitored recordings.
 *
 * <p>Stage-1 writes every gap to the hot store. Refine reads the hot store by
 * recording, scans it without audio and writes what it still could not recognize to
 * the cold store, where new catalog tracks are matched later.</p>
 *
 * <p>Each print's {@code t1} is the absolute OLAF block index in the recording. A
 * second insert for the same recording into the same store is ignored, so retried
 * tasks under at-least-once delivery do not double rows.</p>
 */
public interface OlafUnmatchedStorage {

	/** Stores Stage-1 gap prints of one recording in a single insert. */
	void insertHot(String recordingId, List<OlafFingerprint> prints);

	/** Returns the hot prints of one recording, ordered by {@code t1}; empty when none are stored. */
	List<OlafFingerprint> readHot(String recordingId);

	/** Stores the prints refine could not recognize, in a single insert. */
	void insertCold(String recordingId, List<OlafFingerprint> prints);

	/** One cold print of a recording whose hash was asked for. */
	final class ColdHit {
		public final String recordingId;
		public final int tAbs;
		public final long hash;

		public ColdHit(String recordingId, int tAbs, long hash) {
			this.recordingId = recordingId;
			this.tAbs = tAbs;
			this.hash = hash;
		}
	}

	/** Every cold print whose hash is one of {@code hashes}, across all recordings. */
	List<ColdHit> findCold(Collection<Long> hashes);

	/**
	 * The configured store, or empty when {@link Key#UNMATCHED_ENABLED} is false or
	 * {@link Key#UNMATCHED_CLICKHOUSE_URL} is empty.
	 */
	static Optional<OlafUnmatchedStorage> fromConfig() {
		String url = Config.get(Key.UNMATCHED_CLICKHOUSE_URL);
		if (!Config.getBoolean(Key.UNMATCHED_ENABLED) || url == null || url.trim().isEmpty()) {
			return Optional.empty();
		}
		return Optional.of(OlafUnmatchedStorageClickHouse.getInstance(url.trim()));
	}
}
