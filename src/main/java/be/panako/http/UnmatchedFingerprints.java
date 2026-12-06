package be.panako.http;

import be.panako.strategy.Strategy;
import be.panako.strategy.olaf.OlafFingerprint;
import be.panako.strategy.olaf.OlafStrategy;
import be.panako.strategy.olaf.storage.OlafUnmatchedStorage;
import be.panako.util.Config;
import be.panako.util.Key;

import java.util.Collections;
import java.util.List;
import java.util.Optional;
import java.util.function.Supplier;
import java.util.logging.Level;
import java.util.logging.Logger;

/**
 * Worker-side use of {@link OlafUnmatchedStorage}. Storing is best effort: a failure
 * is logged and reported to the caller, and never fails recognition of the recording.
 *
 * <p>The storage is opened lazily and opened again after a failure, so a worker that
 * starts while ClickHouse or the tables are unavailable recovers without a restart.</p>
 */
final class UnmatchedFingerprints {

	private static final Logger LOG = Logger.getLogger(UnmatchedFingerprints.class.getName());

	private final Supplier<Optional<OlafUnmatchedStorage>> opener;
	private volatile OlafUnmatchedStorage storage;

	UnmatchedFingerprints(Supplier<Optional<OlafUnmatchedStorage>> opener) {
		this.opener = opener;
	}

	/** Uses the storage configured by {@link Key#UNMATCHED_ENABLED} and {@link Key#UNMATCHED_CLICKHOUSE_URL}. */
	static UnmatchedFingerprints fromConfig() {
		return new UnmatchedFingerprints(OlafUnmatchedStorage::fromConfig);
	}

	/** True when the feature is switched on; says nothing about whether ClickHouse is reachable. */
	static boolean enabledInConfig() {
		String url = Config.get(Key.UNMATCHED_CLICKHOUSE_URL);
		return Config.getBoolean(Key.UNMATCHED_ENABLED) && url != null && !url.trim().isEmpty();
	}

	/**
	 * Stores the fingerprints of every gap that accepted tracks leave in a recording
	 * scanned from start to end.
	 *
	 * @return {@code true} when the gaps were stored, or there were none to store
	 */
	boolean storeGaps(String recordingId, Strategy strategy, String filePath, double durationSec,
					  List<MonitorHandler.MergedMatch> merged) {
		if (recordingId == null || recordingId.trim().isEmpty()) {
			LOG.warning("Recording without recording_id; unmatched fingerprints not stored");
			return false;
		}
		try {
			if (!(strategy instanceof OlafStrategy)) {
				LOG.warning("Unmatched fingerprints need the OLAF strategy; not storing " + recordingId);
				return false;
			}
			OlafUnmatchedStorage target = open();
			if (target == null) return false;
			double minGap = Config.getFloat(Key.UNMATCHED_MIN_GAP_SECONDS);
			List<double[]> gaps = UnmatchedGaps.gaps(UnmatchedGaps.covered(merged), 0, durationSec, minGap);
			List<OlafFingerprint> prints = UnmatchedGaps.extract((OlafStrategy) strategy, filePath, gaps);
			target.insertHot(recordingId, prints);
			LOG.info("Unmatched gaps for " + recordingId + ": " + gaps.size() + " gaps, " + prints.size() + " fingerprints");
			return true;
		} catch (RuntimeException e) {
			LOG.log(Level.WARNING, "Could not store unmatched fingerprints for " + recordingId, e);
			storage = null;
			return false;
		}
	}

	/**
	 * Hot prints of one recording, ordered by {@code t1}. Empty when none are stored
	 * or the storage is unavailable; the caller then falls back to audio.
	 */
	List<OlafFingerprint> readHot(String recordingId) {
		if (recordingId == null || recordingId.trim().isEmpty()) return Collections.emptyList();
		try {
			OlafUnmatchedStorage target = open();
			return target == null ? Collections.emptyList() : target.readHot(recordingId);
		} catch (RuntimeException e) {
			LOG.log(Level.WARNING, "Could not read unmatched fingerprints for " + recordingId, e);
			storage = null;
			return Collections.emptyList();
		}
	}

	/**
	 * Stores the hot prints that refine still could not recognize in the cold table.
	 *
	 * @return {@code true} when stored, or nothing was left to store
	 */
	boolean storeCold(String recordingId, List<OlafFingerprint> hot, List<MonitorHandler.MergedMatch> merged) {
		try {
			OlafUnmatchedStorage target = open();
			if (target == null) return false;
			List<OlafFingerprint> rest = UnmatchedGaps.uncovered(hot, UnmatchedGaps.covered(merged));
			target.insertCold(recordingId, rest);
			LOG.info("Unmatched after refine for " + recordingId + ": " + rest.size() + " of " + hot.size() + " fingerprints");
			return true;
		} catch (RuntimeException e) {
			LOG.log(Level.WARNING, "Could not store cold unmatched fingerprints for " + recordingId, e);
			storage = null;
			return false;
		}
	}

	/**
	 * Searches the cold table for a newly added track. Unlike storing, a failure here
	 * is thrown, so the caller can publish an error result.
	 */
	java.util.Map<Long, List<BackfillMatcher.Occurrence>> backfillBatch(java.util.Map<Long, List<OlafFingerprint>> tracks) {
		OlafUnmatchedStorage target;
		try {
			target = open();
		} catch (RuntimeException e) {
			storage = null;
			throw e;
		}
		if (target == null) throw new IllegalStateException("Unmatched fingerprint storage is not configured");
		try {
			return BackfillMatcher.findBatch(tracks, target);
		} catch (RuntimeException e) {
			storage = null;
			throw e;
		}
	}

	List<BackfillMatcher.Occurrence> backfill(List<OlafFingerprint> trackPrints) {
		OlafUnmatchedStorage target;
		try {
			target = open();
		} catch (RuntimeException e) {
			storage = null;
			throw e;
		}
		if (target == null) throw new IllegalStateException("Unmatched fingerprint storage is not configured");
		try {
			return BackfillMatcher.find(trackPrints, target);
		} catch (RuntimeException e) {
			storage = null;
			throw e;
		}
	}

	private OlafUnmatchedStorage open() {
		OlafUnmatchedStorage current = storage;
		if (current == null) {
			current = opener.get().orElse(null);
			storage = current;
		}
		return current;
	}
}
