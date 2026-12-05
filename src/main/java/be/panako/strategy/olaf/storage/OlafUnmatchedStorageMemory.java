package be.panako.strategy.olaf.storage;

import be.panako.strategy.olaf.OlafFingerprint;

import java.util.ArrayList;
import java.util.Collections;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

/**
 * In-memory {@link OlafUnmatchedStorage} for tests. Like the ClickHouse tables, it
 * ignores a second insert for the same recording into the same store.
 */
public final class OlafUnmatchedStorageMemory implements OlafUnmatchedStorage {

	private final Map<String, List<OlafFingerprint>> hot = new ConcurrentHashMap<>();
	private final Map<String, List<OlafFingerprint>> cold = new ConcurrentHashMap<>();

	@Override
	public void insertHot(String recordingId, List<OlafFingerprint> prints) {
		if (!prints.isEmpty()) hot.putIfAbsent(recordingId, sorted(prints));
	}

	@Override
	public List<OlafFingerprint> readHot(String recordingId) {
		return hot.getOrDefault(recordingId, Collections.emptyList());
	}

	@Override
	public void insertCold(String recordingId, List<OlafFingerprint> prints) {
		if (!prints.isEmpty()) cold.putIfAbsent(recordingId, sorted(prints));
	}

	/** Cold prints of one recording, ordered by {@code t1}; empty when none are stored. */
	public List<OlafFingerprint> readCold(String recordingId) {
		return cold.getOrDefault(recordingId, Collections.emptyList());
	}

	private static List<OlafFingerprint> sorted(List<OlafFingerprint> prints) {
		List<OlafFingerprint> copy = new ArrayList<>(prints);
		copy.sort(Comparator.comparingInt(p -> p.t1));
		return Collections.unmodifiableList(copy);
	}
}
