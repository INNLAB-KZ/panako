package be.panako.strategy.olaf.storage;

import be.panako.strategy.olaf.OlafFingerprint;

import java.util.ArrayList;
import java.util.Collection;
import java.util.HashSet;
import java.util.Set;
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

	@Override
	public List<ColdHit> findCold(Collection<Long> hashes) {
		Set<Long> wanted = new HashSet<>(hashes);
		List<ColdHit> hits = new ArrayList<>();
		cold.forEach((recordingId, prints) -> {
			for (OlafFingerprint p : prints) {
				if (wanted.contains(p.hash())) hits.add(new ColdHit(recordingId, p.t1, p.hash()));
			}
		});
		return hits;
	}

	@Override
	public void findColdBatch(List<BatchPrint> prints, int maxPerHash, int binBlocks, int minHits, int spanBins,
							  java.util.function.Consumer<List<BatchHit>> perTrack) {
		Map<Long, List<BatchPrint>> byHash = new java.util.HashMap<>();
		for (BatchPrint p : prints) byHash.computeIfAbsent(p.hash, h -> new ArrayList<>()).add(p);
		Map<Long, Integer> coldCount = new java.util.HashMap<>();
		cold.forEach((recordingId, list) -> {
			for (OlafFingerprint p : list) if (byHash.containsKey(p.hash())) coldCount.merge(p.hash(), 1, Integer::sum);
		});
		List<BatchHit> hits = new ArrayList<>();
		cold.forEach((recordingId, list) -> {
			for (OlafFingerprint c : list) {
				List<BatchPrint> q = byHash.get(c.hash());
				if (q == null || coldCount.get(c.hash()) > maxPerHash) continue;
				for (BatchPrint b : q) hits.add(new BatchHit(b.trackId, recordingId, c.t1, b.t1, c.hash()));
			}
		});
		Map<String, Integer> bins = new java.util.HashMap<>();
		for (BatchHit h : hits) bins.merge(h.trackId + "|" + h.recordingId + "|" + Math.floorDiv(h.tAbs - h.t1, binBlocks), 1, Integer::sum);
		Set<String> near = new HashSet<>();
		bins.forEach((k, n) -> {
			if (n < minHits) return;
			int cut = k.lastIndexOf('|');
			long bin = Long.parseLong(k.substring(cut + 1));
			for (long d = -spanBins; d <= spanBins; d++) near.add(k.substring(0, cut + 1) + (bin + d));
		});
		java.util.TreeMap<Long, List<BatchHit>> byTrack = new java.util.TreeMap<>();
		for (BatchHit h : hits) {
			if (near.contains(h.trackId + "|" + h.recordingId + "|" + Math.floorDiv(h.tAbs - h.t1, binBlocks))) {
				byTrack.computeIfAbsent(h.trackId, t -> new ArrayList<>()).add(h);
			}
		}
		byTrack.values().forEach(perTrack);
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
