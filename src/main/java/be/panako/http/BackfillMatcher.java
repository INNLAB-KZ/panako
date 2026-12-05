package be.panako.http;

import be.panako.strategy.olaf.OlafFingerprint;
import be.panako.strategy.olaf.OlafMatch;
import be.panako.strategy.olaf.OlafStrategy;
import be.panako.strategy.olaf.storage.OlafUnmatchedStorage;
import be.panako.util.Config;
import be.panako.util.Key;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.logging.Logger;

/**
 * Finds where a newly added track played in recordings that were not recognized at
 * the time, using the cold unmatched fingerprints.
 *
 * <p>The roles of the usual query are kept: the recording is the query side
 * ({@code queryTime} = absolute block in the recording) and the track is the reference
 * side ({@code matchTime} = block in the track). Hits are grouped per recording and
 * split into plays by time offset, so a track played twice gives two
 * occurrences. Each occurrence goes through the same time alignment as a monitor
 * window ({@link OlafStrategy#filterHits}) and then the monitor score and percentage
 * thresholds.</p>
 */
final class BackfillMatcher {

	private static final Logger LOG = Logger.getLogger(BackfillMatcher.class.getName());

	/** One play of the track in one recording. Times in seconds. */
	static final class Occurrence {
		final String recordingId;
		final double queryStart;
		final double queryEnd;
		final double refStart;
		final double refEnd;
		final int score;
		final double matchPercentage;
		final double timeFactor;

		Occurrence(String recordingId, double queryStart, double queryEnd, double refStart, double refEnd,
				   int score, double matchPercentage, double timeFactor) {
			this.recordingId = recordingId;
			this.queryStart = queryStart;
			this.queryEnd = queryEnd;
			this.refStart = refStart;
			this.refEnd = refEnd;
			this.score = score;
			this.matchPercentage = matchPercentage;
			this.timeFactor = timeFactor;
		}
	}

	private BackfillMatcher() {}

	/**
	 * @param trackPrints Fingerprints of the new track, {@code t1} counted from its start
	 * @return Occurrences ordered by recording and start time
	 */
	static List<Occurrence> find(List<OlafFingerprint> trackPrints, OlafUnmatchedStorage storage) {
		int range = Config.getInt(Key.OLAF_QUERY_RANGE);
		Map<Long, List<Integer>> trackTimesByHash = new HashMap<>();
		for (OlafFingerprint p : trackPrints) {
			long hash = p.hash();
			for (int delta = -range; delta <= range; delta++) {
				trackTimesByHash.computeIfAbsent(hash + delta, h -> new ArrayList<>(1)).add(p.t1);
			}
		}

		List<OlafUnmatchedStorage.ColdHit> coldHits = storage.findCold(trackTimesByHash.keySet());
		int maxPerHash = Config.getInt(Key.BACKFILL_MAX_HITS_PER_HASH);
		Map<Long, Integer> hitsPerHash = new HashMap<>();
		for (OlafUnmatchedStorage.ColdHit hit : coldHits) hitsPerHash.merge(hit.hash, 1, Integer::sum);

		Map<String, List<OlafMatch>> byRecording = new TreeMap<>();
		int skipped = 0;
		for (OlafUnmatchedStorage.ColdHit hit : coldHits) {
			// Very common hashes (silence, tones) match everywhere and only add noise.
			if (hitsPerHash.get(hit.hash) > maxPerHash) { skipped++; continue; }
			for (int trackTime : trackTimesByHash.get(hit.hash)) {
				OlafMatch m = new OlafMatch();
				m.queryTime = hit.tAbs;
				m.matchTime = trackTime;
				m.matchedNearHash = hit.hash;
				byRecording.computeIfAbsent(hit.recordingId, r -> new ArrayList<>()).add(m);
			}
		}
		LOG.info("Backfill: " + trackPrints.size() + " track prints, " + coldHits.size() + " cold hits in "
				+ byRecording.size() + " recordings, " + skipped + " hits of common hashes skipped");

		List<Occurrence> occurrences = new ArrayList<>();
		int trackBlocks = 0;
		for (OlafFingerprint p : trackPrints) trackBlocks = Math.max(trackBlocks, p.t1);
		final int trackLength = trackBlocks;
		byRecording.forEach((recordingId, hits) -> {
			for (List<OlafMatch> cluster : splitByOffset(hits, trackLength)) {
				Occurrence o = evaluate(recordingId, cluster);
				if (o != null) occurrences.add(o);
			}
		});
		occurrences.sort(java.util.Comparator.comparing((Occurrence o) -> o.recordingId)
				.thenComparingDouble(o -> o.queryStart));
		return occurrences;
	}

	/**
	 * Splits hits of one recording into candidate plays by time offset
	 * ({@code queryTime - matchTime}, the recording time where the track starts).
	 * Hits of one play share an offset, apart from drift from playback speed, while
	 * stray hits spread over all offsets. Time gaps cannot separate plays: stray hits
	 * fill the time between them. The densest 2-second offset bin seeds a candidate;
	 * it takes every remaining hit within the speed tolerance of that offset
	 * ({@code OLAF_MAX_TIME_FACTOR} over the track length, at least 2 seconds).
	 */
	private static List<List<OlafMatch>> splitByOffset(List<OlafMatch> hits, int trackBlocks) {
		int bin = UnmatchedGaps.secondsToBlocks(2.0);
		double maxStretch = Math.max(Config.getFloat(Key.OLAF_MAX_TIME_FACTOR) - 1.0,
				1.0 - Config.getFloat(Key.OLAF_MIN_TIME_FACTOR));
		int tolerance = Math.max(bin, (int) Math.ceil(trackBlocks * maxStretch));
		int minUnfiltered = Config.getInt(Key.OLAF_MIN_HITS_UNFILTERED);

		List<OlafMatch> pool = new ArrayList<>(hits);
		List<List<OlafMatch>> candidates = new ArrayList<>();
		while (pool.size() >= minUnfiltered) {
			Map<Integer, Integer> counts = new HashMap<>();
			for (OlafMatch m : pool) counts.merge(Math.floorDiv(offset(m), bin), 1, Integer::sum);
			int bestBin = 0;
			int bestCount = 0;
			for (Map.Entry<Integer, Integer> e : counts.entrySet()) {
				if (e.getValue() > bestCount || (e.getValue() == bestCount && e.getKey() < bestBin)) {
					bestBin = e.getKey();
					bestCount = e.getValue();
				}
			}
			if (bestCount < minUnfiltered) break;
			int center = bestBin * bin + bin / 2;
			List<OlafMatch> candidate = new ArrayList<>();
			List<OlafMatch> rest = new ArrayList<>();
			for (OlafMatch m : pool) {
				if (Math.abs(offset(m) - center) <= tolerance) candidate.add(m); else rest.add(m);
			}
			candidates.add(candidate);
			pool = rest;
		}
		return candidates;
	}

	private static int offset(OlafMatch m) {
		return m.queryTime - m.matchTime;
	}

	private static Occurrence evaluate(String recordingId, List<OlafMatch> cluster) {
		int minUnfiltered = Config.getInt(Key.OLAF_MIN_HITS_UNFILTERED);
		if (cluster.size() < minUnfiltered) return null;
		OlafStrategy.FilteredHits aligned = OlafStrategy.filterHits(cluster, minUnfiltered);
		if (aligned == null || aligned.hits.size() <= Config.getInt(Key.OLAF_MIN_HITS_FILTERED)) return null;

		List<OlafMatch> hits = aligned.hits;
		double perBlock = UnmatchedGaps.secondsPerBlock();
		double queryStart = hits.get(0).queryTime * perBlock;
		double queryEnd = hits.get(hits.size() - 1).queryTime * perBlock;
		if (queryEnd - queryStart < Config.getFloat(Key.OLAF_MIN_MATCH_DURATION)) return null;

		int minMatch = Integer.MAX_VALUE;
		int maxMatch = Integer.MIN_VALUE;
		for (OlafMatch m : hits) {
			minMatch = Math.min(minMatch, m.matchTime);
			maxMatch = Math.max(maxMatch, m.matchTime);
		}
		double refStart = minMatch * perBlock;
		double refEnd = maxMatch * perBlock;
		// Share of reference seconds with at least one hit, as in the monitor.
		java.util.Set<Integer> seconds = new java.util.HashSet<>();
		for (OlafMatch m : hits) seconds.add((int) (m.matchTime * perBlock - refStart));
		double span = Math.ceil(refEnd - refStart);
		double percentage = span <= 0 ? 0 : Math.min(1.0, seconds.size() / span);

		int score = hits.size();
		if (score < Config.getInt(Key.MONITOR_MIN_SCORE) || percentage < Config.getFloat(Key.MONITOR_MIN_PERCENTAGE)) {
			return null;
		}
		return new Occurrence(recordingId, queryStart, queryEnd, refStart, refEnd, score, percentage, aligned.timeFactor);
	}
}
