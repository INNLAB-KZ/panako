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
		return findBatch(java.util.Collections.singletonMap(0L, trackPrints), storage)
				.getOrDefault(0L, java.util.Collections.emptyList());
	}

	/**
	 * Finds several new tracks with one cold search.
	 *
	 * @param tracks Fingerprints per track key, {@code t1} counted from the track start
	 * @return Occurrences per track key, ordered by recording and start time; tracks
	 *         found nowhere are absent
	 */
	static Map<Long, List<Occurrence>> findBatch(Map<Long, List<OlafFingerprint>> tracks, OlafUnmatchedStorage storage) {
		int range = Config.getInt(Key.BACKFILL_QUERY_RANGE);
		List<OlafUnmatchedStorage.BatchPrint> prints = new ArrayList<>();
		Map<Long, Integer> trackLength = new HashMap<>();
		tracks.forEach((track, list) -> {
			int blocks = 0;
			for (OlafFingerprint p : list) {
				blocks = Math.max(blocks, p.t1);
				for (int delta = -range; delta <= range; delta++) {
					prints.add(new OlafUnmatchedStorage.BatchPrint(track, p.hash() + delta, p.t1));
				}
			}
			trackLength.put(track, blocks);
		});

		int bin = UnmatchedGaps.secondsToBlocks(2.0);
		int spanBins = 1;
		for (int blocks : trackLength.values()) spanBins = Math.max(spanBins, tolerance(blocks, bin) / bin + 2);
		long started = System.currentTimeMillis();
		long[] hitCount = {0};
		Map<Long, List<Occurrence>> result = new TreeMap<>();
		storage.findColdBatch(prints, Config.getInt(Key.BACKFILL_MAX_HITS_PER_HASH), bin,
				Config.getInt(Key.OLAF_MIN_HITS_UNFILTERED), spanBins, trackHits -> {
					hitCount[0] += trackHits.size();
					long track = trackHits.get(0).trackId;
					Map<String, List<OlafMatch>> byRecording = new TreeMap<>();
					for (OlafUnmatchedStorage.BatchHit hit : trackHits) {
						OlafMatch m = new OlafMatch();
						m.queryTime = hit.tAbs;
						m.matchTime = hit.t1;
						m.matchedNearHash = hit.hash;
						byRecording.computeIfAbsent(hit.recordingId, r -> new ArrayList<>()).add(m);
					}
					List<Occurrence> occurrences = new ArrayList<>();
					byRecording.forEach((recordingId, list) ->
							occurrences.addAll(matchRecording(recordingId, list, trackLength.get(track))));
					occurrences.sort(java.util.Comparator.comparing((Occurrence o) -> o.recordingId)
							.thenComparingDouble(o -> o.queryStart));
					if (!occurrences.isEmpty()) result.put(track, occurrences);
				});
		long[] hitsTotal = hitCount;
		LOG.info("Backfill batch: " + tracks.size() + " tracks, " + prints.size() + " lookups, "
				+ hitsTotal[0] + " candidate hits, " + result.size() + " tracks found, "
				+ (System.currentTimeMillis() - started) + "ms");
		return result;
	}

	/**
	 * Finds the plays of the track in one recording by time offset
	 * ({@code queryTime - matchTime}, the recording time where the track starts).
	 * Hits of one play share an offset, apart from drift from playback speed, while
	 * stray hits spread over all offsets. Time gaps cannot separate plays: stray hits
	 * fill the time between them. The densest 2-second offset bin seeds a candidate,
	 * which first takes every remaining hit within the speed tolerance of that offset
	 * ({@code OLAF_MAX_TIME_FACTOR} over the track length, at least 2 seconds).
	 * When that wide candidate fails validation, a narrow one (one bin either side) is
	 * tried instead: an edited broadcast that cuts a few seconds out of the track puts
	 * its parts at offsets closer together than the speed tolerance, and the alignment
	 * check rejects them as one play. Each part is then reported on its own.
	 */
	private static List<Occurrence> matchRecording(String recordingId, List<OlafMatch> hits, int trackBlocks) {
		int bin = UnmatchedGaps.secondsToBlocks(2.0);
		int tolerance = tolerance(trackBlocks, bin);
		int minUnfiltered = Config.getInt(Key.OLAF_MIN_HITS_UNFILTERED);

		// Hits sorted by offset (ties by input position), so a candidate is one index
		// range; bin counts are kept up to date as hits leave the pool. Each round then
		// costs the size of its candidate, not of the whole pool: a noisy recording has
		// dozens of dense bins, and recounting the pool every round dominated a batch.
		int n = hits.size();
		long[] keys = new long[n];
		for (int i = 0; i < n; i++) keys[i] = ((long) offset(hits.get(i)) << 32) | i;
		java.util.Arrays.sort(keys);
		int[] sortedOffset = new int[n];
		int[] sortedIndex = new int[n];
		for (int i = 0; i < n; i++) {
			sortedOffset[i] = (int) (keys[i] >> 32);
			sortedIndex[i] = (int) keys[i];
		}
		boolean[] removed = new boolean[n];
		Map<Integer, Integer> counts = new HashMap<>();
		for (OlafMatch m : hits) counts.merge(Math.floorDiv(offset(m), bin), 1, Integer::sum);
		int remaining = n;

		List<Occurrence> found = new ArrayList<>();
		while (remaining >= minUnfiltered) {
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
			int[] widths = tolerance > bin ? new int[]{tolerance, bin} : new int[]{bin};
			int from = 0;
			int to = 0;
			for (int width : widths) {
				from = lowerBound(sortedOffset, center - width);
				to = lowerBound(sortedOffset, center + width + 1);
				int[] picked = new int[to - from];
				int size = 0;
				for (int i = from; i < to; i++) {
					if (!removed[sortedIndex[i]]) picked[size++] = sortedIndex[i];
				}
				// Input order, as the pool had it.
				java.util.Arrays.sort(picked, 0, size);
				List<OlafMatch> candidate = new ArrayList<>(size);
				for (int i = 0; i < size; i++) candidate.add(hits.get(picked[i]));
				Occurrence o = evaluate(recordingId, candidate);
				if (o != null) {
					found.add(o);
					break;
				}
			}
			// The last candidate tried leaves the pool, matched or not, so the loop ends;
			// the narrow one leaves the most hits for later rounds.
			for (int i = from; i < to; i++) {
				int index = sortedIndex[i];
				if (removed[index]) continue;
				removed[index] = true;
				remaining--;
				int key = Math.floorDiv(sortedOffset[i], bin);
				int left = counts.get(key) - 1;
				if (left == 0) counts.remove(key); else counts.put(key, left);
			}
		}
		return dropOverlapped(found);
	}

	/** First position in the sorted array whose value is at least {@code value}. */
	private static int lowerBound(int[] sorted, int value) {
		int lo = 0;
		int hi = sorted.length;
		while (lo < hi) {
			int mid = (lo + hi) >>> 1;
			if (sorted[mid] < value) lo = mid + 1; else hi = mid;
		}
		return lo;
	}

	/**
	 * Drops weaker occurrences that mostly overlap a stronger one in recording time.
	 * A repeated part of the track (a chorus) also matches the recording at another
	 * track position, which shows up as a short, low-score occurrence inside the real play.
	 */
	private static List<Occurrence> dropOverlapped(List<Occurrence> found) {
		List<Occurrence> byScore = new ArrayList<>(found);
		byScore.sort((a, b) -> Integer.compare(b.score, a.score));
		List<Occurrence> kept = new ArrayList<>();
		for (Occurrence o : byScore) {
			boolean covered = false;
			for (Occurrence k : kept) {
				double overlap = Math.min(o.queryEnd, k.queryEnd) - Math.max(o.queryStart, k.queryStart);
				if (overlap > 0.5 * (o.queryEnd - o.queryStart)) { covered = true; break; }
			}
			if (!covered) kept.add(o);
		}
		return kept;
	}

	/** Widest offset distance from a seed bin centre at which the matcher still takes hits. */
	private static int tolerance(int trackBlocks, int bin) {
		double maxStretch = Math.max(Config.getFloat(Key.OLAF_MAX_TIME_FACTOR) - 1.0,
				1.0 - Config.getFloat(Key.OLAF_MIN_TIME_FACTOR));
		return Math.max(bin, (int) Math.ceil(trackBlocks * maxStretch));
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
