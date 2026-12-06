package be.panako.http;

import be.panako.strategy.olaf.OlafFingerprint;
import be.panako.strategy.olaf.OlafStrategy;
import be.panako.util.Config;
import be.panako.util.Key;

import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;

/**
 * Time arithmetic for unrecognized parts of a recording: which parts accepted tracks
 * cover, which gaps remain, and the fingerprints of those gaps with absolute {@code t1}.
 */
final class UnmatchedGaps {

	private UnmatchedGaps() {}

	/**
	 * Parts covered by accepted tracks, one interval per occurrence window. The
	 * envelope of a track is not used: a track played twice would otherwise cover
	 * everything between its two plays.
	 */
	static List<double[]> covered(List<MonitorHandler.MergedMatch> merged) {
		List<double[]> covered = new ArrayList<>();
		for (MonitorHandler.MergedMatch m : merged) {
			for (MonitorHandler.MatchWindow w : m.windows) {
				covered.add(new double[]{w.queryStart, w.queryEnd});
			}
		}
		return covered;
	}

	/**
	 * Parts of {@code [startSec, endSec)} not covered by any interval, keeping only
	 * gaps of at least {@code minGapSec} seconds. Overlapping intervals are merged.
	 */
	static List<double[]> gaps(List<double[]> covered, double startSec, double endSec, double minGapSec) {
		List<double[]> sorted = new ArrayList<>(covered);
		sorted.sort(Comparator.comparingDouble(a -> a[0]));
		List<double[]> gaps = new ArrayList<>();
		double cursor = startSec;
		for (double[] c : sorted) {
			if (c[1] <= cursor) continue;
			double gapEnd = Math.min(c[0], endSec);
			if (gapEnd - cursor >= minGapSec) gaps.add(new double[]{cursor, gapEnd});
			cursor = Math.max(cursor, c[1]);
			if (cursor >= endSec) break;
		}
		if (endSec - cursor >= minGapSec) gaps.add(new double[]{cursor, endSec});
		return gaps;
	}

	/**
	 * Decodes each gap once and returns its fingerprints with {@code t1} counted
	 * from the start of the recording. Assumes prints are decoded from audio, not
	 * read from the OLAF print cache.
	 */
	static List<OlafFingerprint> extract(OlafStrategy strategy, String filePath, List<double[]> gaps) {
		List<OlafFingerprint> all = new ArrayList<>();
		for (double[] gap : gaps) {
			// Long gaps are decoded in pieces: one hour of dense audio can exceed the
			// OLAF per-extraction print limit.
			for (double start = gap[0]; start < gap[1]; start += MAX_EXTRACT_SECONDS) {
				double length = Math.min(MAX_EXTRACT_SECONDS, gap[1] - start);
				int offsetBlocks = secondsToBlocks(start);
				for (OlafFingerprint p : strategy.toFingerprints(filePath, start, length)) {
					all.add(new OlafFingerprint(p.hash(), p.t1 + offsetBlocks));
				}
			}
		}
		return all;
	}

	/** Longest piece of audio decoded at once by {@link #extract}. */
	static final double MAX_EXTRACT_SECONDS = 600;

	/** Prints whose {@code t1} lies outside every covered interval: what is still unrecognized. */
	static List<OlafFingerprint> uncovered(List<OlafFingerprint> prints, List<double[]> covered) {
		double perBlock = secondsPerBlock();
		List<OlafFingerprint> rest = new ArrayList<>();
		for (OlafFingerprint p : prints) {
			double t = p.t1 * perBlock;
			boolean inside = false;
			for (double[] c : covered) {
				if (t >= c[0] && t <= c[1]) { inside = true; break; }
			}
			if (!inside) rest.add(p);
		}
		return rest;
	}

	static int secondsToBlocks(double seconds) {
		return (int) Math.round(seconds / secondsPerBlock());
	}

	static double secondsPerBlock() {
		return Config.getInt(Key.OLAF_STEP_SIZE) / (double) Config.getInt(Key.OLAF_SAMPLE_RATE);
	}
}
