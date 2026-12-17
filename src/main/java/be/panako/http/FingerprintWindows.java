package be.panako.http;

import be.panako.strategy.QueryResult;
import be.panako.strategy.Strategy;
import be.panako.strategy.olaf.OlafFingerprint;
import be.panako.strategy.olaf.OlafStrategy;
import be.panako.util.Config;
import be.panako.util.Key;

import java.util.ArrayList;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashSet;
import java.util.List;

/**
 * Monitor windows cut from fingerprints that were extracted earlier, so part of a
 * recording can be scanned again without its audio.
 *
 * <p>Each print's {@code t1} is the absolute OLAF block index in the recording. A
 * window keeps the prints whose {@code t1} falls inside it, rebases {@code t1} to the
 * window start and queries them like a window cut from audio. Prints near the window
 * edges can differ slightly from prints of a separately decoded chunk, because the
 * peak filters see the neighbouring audio.</p>
 */
final class FingerprintWindows implements MonitorHandler.WindowQuerier {

	private final String label;
	private final List<OlafFingerprint> prints;
	private final int[] t1s;
	private final double secondsPerBlock;

	/**
	 * @param label Prefix for {@link QueryResult#queryPath}, usually the recording id
	 * @param prints Fingerprints with absolute {@code t1}, in any order
	 */
	FingerprintWindows(String label, List<OlafFingerprint> prints) {
		this.label = label;
		this.prints = new ArrayList<>(prints);
		this.prints.sort(Comparator.comparingInt(p -> p.t1));
		this.t1s = new int[this.prints.size()];
		for (int i = 0; i < t1s.length; i++) {
			t1s[i] = this.prints.get(i).t1;
		}
		this.secondsPerBlock = Config.getInt(Key.OLAF_STEP_SIZE) / (double) Config.getInt(Key.OLAF_SAMPLE_RATE);
	}

	/** Never returns {@code null}: the caller bounds the scan, so there is no end of audio to detect. */
	@Override
	public List<QueryResult> query(Strategy strategy, int offsetSec, int durationSec, int maxResults) {
		if (!(strategy instanceof OlafStrategy)) {
			throw new IllegalArgumentException("Fingerprint windows require the OLAF strategy");
		}
		int fromBlock = toBlock(offsetSec);
		int toBlock = toBlock(offsetSec + durationSec);
		int lo = lowerBound(fromBlock);
		int hi = lowerBound(toBlock);
		if (lo >= hi) {
			return Collections.emptyList();
		}

		List<OlafFingerprint> slice = new ArrayList<>(hi - lo);
		for (int i = lo; i < hi; i++) {
			OlafFingerprint p = prints.get(i);
			slice.add(new OlafFingerprint(p.hash(), p.t1 - fromBlock));
		}

		MonitorHandler.CollectingResultHandler handler = new MonitorHandler.CollectingResultHandler();
		String queryPath = label + "-" + offsetSec + "_" + (offsetSec + durationSec);
		((OlafStrategy) strategy).queryPrints(queryPath, slice, maxResults, new HashSet<>(), handler);
		return MonitorHandler.shift(handler.results, fromBlock * secondsPerBlock);
	}

	private int toBlock(double seconds) {
		return (int) Math.round(seconds / secondsPerBlock);
	}

	/** Index of the first print with {@code t1 >= block}. */
	private int lowerBound(int block) {
		int lo = 0;
		int hi = t1s.length;
		while (lo < hi) {
			int mid = (lo + hi) >>> 1;
			if (t1s[mid] < block) {
				lo = mid + 1;
			} else {
				hi = mid;
			}
		}
		return lo;
	}
}
