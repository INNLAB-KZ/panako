package be.panako.http;

import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;

import static org.junit.jupiter.api.Assertions.*;

class UnmatchedGapsTest {

	@Test
	void nothingRecognizedLeavesOneGap() {
		assertGaps(UnmatchedGaps.gaps(List.of(), 0, 3600, 10), 0, 3600);
	}

	@Test
	void overlappingTracksMergeAndShortGapsAreDropped() {
		List<double[]> covered = List.of(
				new double[]{100, 300}, new double[]{250, 400},  // overlap
				new double[]{405, 600},                          // 5 s gap, below minimum
				new double[]{700, 3700});                        // runs past the end
		assertGaps(UnmatchedGaps.gaps(covered, 0, 3600, 10), 0, 100, 600, 700);
	}

	@Test
	void trackPlayedTwiceLeavesTheGapBetweenItsPlays() {
		MonitorHandler.MergedMatch m = new MonitorHandler.MergedMatch();
		m.windows.add(window(60, 240));
		m.windows.add(window(1800, 1980));
		List<double[]> covered = UnmatchedGaps.covered(List.of(m));
		assertGaps(UnmatchedGaps.gaps(covered, 0, 3600, 10), 0, 60, 240, 1800, 1980, 3600);
	}

	private static MonitorHandler.MatchWindow window(double start, double end) {
		MonitorHandler.MatchWindow w = new MonitorHandler.MatchWindow();
		w.queryStart = start;
		w.queryEnd = end;
		return w;
	}

	private static void assertGaps(List<double[]> gaps, double... bounds) {
		List<Double> flat = new ArrayList<>();
		for (double[] g : gaps) { flat.add(g[0]); flat.add(g[1]); }
		List<Double> expected = new ArrayList<>();
		for (double b : bounds) expected.add(b);
		assertEquals(expected, flat);
	}
}
