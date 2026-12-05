package be.panako.http;

import be.panako.strategy.olaf.OlafStrategy;
import be.panako.strategy.olaf.storage.OlafUnmatchedStorageMemory;
import be.panako.util.Config;
import be.panako.util.Key;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;
import java.util.List;
import java.util.stream.Collectors;

import static org.junit.jupiter.api.Assertions.*;

class BackfillMatcherTest {

	@TempDir Path directory;

	@BeforeEach
	void config() {
		Config config = Config.getInstance();
		config.set(Key.OLAF_CACHE_TO_FILE, "FALSE");
		config.set(Key.OLAF_USE_CACHED_PRINTS, "FALSE");
	}

	@Test
	void trackPlayedTwiceIsFoundTwiceAndNoiseRecordingNotAtAll() throws Exception {
		Path track = directory.resolve("track.wav");
		run("ffmpeg", "-v", "error", "-f", "lavfi", "-i", "anoisesrc=d=60:c=white:r=16000:s=4242",
				"-ac", "1", "-y", track.toString());
		// 0-40 noise, 40-100 track, 100-160 noise, 160-220 track, 220-240 noise.
		Path twice = directory.resolve("twice.wav");
		run("ffmpeg", "-v", "error",
				"-f", "lavfi", "-i", "anoisesrc=d=40:c=pink:r=16000:s=7",
				"-i", track.toString(),
				"-f", "lavfi", "-i", "anoisesrc=d=60:c=brown:r=16000:s=9",
				"-i", track.toString(),
				"-f", "lavfi", "-i", "anoisesrc=d=20:c=pink:r=16000:s=11",
				"-filter_complex", "[0][1][2][3][4]concat=n=5:v=0:a=1",
				"-ac", "1", "-ar", "16000", "-y", twice.toString());
		Path noise = directory.resolve("noise.wav");
		run("ffmpeg", "-v", "error", "-f", "lavfi", "-i", "anoisesrc=d=120:c=pink:r=16000:s=99",
				"-ac", "1", "-y", noise.toString());

		OlafStrategy strategy = new OlafStrategy();
		OlafUnmatchedStorageMemory cold = new OlafUnmatchedStorageMemory();
		cold.insertCold("rec-twice", strategy.toFingerprints(twice.toString()));
		cold.insertCold("rec-noise", strategy.toFingerprints(noise.toString()));

		List<BackfillMatcher.Occurrence> found = BackfillMatcher.find(strategy.toFingerprints(track.toString()), cold);

		assertEquals(List.of("rec-twice", "rec-twice"),
				found.stream().map(o -> o.recordingId).collect(Collectors.toList()));
		assertEquals(40, found.get(0).queryStart, 2.0);
		assertEquals(100, found.get(0).queryEnd, 2.0);
		assertEquals(160, found.get(1).queryStart, 2.0);
		assertEquals(220, found.get(1).queryEnd, 2.0);
		for (BackfillMatcher.Occurrence o : found) {
			assertEquals(0, o.refStart, 2.0);
			assertEquals(60, o.refEnd, 2.0);
			assertTrue(o.matchPercentage > 0.9, "percentage " + o.matchPercentage);
			assertEquals(1.0, o.timeFactor, 0.01);
		}
	}

	private static void run(String... command) throws Exception {
		Process process = new ProcessBuilder(command).redirectErrorStream(true).start();
		String output = new String(process.getInputStream().readAllBytes());
		assertEquals(0, process.waitFor(), output);
	}
}
