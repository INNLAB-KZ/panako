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

	@Test
	void editedPlayWithSecondsCutOutIsFoundInParts() throws Exception {
		Path track = directory.resolve("track.wav");
		run("ffmpeg", "-v", "error", "-f", "lavfi", "-i", "anoisesrc=d=120:c=white:r=16000:s=4242",
				"-ac", "1", "-y", track.toString());
		// Radio edit: 0-40 noise, track 0-50 at 40-90, track 62-120 at 90-148 (12 s cut), 148-188 noise.
		// The two parts sit 12 s apart in offset, inside the 5 % speed tolerance of a 120 s track.
		Path edited = directory.resolve("edited.wav");
		run("ffmpeg", "-v", "error",
				"-f", "lavfi", "-i", "anoisesrc=d=40:c=pink:r=16000:s=7",
				"-i", track.toString(),
				"-i", track.toString(),
				"-f", "lavfi", "-i", "anoisesrc=d=40:c=brown:r=16000:s=9",
				"-filter_complex", "[1]atrim=0:50,asetpts=N/SR/TB[a];[2]atrim=62:120,asetpts=N/SR/TB[b];"
						+ "[0][a][b][3]concat=n=4:v=0:a=1",
				"-ac", "1", "-ar", "16000", "-y", edited.toString());

		OlafStrategy strategy = new OlafStrategy();
		OlafUnmatchedStorageMemory cold = new OlafUnmatchedStorageMemory();
		cold.insertCold("rec-edited", strategy.toFingerprints(edited.toString()));

		List<BackfillMatcher.Occurrence> found = BackfillMatcher.find(strategy.toFingerprints(track.toString()), cold);

		assertEquals(2, found.size(), "one occurrence per part of the edit");
		assertEquals(40, found.get(0).queryStart, 2.0);
		assertEquals(90, found.get(0).queryEnd, 2.0);
		assertEquals(0, found.get(0).refStart, 2.0);
		assertEquals(90, found.get(1).queryStart, 2.0);
		assertEquals(148, found.get(1).queryEnd, 2.0);
		assertEquals(62, found.get(1).refStart, 2.0);
	}

	@Test
	void repeatedPartOfTrackInsideAPlayIsNotReportedTwice() throws Exception {
		// Track with a "chorus": a 15 s noise segment that appears at 20 s and again at 70 s.
		Path chorus = directory.resolve("chorus.wav");
		run("ffmpeg", "-v", "error", "-f", "lavfi", "-i", "anoisesrc=d=15:c=white:r=16000:s=55",
				"-ac", "1", "-y", chorus.toString());
		Path track = directory.resolve("track.wav");
		run("ffmpeg", "-v", "error",
				"-f", "lavfi", "-i", "anoisesrc=d=20:c=white:r=16000:s=1",
				"-i", chorus.toString(),
				"-f", "lavfi", "-i", "anoisesrc=d=35:c=white:r=16000:s=2",
				"-i", chorus.toString(),
				"-f", "lavfi", "-i", "anoisesrc=d=20:c=white:r=16000:s=3",
				"-filter_complex", "[0][1][2][3][4]concat=n=5:v=0:a=1",
				"-ac", "1", "-ar", "16000", "-y", track.toString());
		Path rec = directory.resolve("rec.wav");
		run("ffmpeg", "-v", "error",
				"-f", "lavfi", "-i", "anoisesrc=d=40:c=pink:r=16000:s=7",
				"-i", track.toString(),
				"-f", "lavfi", "-i", "anoisesrc=d=40:c=brown:r=16000:s=9",
				"-filter_complex", "[0][1][2]concat=n=3:v=0:a=1",
				"-ac", "1", "-ar", "16000", "-y", rec.toString());

		OlafStrategy strategy = new OlafStrategy();
		OlafUnmatchedStorageMemory cold = new OlafUnmatchedStorageMemory();
		cold.insertCold("rec", strategy.toFingerprints(rec.toString()));

		List<BackfillMatcher.Occurrence> found = BackfillMatcher.find(strategy.toFingerprints(track.toString()), cold);

		assertEquals(1, found.size(), "the chorus repeat must not add an occurrence");
		assertEquals(40, found.get(0).queryStart, 2.0);
		assertEquals(145, found.get(0).queryEnd, 2.0);
	}

	private static void run(String... command) throws Exception {
		Process process = new ProcessBuilder(command).redirectErrorStream(true).start();
		String output = new String(process.getInputStream().readAllBytes());
		assertEquals(0, process.waitFor(), output);
	}
}
