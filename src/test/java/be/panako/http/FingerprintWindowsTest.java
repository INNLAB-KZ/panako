package be.panako.http;

import be.panako.strategy.QueryResult;
import be.panako.strategy.olaf.OlafFingerprint;
import be.panako.strategy.olaf.OlafStrategy;
import be.panako.strategy.olaf.storage.OlafStorageMemory;
import be.panako.util.Config;
import be.panako.util.FileUtils;
import be.panako.util.Key;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;
import java.util.List;
import java.util.stream.Collectors;

import static org.junit.jupiter.api.Assertions.*;

/**
 * A recording scanned from its stored fingerprints must find the same track, at the
 * same place, as the same recording scanned from audio.
 */
class FingerprintWindowsTest {
	private static final int TRACK_START = 40;
	private static final int TRACK_LENGTH = 60;

	@TempDir Path directory;
	private String previousParallelism;

	@BeforeEach
	void useMemoryStorage() {
		Config config = Config.getInstance();
		config.set(Key.OLAF_STORAGE, "MEMORY");
		config.set(Key.OLAF_CACHE_TO_FILE, "FALSE");
		config.set(Key.OLAF_USE_CACHED_PRINTS, "FALSE");
		previousParallelism = Config.get(Key.MONITOR_PARALLEL_WINDOWS);
	}

	@AfterEach
	void restoreParallelism() {
		Config.set(Key.MONITOR_PARALLEL_WINDOWS, previousParallelism);
		OlafStorageMemory.getInstance().clear();
	}

	@ParameterizedTest
	@ValueSource(ints = {1, 2})
	void fingerprintScanMatchesAudioScan(int parallelism) throws Exception {
		Config.set(Key.MONITOR_PARALLEL_WINDOWS, String.valueOf(parallelism));
		Path track = directory.resolve("track.wav");
		Path recording = directory.resolve("recording.wav");
		run("ffmpeg", "-v", "error", "-f", "lavfi",
				"-i", "anoisesrc=d=" + TRACK_LENGTH + ":c=white:r=16000:s=4242",
				"-ac", "1", "-y", track.toString());
		run("ffmpeg", "-v", "error",
				"-f", "lavfi", "-i", "anoisesrc=d=" + TRACK_START + ":c=pink:r=16000:s=7",
				"-i", track.toString(),
				"-f", "lavfi", "-i", "anoisesrc=d=40:c=brown:r=16000:s=9",
				"-filter_complex", "[0][1][2]concat=n=3:v=0:a=1",
				"-ac", "1", "-ar", "16000", "-y", recording.toString());

		OlafStrategy strategy = new OlafStrategy();
		strategy.store(track.toString(), track.getFileName().toString());
		String trackId = String.valueOf(FileUtils.getIdentifier(track.toString()));
		double duration = MonitorHandler.getAudioDuration(recording.toString());

		List<QueryResult> fromAudio = trackHits(MonitorHandler.scanWindows(strategy,
				new MonitorHandler.AudioWindows(recording.toString()), 0, duration, 30, 10), trackId);

		List<OlafFingerprint> prints = strategy.toFingerprints(recording.toString());
		assertFalse(prints.isEmpty());
		List<QueryResult> fromPrints = trackHits(MonitorHandler.scanWindows(strategy,
				new FingerprintWindows("recording", prints), 0, duration, 30, 10), trackId);

		assertFalse(fromAudio.isEmpty(), "Audio scan must find the track");
		assertFalse(fromPrints.isEmpty(), "Fingerprint scan must find the track");
		assertEquals(earliestStart(fromAudio), earliestStart(fromPrints), 1.0);
		assertEquals(latestStop(fromAudio), latestStop(fromPrints), 1.0);
		assertEquals(TRACK_START, earliestStart(fromPrints), 2.0);
		assertEquals(TRACK_START + TRACK_LENGTH, latestStop(fromPrints), 2.0);
	}

	private static List<QueryResult> trackHits(List<QueryResult> results, String trackId) {
		return results.stream().filter(r -> trackId.equals(r.refIdentifier)).collect(Collectors.toList());
	}

	private static double earliestStart(List<QueryResult> results) {
		return results.stream().mapToDouble(r -> r.queryStart).min().orElseThrow();
	}

	private static double latestStop(List<QueryResult> results) {
		return results.stream().mapToDouble(r -> r.queryStop).max().orElseThrow();
	}

	private static void run(String... command) throws Exception {
		Process process = new ProcessBuilder(command).redirectErrorStream(true).start();
		String output = new String(process.getInputStream().readAllBytes());
		assertEquals(0, process.waitFor(), output);
	}
}
