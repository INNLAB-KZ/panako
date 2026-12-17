package be.panako.http;

import be.panako.strategy.QueryResult;
import be.panako.strategy.olaf.OlafFingerprint;
import be.panako.strategy.olaf.OlafStrategy;
import be.panako.strategy.olaf.storage.OlafStorageMemory;
import be.panako.strategy.olaf.storage.OlafUnmatchedStorage;
import be.panako.strategy.olaf.storage.OlafUnmatchedStorageMemory;
import be.panako.util.Config;
import be.panako.util.Key;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.*;

class UnmatchedFingerprintsTest {
	private static final int TRACK_START = 40;
	private static final int TRACK_END = 100;
	private static final int DURATION = 140;

	@TempDir Path directory;

	@BeforeEach
	void useMemoryStorage() {
		Config config = Config.getInstance();
		config.set(Key.OLAF_STORAGE, "MEMORY");
		config.set(Key.OLAF_CACHE_TO_FILE, "FALSE");
		config.set(Key.OLAF_USE_CACHED_PRINTS, "FALSE");
	}

	@AfterEach
	void clearCatalog() {
		OlafStorageMemory.getInstance().clear();
	}

	@Test
	void storesGapsAroundRecognizedTrackButNotTheTrack() throws Exception {
		Path recording = recordingWithTrack();
		OlafStrategy strategy = new OlafStrategy();
		List<QueryResult> hits = MonitorHandler.scanWindows(strategy,
				new MonitorHandler.AudioWindows(recording.toString()), 0, DURATION, 30, 10);
		List<MonitorHandler.MergedMatch> merged = MonitorHandler.computeMergedMatches(strategy, hits, null);
		assertEquals(1, merged.size(), "The catalog track must be recognized");

		OlafUnmatchedStorageMemory storage = new OlafUnmatchedStorageMemory();
		UnmatchedFingerprints unmatched = new UnmatchedFingerprints(() -> Optional.of(storage));
		assertTrue(unmatched.storeGaps("rec-1", strategy, recording.toString(), DURATION, merged));

		List<OlafFingerprint> hot = storage.readHot("rec-1");
		assertFalse(hot.isEmpty());
		double perBlock = UnmatchedGaps.secondsPerBlock();
		MonitorHandler.MatchWindow track = merged.get(0).windows.get(0);
		assertTrue(hot.stream().anyMatch(p -> p.t1 * perBlock < TRACK_START - 5), "Gap before the track is stored");
		assertTrue(hot.stream().anyMatch(p -> p.t1 * perBlock > TRACK_END + 5), "Gap after the track is stored");
		assertTrue(hot.stream().noneMatch(p -> p.t1 * perBlock > track.queryStart + 1 && p.t1 * perBlock < track.queryEnd - 1),
				"Recognized track is not stored");
		assertTrue(hot.stream().allMatch(p -> p.t1 * perBlock <= DURATION + 1), "t1 stays inside the recording");

		// The stored gap prints must equal prints of the whole recording at the same absolute time.
		List<OlafFingerprint> whole = strategy.toFingerprints(recording.toString());
		long tailHits = hot.stream().filter(p -> p.t1 * perBlock > TRACK_END + 5 && p.t1 * perBlock < DURATION - 5)
				.filter(p -> whole.stream().anyMatch(w -> w.hash() == p.hash() && Math.abs(w.t1 - p.t1) <= 1))
				.count();
		long tail = hot.stream().filter(p -> p.t1 * perBlock > TRACK_END + 5 && p.t1 * perBlock < DURATION - 5).count();
		assertTrue(tailHits > tail * 0.8, "Gap prints line up with the recording: " + tailHits + "/" + tail);
	}

	@Test
	void storageFailureIsReportedAndTheStorageIsOpenedAgain() throws Exception {
		Path recording = recordingWithTrack();
		AtomicInteger opens = new AtomicInteger();
		OlafUnmatchedStorage failing = new OlafUnmatchedStorage() {
			@Override public void insertHot(String recordingId, List<OlafFingerprint> prints) {
				throw new IllegalStateException("ClickHouse down");
			}
			@Override public List<OlafFingerprint> readHot(String recordingId) { return List.of(); }
			@Override public void insertCold(String recordingId, List<OlafFingerprint> prints) { }
			@Override public List<ColdHit> findCold(java.util.Collection<Long> hashes) { return List.of(); }
			@Override public void findColdBatch(List<BatchPrint> prints, int maxPerHash, int binBlocks, int minHits,
												int spanBins, java.util.function.Consumer<List<BatchHit>> perTrack) { }
		};
		UnmatchedFingerprints unmatched = new UnmatchedFingerprints(() -> {
			opens.incrementAndGet();
			return Optional.of(failing);
		});
		OlafStrategy strategy = new OlafStrategy();
		assertFalse(unmatched.storeGaps("rec-2", strategy, recording.toString(), DURATION, List.of()));
		assertFalse(unmatched.storeGaps("rec-2", strategy, recording.toString(), DURATION, List.of()));
		assertEquals(2, opens.get());
		assertFalse(unmatched.storeGaps(null, strategy, recording.toString(), DURATION, List.of()));
	}

	private Path recordingWithTrack() throws Exception {
		Path track = directory.resolve("track.wav");
		Path recording = directory.resolve("recording.wav");
		run("ffmpeg", "-v", "error", "-f", "lavfi",
				"-i", "anoisesrc=d=" + (TRACK_END - TRACK_START) + ":c=white:r=16000:s=4242",
				"-ac", "1", "-y", track.toString());
		run("ffmpeg", "-v", "error",
				"-f", "lavfi", "-i", "anoisesrc=d=" + TRACK_START + ":c=pink:r=16000:s=7",
				"-i", track.toString(),
				"-f", "lavfi", "-i", "anoisesrc=d=" + (DURATION - TRACK_END) + ":c=brown:r=16000:s=9",
				"-filter_complex", "[0][1][2]concat=n=3:v=0:a=1",
				"-ac", "1", "-ar", "16000", "-y", recording.toString());
		new OlafStrategy().store(track.toString(), track.getFileName().toString());
		return recording;
	}

	private static void run(String... command) throws Exception {
		Process process = new ProcessBuilder(command).redirectErrorStream(true).start();
		String output = new String(process.getInputStream().readAllBytes());
		assertEquals(0, process.waitFor(), output);
	}
}
