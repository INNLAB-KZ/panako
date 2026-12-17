package be.panako.http;

import be.panako.strategy.olaf.OlafFingerprint;
import be.panako.strategy.olaf.OlafStrategy;
import be.panako.strategy.olaf.storage.OlafUnmatchedStorage;
import be.panako.strategy.olaf.storage.OlafUnmatchedStorageClickHouse;
import be.panako.util.Config;
import be.panako.util.Key;

import java.io.BufferedWriter;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.nio.file.StandardOpenOption;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

/**
 * One-off import of archived recordings into {@code olaf_unmatched_cold}, so that
 * backfill can search recordings that were refined before unmatched storage existed.
 *
 * <p>Input is a TSV file, one recording per line:
 * {@code recording_id <TAB> audio_url <TAB> start-end,start-end,...} where the third
 * column lists recognized intervals in seconds (may be empty). For each recording the
 * audio is downloaded, the parts outside the recognized intervals are fingerprinted and
 * inserted into cold in one batch.
 *
 * <p>Recordings already present in cold are skipped, as are recordings listed in the
 * progress file, so a stopped run can be started again with the same arguments.
 *
 * <pre>
 * java -cp panako.jar be.panako.http.UnmatchedArchiveImport \
 *   UNMATCHED_CLICKHOUSE_URL=jdbc:ch://... input.tsv progress.txt [threads]
 * </pre>
 */
public final class UnmatchedArchiveImport {

	private UnmatchedArchiveImport() {}

	public static void main(String[] args) throws Exception {
		// Same precedence as PanakoHttpServer: environment first, then KEY=VALUE arguments.
		for (Key k : Key.values()) {
			String env = System.getenv(k.name());
			if (env != null && !env.isEmpty()) Config.set(k, env);
		}
		List<String> positional = new ArrayList<>();
		for (String arg : args) {
			int eq = arg.indexOf('=');
			if (eq > 0 && isKey(arg.substring(0, eq))) {
				Config.set(Key.valueOf(arg.substring(0, eq)), arg.substring(eq + 1));
			} else {
				positional.add(arg);
			}
		}
		if (positional.size() < 2) {
			System.err.println("Usage: UnmatchedArchiveImport UNMATCHED_CLICKHOUSE_URL=... input.tsv progress.txt [threads]");
			System.exit(2);
		}
		Path input = Paths.get(positional.get(0));
		Path progress = Paths.get(positional.get(1));
		int threads = positional.size() > 2 ? Integer.parseInt(positional.get(2)) : 4;

		String url = Config.get(Key.UNMATCHED_CLICKHOUSE_URL);
		if (url == null || url.isBlank()) throw new IllegalArgumentException("UNMATCHED_CLICKHOUSE_URL is not set");
		OlafUnmatchedStorageClickHouse storage = new OlafUnmatchedStorageClickHouse(url);

		Set<String> skip = new HashSet<>(storage.coldRecordingIds());
		int inCold = skip.size();
		if (Files.exists(progress)) {
			for (String line : Files.readAllLines(progress, StandardCharsets.UTF_8)) {
				if (!line.isBlank()) skip.add(line.split("\t")[0].trim());
			}
		}

		List<String[]> todo = new ArrayList<>();
		for (String line : Files.readAllLines(input, StandardCharsets.UTF_8)) {
			if (line.isBlank()) continue;
			String[] cols = line.split("\t", -1);
			if (cols.length < 2) continue;
			if (!skip.contains(cols[0])) todo.add(cols);
		}
		System.out.println("IMPORT_START todo=" + todo.size() + " skipped_in_cold_or_done=" + (skip.size()) + " cold_recordings=" + inCold + " threads=" + threads);

		double minGap = Config.getFloat(Key.UNMATCHED_MIN_GAP_SECONDS);
		AtomicInteger done = new AtomicInteger();
		AtomicInteger failed = new AtomicInteger();
		AtomicLong rows = new AtomicLong();
		long started = System.currentTimeMillis();
		OlafStrategy strategy = new OlafStrategy();

		try (BufferedWriter out = Files.newBufferedWriter(progress, StandardCharsets.UTF_8,
				StandardOpenOption.CREATE, StandardOpenOption.APPEND)) {
			ExecutorService pool = Executors.newFixedThreadPool(threads);
			for (String[] cols : todo) {
				pool.submit(() -> {
					String id = cols[0];
					try {
						int n = importOne(strategy, storage, id, cols[1], cols.length > 2 ? cols[2] : "", minGap);
						rows.addAndGet(n);
						synchronized (out) {
							out.write(id + "\t" + n + "\n");
							out.flush();
						}
						int d = done.incrementAndGet();
						if (d % 25 == 0) {
							double perSec = d / Math.max(1.0, (System.currentTimeMillis() - started) / 1000.0);
							System.out.printf("IMPORT_PROGRESS done=%d/%d failed=%d rows=%d rate=%.2f/s%n",
									d, todo.size(), failed.get(), rows.get(), perSec);
						}
					} catch (Exception e) {
						failed.incrementAndGet();
						System.out.println("IMPORT_FAILED " + id + " " + e);
					}
				});
			}
			pool.shutdown();
			pool.awaitTermination(7, TimeUnit.DAYS);
		}
		System.out.printf("IMPORT_COMPLETE done=%d failed=%d rows=%d seconds=%d%n",
				done.get(), failed.get(), rows.get(), (System.currentTimeMillis() - started) / 1000);
	}

	static int importOne(OlafStrategy strategy, OlafUnmatchedStorage storage, String recordingId,
						 String audioUrl, String recognized, double minGap) throws IOException {
		Path dir = Files.createTempDirectory("unmatched-import-");
		Path audio = dir.resolve("audio" + extension(audioUrl));
		try {
			AudioDownloadRouter.download(audioUrl, audio, MAX_AUDIO_BYTES);
			double duration = MonitorHandler.getAudioDuration(audio.toString());
			List<double[]> gaps = UnmatchedGaps.gaps(parseIntervals(recognized), 0, duration, minGap);
			List<OlafFingerprint> prints = UnmatchedGaps.extract(strategy, audio.toString(), gaps);
			storage.insertCold(recordingId, prints);
			return prints.size();
		} finally {
			Files.deleteIfExists(audio);
			Files.deleteIfExists(dir);
		}
	}

	/** Upper bound for one downloaded recording; an hour of m4a is about 60 MB. */
	static final long MAX_AUDIO_BYTES = 1024L * 1024L * 1024L;

	static List<double[]> parseIntervals(String text) {
		List<double[]> intervals = new ArrayList<>();
		if (text == null || text.isBlank()) return intervals;
		for (String part : text.split(",")) {
			String[] ab = part.trim().split("-");
			if (ab.length != 2) continue;
			double a = Double.parseDouble(ab[0]);
			double b = Double.parseDouble(ab[1]);
			if (b > a) intervals.add(new double[]{a, b});
		}
		return intervals;
	}

	private static String extension(String url) {
		String path = url.split("\\?")[0];
		int dot = path.lastIndexOf('.');
		int slash = path.lastIndexOf('/');
		return dot > slash ? path.substring(dot) : ".audio";
	}

	private static boolean isKey(String name) {
		for (Key k : Key.values()) if (k.name().equals(name)) return true;
		return false;
	}
}
