package be.panako.http;

import be.panako.strategy.QueryResult;
import be.panako.strategy.olaf.OlafFingerprint;
import be.panako.strategy.olaf.OlafStrategy;
import be.panako.util.Config;
import be.panako.util.Key;
import be.tarsos.dsp.io.PipeDecoder;
import be.tarsos.dsp.io.PipedAudioStream;

import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.TreeMap;

/**
 * Offline comparison of the two refine sources on one recording: no Redis, no
 * results published, nothing written to the unmatched tables.
 *
 * <p>{@code audio} cuts each segment with ffmpeg and runs the monitor, as a refine
 * worker with {@code REFINE_SOURCE=AUDIO} does. {@code prints} extracts the segment
 * fingerprints the way Stage-1 stores gaps and scans them with the same windows, as
 * {@code REFINE_SOURCE=AUTO} does. Both use the catalog configured through the
 * environment (read-only queries).</p>
 *
 * <p>Usage: {@code RefineSourceProbe AUDIO "start-end[,start-end...]" OUTPUT_PREFIX}.
 * Writes {@code OUTPUT_PREFIX.audio.json}, {@code OUTPUT_PREFIX.prints.json} and
 * appends one line per track to {@code OUTPUT_PREFIX.tsv}.</p>
 */
public final class RefineSourceProbe {
	public static void main(String[] args) throws Exception {
		if (args.length != 3) {
			throw new IllegalArgumentException("Usage: RefineSourceProbe AUDIO \"start-end[,start-end...]\" OUTPUT_PREFIX");
		}
		Locale.setDefault(Locale.US);
		Config.getInstance();
		for (Key key : Key.values()) {
			String value = System.getenv(key.name());
			if (value != null && !value.isEmpty()) Config.set(key, value);
		}
		PipedAudioStream.setDecoder(new PipeDecoder(
				Config.get(Key.DECODER_PIPE_ENVIRONMENT), Config.get(Key.DECODER_PIPE_ENVIRONMENT_ARG),
				Config.get(Key.DECODER_PIPE_COMMAND), Config.get(Key.DECODER_PIPE_LOG_FILE),
				Config.getInt(Key.DECODER_PIPE_BUFFER_SIZE)));

		String audio = args[0];
		List<double[]> segments = parseSegments(args[1]);
		String prefix = args[2];
		OlafStrategy strategy = new OlafStrategy();
		int step = Config.getInt(Key.MONITOR_STEP_SIZE);
		int overlap = Config.getInt(Key.MONITOR_OVERLAP);

		long t0 = System.nanoTime();
		List<QueryResult> fromAudio = new ArrayList<>();
		for (double[] seg : segments) {
			int start = (int) seg[0];
			int length = (int) (seg[1] - seg[0]);
			Path chunk = MonitorHandler.extractAudioChunkDouble(audio, start, length);
			try {
				fromAudio.addAll(MonitorHandler.shift(
						MonitorHandler.monitorWithAbsoluteTimes(strategy, chunk.toString()), start));
			} finally {
				Files.deleteIfExists(chunk);
			}
		}
		double audioSeconds = (System.nanoTime() - t0) / 1e9;

		long t1 = System.nanoTime();
		List<OlafFingerprint> hot = UnmatchedGaps.extract(strategy, audio, segments);
		double extractSeconds = (System.nanoTime() - t1) / 1e9;
		long t2 = System.nanoTime();
		FingerprintWindows windows = new FingerprintWindows("probe", hot);
		List<QueryResult> fromPrints = new ArrayList<>();
		for (double[] seg : segments) {
			fromPrints.addAll(MonitorHandler.scanWindows(strategy, windows, (int) seg[0], seg[1], step, overlap));
		}
		double printsSeconds = (System.nanoTime() - t2) / 1e9;

		List<MonitorHandler.MergedMatch> audioMatches = MonitorHandler.computeMergedMatches(strategy, fromAudio, null);
		List<MonitorHandler.MergedMatch> printMatches = MonitorHandler.computeMergedMatches(strategy, fromPrints, null);
		Files.writeString(Path.of(prefix + ".audio.json"), MonitorHandler.buildResponseJson(audioMatches, null, 0));
		Files.writeString(Path.of(prefix + ".prints.json"), MonitorHandler.buildResponseJson(printMatches, null, 0));

		Map<String, MonitorHandler.MergedMatch> a = byId(audioMatches);
		Map<String, MonitorHandler.MergedMatch> p = byId(printMatches);
		List<String> lines = new ArrayList<>();
		TreeMap<String, Boolean> ids = new TreeMap<>();
		a.keySet().forEach(id -> ids.put(id, true));
		p.keySet().forEach(id -> ids.put(id, true));
		int both = 0;
		for (String id : ids.keySet()) {
			MonitorHandler.MergedMatch ma = a.get(id);
			MonitorHandler.MergedMatch mp = p.get(id);
			String verdict = ma != null && mp != null ? "both" : ma != null ? "audio_only" : "prints_only";
			if (ma != null && mp != null) both++;
			lines.add(String.join("\t", prefix, id, verdict,
					ma == null ? "" : fmt(ma.queryStart), ma == null ? "" : fmt(ma.queryEnd),
					mp == null ? "" : fmt(mp.queryStart), mp == null ? "" : fmt(mp.queryEnd),
					ma == null ? "" : String.valueOf(ma.score), mp == null ? "" : String.valueOf(mp.score)));
		}
		Files.write(Path.of(prefix + ".tsv"), lines, StandardOpenOption.CREATE, StandardOpenOption.TRUNCATE_EXISTING);
		System.out.printf("PROBE_COMPLETE audio_tracks=%d prints_tracks=%d both=%d fingerprints=%d "
						+ "audio_s=%.1f extract_s=%.1f prints_s=%.1f%n",
				a.size(), p.size(), both, hot.size(), audioSeconds, extractSeconds, printsSeconds);
	}

	private static Map<String, MonitorHandler.MergedMatch> byId(List<MonitorHandler.MergedMatch> matches) {
		Map<String, MonitorHandler.MergedMatch> map = new TreeMap<>();
		for (MonitorHandler.MergedMatch m : matches) map.put(m.identifier, m);
		return map;
	}

	private static List<double[]> parseSegments(String spec) {
		List<double[]> segments = new ArrayList<>();
		for (String part : spec.split(",")) {
			String[] bounds = part.trim().split("-");
			double start = Double.parseDouble(bounds[0]);
			double end = Double.parseDouble(bounds[1]);
			if (end > start) segments.add(new double[]{start, end});
		}
		return segments;
	}

	private static String fmt(double seconds) {
		return String.format(Locale.ROOT, "%.1f", seconds);
	}
}
