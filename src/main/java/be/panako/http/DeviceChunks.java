package be.panako.http;

import be.panako.strategy.QueryResult;
import be.panako.strategy.Strategy;
import be.panako.strategy.olaf.OlafFingerprint;
import be.panako.util.Config;
import be.panako.util.Key;

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;

/**
 * Recognition of fingerprint chunks sent by listening boxes ({@code PANAKO_WORKER_MODE=device}).
 *
 * <p>A box computes OLAF fingerprints itself and the backend forwards them in chunks of one to
 * two minutes. There is no audio: a chunk is scanned with the same overlapping monitor windows
 * and the same merge and score filter as a recording, and nothing is written to storage.</p>
 *
 * <p>Request body:</p>
 * <pre>{@code {"chunk_id":"…","recording_id":"…","device_id":"…","offset_seconds":123.456,
 *  "prints":[[hash,t1],[hash,t1],…]}}</pre>
 * <p>{@code t1} is the OLAF block (8 ms at 16 kHz with step 128) counted from the start of
 * the chunk. The backend owns {@code offset_seconds}; it is echoed unchanged.</p>
 */
final class DeviceChunks {

	private DeviceChunks() {
	}

	/** A parsed request. {@code prints} keep the box's {@code t1}; their order does not matter. */
	static final class Chunk {
		final String chunkId;
		final String recordingId;
		final String deviceId;
		final String offsetSeconds;
		final List<OlafFingerprint> prints;

		Chunk(String chunkId, String recordingId, String deviceId, String offsetSeconds, List<OlafFingerprint> prints) {
			this.chunkId = chunkId;
			this.recordingId = recordingId;
			this.deviceId = deviceId;
			this.offsetSeconds = offsetSeconds;
			this.prints = prints;
		}
	}

	/**
	 * Parses a request body.
	 *
	 * @throws IllegalArgumentException when {@code chunk_id} or {@code prints} is missing or malformed
	 */
	static Chunk parse(String body) {
		if (body == null || body.isEmpty()) throw new IllegalArgumentException("Empty request");
		String chunkId = string(body, "chunk_id");
		if (chunkId == null || chunkId.isEmpty()) throw new IllegalArgumentException("Missing 'chunk_id'");
		return new Chunk(chunkId, string(body, "recording_id"), string(body, "device_id"),
				number(body, "offset_seconds"), prints(body));
	}

	/** Scans a chunk with monitor windows and renders the response sent to the device response stream. */
	static String recognize(Strategy strategy, Chunk chunk) throws IOException {
		long started = System.currentTimeMillis();
		double perBlock = UnmatchedGaps.secondsPerBlock();
		int maxT1 = 0;
		for (OlafFingerprint p : chunk.prints) maxT1 = Math.max(maxT1, p.t1);
		double duration = chunk.prints.isEmpty() ? 0 : (maxT1 + 1) * perBlock;

		List<QueryResult> results = chunk.prints.isEmpty()
				? new ArrayList<>()
				: scan(strategy, new FingerprintWindows(chunk.chunkId, chunk.prints), duration);
		List<MonitorHandler.MergedMatch> merged = MonitorHandler.computeMergedMatches(strategy, results, null);
		String monitorJson = MonitorHandler.buildResponseJson(merged, null, System.currentTimeMillis() - started);
		return header(chunk) +
				"\"duration_seconds\":" + String.format(Locale.ROOT, "%.3f", duration) + "," +
				"\"prints_count\":" + chunk.prints.size() + "," +
				"\"source\":\"device\"," +
				monitorJson.substring(1);
	}

	/** Error response; ids are those the request carried, empty when it could not be parsed. */
	static String error(String body, String message) {
		Chunk ids;
		try {
			ids = new Chunk(string(body, "chunk_id"), string(body, "recording_id"), string(body, "device_id"),
					number(body, "offset_seconds"), List.of());
		} catch (RuntimeException e) {
			ids = new Chunk(null, null, null, null, List.of());
		}
		return "{\"status\":\"error\"," + header(ids).substring(1) +
				"\"source\":\"device\"," +
				"\"error\":\"" + HttpUtil.escapeJson(message != null ? message : "unknown") + "\"}";
	}

	/**
	 * Monitor windows over {@code [0, duration)}. The monitor loop only queries windows that end
	 * before the end, so a chunk shorter than one window gets one window over the whole chunk, and
	 * a tail the last full window did not reach gets one more window aligned to the end.
	 */
	static List<QueryResult> scan(Strategy strategy, MonitorHandler.WindowQuerier windows, double duration)
			throws IOException {
		int step = Config.getInt(Key.MONITOR_STEP_SIZE);
		int overlap = Config.getInt(Key.MONITOR_OVERLAP);
		int maxResults = Config.getInt(Key.NUMBER_OF_QUERY_RESULTS);
		int end = (int) Math.ceil(duration);
		List<QueryResult> results = new ArrayList<>();
		if (end <= 0) return results;
		if (end <= step) {
			List<QueryResult> one = windows.query(strategy, 0, end, maxResults);
			if (one != null) results.addAll(one);
			return results;
		}
		results.addAll(MonitorHandler.scanWindows(strategy, windows, 0, duration, step, overlap));
		int actual = step - overlap;
		int lastStart = 0;
		while (lastStart + actual + step < duration) lastStart += actual;
		if (lastStart + step < end) {
			List<QueryResult> tail = windows.query(strategy, end - step, step, maxResults);
			if (tail != null) results.addAll(tail);
		}
		return results;
	}

	private static String header(Chunk c) {
		return "{\"chunk_id\":" + quoted(c.chunkId) + "," +
				"\"recording_id\":" + quoted(c.recordingId) + "," +
				"\"device_id\":" + quoted(c.deviceId) + "," +
				"\"offset_seconds\":" + (c.offsetSeconds != null ? c.offsetSeconds : "null") + ",";
	}

	private static String quoted(String value) {
		return value == null ? "null" : "\"" + HttpUtil.escapeJson(value) + "\"";
	}

	/** String field value, {@code null} when absent or not a string. */
	static String string(String json, String key) {
		int colon = valueStart(json, key);
		if (colon < 0 || colon >= json.length() || json.charAt(colon) != '"') return null;
		StringBuilder out = new StringBuilder();
		for (int i = colon + 1; i < json.length(); i++) {
			char c = json.charAt(i);
			if (c == '\\' && i + 1 < json.length()) {
				out.append(json.charAt(++i));
			} else if (c == '"') {
				return out.toString();
			} else {
				out.append(c);
			}
		}
		return null;
	}

	/** Numeric field as its literal text (validated), {@code null} when absent or null. */
	static String number(String json, String key) {
		int start = valueStart(json, key);
		if (start < 0) return null;
		int i = start;
		if (json.startsWith("null", start)) return null;
		while (i < json.length() && "+-0123456789.eE".indexOf(json.charAt(i)) >= 0) i++;
		if (i == start) throw new IllegalArgumentException("Bad '" + key + "': not a number");
		String literal = json.substring(start, i);
		try {
			double value = Double.parseDouble(literal);
			if (Double.isNaN(value) || Double.isInfinite(value)) throw new NumberFormatException();
		} catch (NumberFormatException e) {
			throw new IllegalArgumentException("Bad '" + key + "': " + literal);
		}
		return literal;
	}

	/** {@code "prints":[[hash,t1],…]}: hash 0…2^34-1, t1 ≥ 0. */
	static List<OlafFingerprint> prints(String json) {
		int i = valueStart(json, "prints");
		if (i < 0 || i >= json.length() || json.charAt(i) != '[') throw new IllegalArgumentException("Missing 'prints'");
		List<OlafFingerprint> prints = new ArrayList<>();
		i = skip(json, i + 1);
		if (i < json.length() && json.charAt(i) == ']') return prints;
		while (true) {
			if (i >= json.length() || json.charAt(i) != '[') throw bad(prints.size());
			long[] pair = new long[2];
			i = skip(json, i + 1);
			for (int k = 0; k < 2; k++) {
				int start = i;
				while (i < json.length() && json.charAt(i) >= '0' && json.charAt(i) <= '9') i++;
				if (i == start || i - start > 12) throw bad(prints.size());
				pair[k] = Long.parseLong(json.substring(start, i));
				i = skip(json, i);
				char expected = k == 0 ? ',' : ']';
				if (i >= json.length() || json.charAt(i) != expected) throw bad(prints.size());
				i = skip(json, i + 1);
			}
			if (pair[0] >= (1L << 34) || pair[1] > Integer.MAX_VALUE) throw bad(prints.size());
			prints.add(new OlafFingerprint(pair[0], (int) pair[1]));
			if (i < json.length() && json.charAt(i) == ',') {
				i = skip(json, i + 1);
			} else if (i < json.length() && json.charAt(i) == ']') {
				return prints;
			} else {
				throw bad(prints.size());
			}
		}
	}

	private static IllegalArgumentException bad(int index) {
		return new IllegalArgumentException("Bad print at index " + index + ": expected [hash,t1]");
	}

	/** Index of the first non-blank character after {@code "key":}, or -1. Top-level keys only. */
	private static int valueStart(String json, String key) {
		if (json == null) return -1;
		String search = "\"" + key + "\"";
		int depth = 0;
		boolean inString = false;
		for (int i = 0; i < json.length(); i++) {
			char c = json.charAt(i);
			if (inString) {
				if (c == '\\') i++;
				else if (c == '"') inString = false;
				continue;
			}
			if (c == '{' || c == '[') depth++;
			else if (c == '}' || c == ']') depth--;
			else if (c == '"') {
				if (depth == 1 && json.startsWith(search, i)) {
					int j = skip(json, i + search.length());
					if (j < json.length() && json.charAt(j) == ':') return skip(json, j + 1);
				}
				inString = true;
			}
		}
		return -1;
	}

	private static int skip(String json, int i) {
		while (i < json.length() && Character.isWhitespace(json.charAt(i))) i++;
		return i;
	}
}
