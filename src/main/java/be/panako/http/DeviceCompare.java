package be.panako.http;

import be.panako.http.DeviceCompareRequest.Print;
import be.panako.http.DeviceCompareRequest.Reference;
import be.panako.strategy.olaf.storage.OlafHit;
import be.panako.strategy.olaf.storage.OlafResourceMetadata;
import be.panako.strategy.olaf.storage.OlafStorage;
import be.panako.util.Config;
import be.panako.util.Key;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.function.LongSupplier;
import java.util.logging.Logger;

import static be.panako.http.StoreFingerprintsHandler.jsonNullableString;

/** Read-only OLAF comparison against a small set of known tracks. */
final class DeviceCompare {
	private static final Logger LOG = Logger.getLogger(DeviceCompare.class.getName());
	private static final int BATCH_SIZE = 4096;
	private static final int MIN_HITS = 3;
	private final double perBlock = UnmatchedGaps.secondsPerBlock();
	private final double tolerance = 0.25 / perBlock;
	private final double minFactor = Double.parseDouble(Config.get(Key.OLAF_MIN_TIME_FACTOR));
	private final double maxFactor = Double.parseDouble(Config.get(Key.OLAF_MAX_TIME_FACTOR));
	private final int partDivider = Config.getInt(Key.OLAF_HIT_PART_DIVIDER);
	private final int maxPart = Config.getInt(Key.OLAF_HIT_PART_MAX_SIZE);
	private final DeviceCompareRequest request;
	private final List<Print> prints;
	private final Map<Integer, Integer> binCounts = new HashMap<>();

	private DeviceCompare(DeviceCompareRequest request) {
		this.request = request;
		prints = request.prints;
		prints.sort(Comparator.comparingInt((Print p) -> p.block).thenComparingLong(p -> p.hash));
		for (Print p : prints) binCounts.merge(bin(p.block), 1, Integer::sum);
	}

	static String compare(DeviceCompareRequest request) {
		return compare(request, System::nanoTime);
	}

	static String compare(DeviceCompareRequest request, LongSupplier nanoTime) {
		long started = nanoTime.getAsLong();
		return new DeviceCompare(request).response(started, nanoTime);
	}

	static String error(String requestId, String message) {
		return "{\"status\":\"error\",\"request_id\":" + jsonNullableString(requestId)
				+ ",\"error\":" + jsonNullableString(message == null ? "unknown" : message) + "}";
	}

	private int bin(int block) {
		return (int) (block * perBlock / request.binSeconds);
	}

	private String response(long started, LongSupplier nanoTime) {
		OlafStorage storage = StoreFingerprintsHandler.getOlafStorage();
		Map<Integer, Track> tracks = new HashMap<>();
		for (Reference ref : request.references) {
			if (tracks.containsKey(ref.identifier)) continue;
			OlafResourceMetadata metadata = storage.getMetadata(ref.identifier);
			if (metadata != null && metadata.numFingerprints > 0 && metadata.duration > 0
					&& Double.isFinite(metadata.duration)) {
				tracks.put(ref.identifier, new Track(metadata, prints.size()));
			}
		}
		if (!tracks.isEmpty()) lookup(storage, tracks);

		StringBuilder refs = new StringBuilder();
		int indexed = 0;
		long totalHits = 0;
		for (Reference ref : request.references) {
			if (refs.length() > 0) refs.append(',');
			Track track = tracks.get(ref.identifier);
			String isrc = ref.isrc;
			if (isrc == null && track != null) isrc = HttpUtil.extractIsrc(track.metadata.path);
			refs.append("{\"isrc\":").append(jsonNullableString(isrc))
					.append(",\"identifier\":").append(ref.identifier).append(",\"indexed\":").append(track != null);
			if (track != null) {
				if (track.resultStart < 0) {
					track.resultStart = refs.length();
					track.hits = align(refs, track);
					track.resultEnd = refs.length();
				} else {
					// An ISRC and an identifier can name the same track.
					refs.append(refs, track.resultStart, track.resultEnd);
				}
				indexed++;
				totalHits += track.hits;
			}
			refs.append('}');
		}
		String duration = decimal((prints.get(prints.size() - 1).block + 1L) * perBlock);
		long elapsedMs = (nanoTime.getAsLong() - started) / 1_000_000;
		String json = "{\"status\":\"ok\",\"request_id\":" + jsonNullableString(request.requestId)
				+ ",\"query_duration_seconds\":" + duration
				+ ",\"query_fingerprints\":" + prints.size() + ",\"bin_seconds\":" + request.binSeconds
				+ ",\"processing_time_ms\":" + elapsedMs
				+ ",\"references\":[" + refs + "]}";
		String requestId = request.requestId == null ? "-" : request.requestId.replaceAll("\\R", " ");
		LOG.info("Device compare " + requestId + ": " + prints.size() + " prints, "
				+ request.references.size() + " references (" + indexed + " indexed), "
				+ totalHits + " hits, " + elapsedMs + " ms");
		return json;
	}

	/** A single slice of reference times per hash, shared by every occurrence in the query. */
	private static final class Track {
		final OlafResourceMetadata metadata;
		final int[] starts;
		int[] times = new int[64];
		int size;
		long hits;
		int resultStart = -1, resultEnd;

		Track(OlafResourceMetadata metadata, int printCount) {
			this.metadata = metadata;
			starts = new int[printCount + 1];
		}

		void add(int block) {
			if (size == times.length) times = Arrays.copyOf(times, size * 2);
			times[size++] = block;
		}

		void finishGroup(int group) {
			Arrays.sort(times, starts[group], size);
			starts[group + 1] = size;
		}
	}

	private void lookup(OlafStorage storage, Map<Integer, Track> tracks) {
		int range = Config.getInt(Key.OLAF_QUERY_RANGE);
		List<Print> sorted = new ArrayList<>(prints);
		sorted.sort(Comparator.comparingLong(p -> p.hash));
		int group = 0;
		for (int i = 0; i < sorted.size();) {
			List<Long> batch = new ArrayList<>();
			while (i < sorted.size() && batch.size() < BATCH_SIZE) {
				long hash = sorted.get(i).hash;
				do {
					sorted.get(i++).group = group + batch.size();
				} while (i < sorted.size() && sorted.get(i).hash == hash);
				batch.add(hash);
			}
			Map<Long, List<OlafHit>> hits = new HashMap<>();
			// ClickHouse maps a near hash back to one original. Keep overlapping ranges
			// in separate calls so two neighbouring query hashes both get the same row.
			List<Long> pending = batch;
			while (!pending.isEmpty()) {
				List<Long> deferred = new ArrayList<>();
				long previous = Long.MIN_VALUE;
				for (long hash : pending) {
					if (hash <= previous + 2L * range) {
						deferred.add(hash);
					} else {
						storage.addToQueryQueue(hash);
						previous = hash;
					}
				}
				storage.processQueryQueue(hits, range, Set.of(), tracks.keySet());
				pending = deferred;
			}
			for (long hash : batch) {
				for (OlafHit hit : hits.getOrDefault(hash, List.of())) tracks.get(hit.resourceID).add(hit.t);
				for (Track track : tracks.values()) track.finishGroup(group);
				group++;
			}
		}
	}

	private interface Visitor {
		void visit(int index, int query, int delta);
	}

	/** Replay the join without materializing a Cartesian product for repeated hashes. */
	private void remaining(Track track, List<Line> used, Visitor visitor) {
		for (int i = 0; i < prints.size(); i++) {
			Print p = prints.get(i);
			hit: for (int j = track.starts[p.group]; j < track.starts[p.group + 1]; j++) {
				int delta = track.times[j] - p.block;
				for (Line line : used) {
					if (line.contains(p.block, delta)) continue hit;
				}
				visitor.visit(i, p.block, delta);
			}
		}
	}

	private long align(StringBuilder out, Track track) {
		long total = 0;
		for (Print p : prints) total += track.starts[p.group + 1] - track.starts[p.group];
		long noise = total;
		List<Line> used = new ArrayList<>();
		StringBuilder alignments = new StringBuilder();
		while (noise >= MIN_HITS && used.size() < request.maxAlignments) {
			Line line = bestLine(track, used);
			if (line == null) break;
			if (!used.isEmpty()) alignments.append(',');
			appendAlignment(alignments, track, used, line);
			noise -= line.rawHits;
			used.add(line);
		}
		out.append(",\"duration_seconds\":").append(decimal(track.metadata.duration))
				.append(",\"fingerprints_count\":").append(track.metadata.numFingerprints).append(",\"hits\":").append(total)
				.append(",\"noise_hits_per_bin\":").append(noise / (double) binCounts.size())
				.append(",\"alignments\":[").append(alignments).append(']');
		return total;
	}

	/** A peak at an actual offset, with the number of distinct query prints within ±250 ms. */
	private static final class Peak {
		long frequency;
		int change;
	}

	private final class Histogram implements Visitor {
		final TreeMap<Long, Peak> points = new TreeMap<>();
		final int radius = (int) Math.floor(tolerance);
		int previousIndex = -1;
		long previousEnd;

		@Override public void visit(int index, int query, int delta) {
			points.computeIfAbsent((long) delta, k -> new Peak()).frequency++;
			// For one query print the reference times are sorted. Count the union of
			// their intervals so several near hashes cannot win a peak on their own.
			long start = (long) delta - radius;
			long end = (long) delta + radius + 1;
			if (index == previousIndex) start = Math.max(start, previousEnd);
			if (start < end) {
				points.computeIfAbsent(start, k -> new Peak()).change++;
				points.computeIfAbsent(end, k -> new Peak()).change--;
			}
			previousIndex = index;
			previousEnd = end;
		}

		Line strongest() {
			int support = 0, best = 0;
			long frequency = 0, offset = 0;
			for (Map.Entry<Long, Peak> entry : points.entrySet()) {
				Peak point = entry.getValue();
				support += point.change;
				if (point.frequency > 0 && (support > best || support == best && point.frequency > frequency)) {
					best = support;
					frequency = point.frequency;
					offset = entry.getKey();
				}
			}
			return new Line(offset, 0);
		}
	}

	/** Like OlafStrategy.filterHits, take the modal shifts in the first and last parts.
	 * The sign is OLAF's: delta = reference - query, time_factor = 1 - slope. */
	private final class Sample {
		long count;
		long seen;
		long[] first, last;
		Line line;

		void collect(int query, int delta) {
			if (count < 2 * MIN_HITS) return;
			int part = (int) Math.min(maxPart, Math.max(1, count / partDivider));
			if (seen == 0) {
				first = new long[part];
				last = new long[part];
			}
			long point = ((long) delta << 32) | query;
			if (seen < part) first[(int) seen] = point;
			if (seen >= count - part) last[(int) (seen - (count - part))] = point;
			seen++;
		}

		void fit() {
			if (first == null) return;
			long a = mode(first, false);
			long b = mode(last, true);
			int x1 = (int) a, x2 = (int) b;
			if (x1 >= x2) return;
			double slope = ((b >> 32) - (a >> 32)) / (double) (x2 - x1);
			if (slope == 0 || 1 - slope < minFactor || 1 - slope > maxFactor) return;
			line = new Line((a >> 32) - slope * x1, slope);
		}

		void score(int index, int query, int delta) {
			if (line != null) line.score(index, query, delta);
		}
	}

	/** Packed (delta, query block) pairs sort by shift, then by time. */
	private static long mode(long[] sample, boolean last) {
		Arrays.sort(sample);
		int best = 0;
		long point = 0;
		for (int i = 0; i < sample.length;) {
			int j = i + 1;
			while (j < sample.length && (sample[i] >> 32) == (sample[j] >> 32)) j++;
			if (j - i > best) {
				best = j - i;
				point = sample[last ? j - 1 : i];
			}
			i = j;
		}
		return point;
	}

	private Line bestLine(Track track, List<Line> used) {
		Histogram histogram = new Histogram();
		// A drifting play can spread its votes across many different shifts. Two
		// overlapping windows of twice the maximum drift span cover it even when
		// it crosses a window boundary. Distant plays get independent estimates.
		double drift = Math.max(1 - minFactor, maxFactor - 1);
		int span = prints.get(prints.size() - 1).block - prints.get(0).block;
		int width = Math.max(1, (int) Math.ceil(span * drift + 2 * tolerance));
		Map<Integer, Sample> samples = new TreeMap<>();
		remaining(track, used, (index, query, delta) -> {
			histogram.visit(index, query, delta);
			int window = Math.floorDiv(delta, width);
			samples.computeIfAbsent(window, k -> new Sample()).count++;
			samples.computeIfAbsent(window - 1, k -> new Sample()).count++;
		});
		Line flat = histogram.strongest();
		remaining(track, used, (index, query, delta) -> {
			int window = Math.floorDiv(delta, width);
			samples.get(window).collect(query, delta);
			samples.get(window - 1).collect(query, delta);
		});
		for (Sample sample : samples.values()) sample.fit();
		remaining(track, used, (index, query, delta) -> {
			flat.score(index, query, delta);
			int window = Math.floorDiv(delta, width);
			// A fitted line can extend by up to one more width outside its sample.
			for (int w = window - 2; w <= window + 1; w++) {
				Sample sample = samples.get(w);
				if (sample != null) sample.score(index, query, delta);
			}
		});
		Line best = flat;
		for (Sample sample : samples.values()) {
			Line line = sample.line;
			if (line != null && (line.hits > best.hits || line.hits == best.hits && line.offset < best.offset)) {
				best = line;
			}
		}
		return best.hits >= MIN_HITS ? best : null;
	}

	private final class Line {
		final double offset, slope;
		int hits;
		int previousIndex = -1;
		long rawHits;
		int firstQuery, lastQuery, firstReference, lastReference;
		final Map<Integer, Integer> bins = new TreeMap<>();

		Line(double offset, double slope) {
			this.offset = offset;
			this.slope = slope;
		}

		boolean contains(int query, int delta) {
			return Math.abs(delta - (offset + slope * query)) <= tolerance;
		}

		void score(int index, int query, int delta) {
			if (index != previousIndex && contains(query, delta)) {
				hits++;
				previousIndex = index;
			}
		}

		void accept(int index, int query, int delta) {
			if (!contains(query, delta)) return;
			if (rawHits++ == 0) {
				firstQuery = query;
				firstReference = query + delta;
			}
			lastQuery = query;
			lastReference = query + delta;
			if (index != previousIndex) {
				hits++;
				bins.merge(bin(query), 1, Integer::sum);
				previousIndex = index;
			}
		}
	}

	private void appendAlignment(StringBuilder out, Track track, List<Line> used, Line line) {
		// Count all rows on the chosen line, including those outside its fitting sample.
		line.previousIndex = -1;
		line.hits = 0;
		remaining(track, used, line::accept);
		out.append("{\"offset_seconds\":").append(decimal(line.offset * perBlock))
				.append(",\"time_factor\":").append(decimal(1 - line.slope))
				.append(",\"hits\":").append(line.hits)
				.append(",\"query_start_seconds\":").append(decimal(line.firstQuery * perBlock))
				.append(",\"query_end_seconds\":").append(decimal(line.lastQuery * perBlock))
				.append(",\"reference_start_seconds\":").append(decimal(line.firstReference * perBlock))
				.append(",\"reference_end_seconds\":").append(decimal(line.lastReference * perBlock))
				.append(",\"bins\":[");
		boolean first = true;
		for (Map.Entry<Integer, Integer> entry : line.bins.entrySet()) {
			if (!first) out.append(',');
			first = false;
			int start = entry.getKey() * request.binSeconds;
			double reference = line.offset * perBlock + start * (1 + line.slope);
			out.append("{\"query_start_seconds\":").append((double) start)
					.append(",\"prints\":").append(binCounts.get(entry.getKey()))
					.append(",\"hits\":").append(entry.getValue())
					.append(",\"reference_start_seconds\":").append(Math.round(reference * 1000) / 1000.0).append('}');
		}
		out.append("]}");
	}

	private static String decimal(double value) {
		return String.format(Locale.ROOT, "%.3f", value);
	}
}
