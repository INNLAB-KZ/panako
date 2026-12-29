package be.panako.http;

import be.panako.strategy.olaf.storage.OlafHit;
import be.panako.strategy.olaf.storage.OlafStorage;
import be.panako.strategy.olaf.storage.OlafStorageMemory;
import be.panako.util.Config;
import be.panako.util.FileUtils;
import be.panako.util.Key;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.StringJoiner;
import java.util.concurrent.atomic.AtomicLong;
import java.util.logging.Handler;
import java.util.logging.Level;
import java.util.logging.LogRecord;
import java.util.logging.Logger;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

import static org.junit.jupiter.api.Assertions.*;

class DeviceCompareTest {
	private static final String ISRC = "FRX282511765";
	private static final int ID = FileUtils.getIdentifier(ISRC + ".aac");
	private static final String REF = "{\"isrc\":\"" + ISRC + "\"}";
	private final OlafStorageMemory storage = OlafStorageMemory.getInstance();
	private String oldStorage, oldCache, oldRange;

	@BeforeEach
	void prepare() {
		oldStorage = Config.get(Key.OLAF_STORAGE);
		oldCache = Config.get(Key.OLAF_CACHE_TO_FILE);
		oldRange = Config.get(Key.OLAF_QUERY_RANGE);
		Config.set(Key.OLAF_STORAGE, "MEM");
		Config.set(Key.OLAF_CACHE_TO_FILE, "FALSE");
		Config.set(Key.OLAF_QUERY_RANGE, "2");
		storage.clear();
	}

	@AfterEach
	void restore() {
		storage.clear();
		Config.set(Key.OLAF_STORAGE, oldStorage);
		Config.set(Key.OLAF_CACHE_TO_FILE, oldCache);
		Config.set(Key.OLAF_QUERY_RANGE, oldRange);
	}

	private static long hash(int i) { return 3_000_000_000L + i * 10L; }

	private void track(int id, int length, int sharedFrom) {
		for (int i = 0; i < length; i++) {
			storage.addToStoreQueue(hash(i < sharedFrom ? i + 1000 : i), id, 125 * i);
		}
		storage.processStoreQueue();
		storage.storeMetadata(id, "/music/" + (id == ID ? ISRC : "OTHER") + ".wav", length, length);
	}

	private static String pair(long hash, int block) { return "[" + hash + "," + block + "]"; }

	private static String query(int length, int step) {
		StringJoiner prints = new StringJoiner(",");
		for (int i = 0; i < length; i += step) prints.add(pair(hash(i), 125 * i));
		return prints.toString();
	}

	private static String body(String refs, String prints, String options) {
		return "{\"request_id\":\"r\",\"references\":[" + refs + "],\"prints\":[" + prints + "]" + options + "}";
	}

	private static String compare(String body) {
		return DeviceCompare.compare(DeviceCompareRequest.parse(body, true), () -> 0L);
	}

	private static List<Integer> bins(String json) {
		Matcher m = Pattern.compile("\"query_start_seconds\":([0-9.]+),\"prints\":").matcher(json);
		List<Integer> starts = new ArrayList<>();
		while (m.find()) starts.add((int) Double.parseDouble(m.group(1)));
		return starts;
	}

	@Test
	void memoryQueryKeepsOnlyRequestedResourcesAndHonorsExclusions() {
		track(ID, 1, 0);
		track(2, 1, 0);
		track(3, 1, 0);
		OlafStorage configuredStorage = StoreFingerprintsHandler.getOlafStorage();
		Map<Long, List<OlafHit>> hits = new HashMap<>();
		configuredStorage.addToQueryQueue(hash(0));
		configuredStorage.processQueryQueue(hits, 0, Set.of(2), Set.of(ID, 2));
		assertEquals(1, hits.get(hash(0)).size());
		assertEquals(ID, hits.get(hash(0)).get(0).resourceID);
	}

	@Test
	void logsOneInfoPerComparisonWithResponseCountsAndTime() {
		track(ID, 3, 0);
		track(2, 2, 0);
		String refs = REF + ",{\"identifier\":2},{\"identifier\":4},{\"identifier\":" + ID + "}";
		String prints = query(3, 1);
		List<LogRecord> records = new ArrayList<>();
		Logger logger = Logger.getLogger(DeviceCompare.class.getName());
		Handler handler = new Handler() {
			@Override public void publish(LogRecord record) { records.add(record); }
			@Override public void flush() {}
			@Override public void close() {}
		};
		Level originalLevel = logger.getLevel();
		logger.setLevel(Level.INFO);
		logger.addHandler(handler);
		try {
			AtomicLong clock = new AtomicLong();
			String response = DeviceCompare.compare(DeviceCompareRequest.parse(body(refs, prints, ""), true),
					() -> clock.getAndAdd(37_000_000L));
			assertTrue(response.contains("\"processing_time_ms\":37,"), response);
			assertEquals(1, records.size());
			assertEquals(Level.INFO, records.get(0).getLevel());
			assertEquals("Device compare r: 3 prints, 4 references (3 indexed), 8 hits, 37 ms",
					records.get(0).getMessage());

			DeviceCompare.compare(DeviceCompareRequest.parse("{\"references\":[{\"identifier\":4}],\"prints\":[[1,0]]}",
					false), () -> 0L);
			assertEquals(2, records.size());
			assertEquals(Level.INFO, records.get(1).getLevel());
			assertEquals("Device compare -: 1 prints, 1 references (0 indexed), 0 hits, 0 ms",
					records.get(1).getMessage());
		} finally {
			logger.removeHandler(handler);
			logger.setLevel(originalLevel);
		}
	}

	@Test
	void shiftedSparseEdgesStayTogetherAcrossAnEmptyMiddle() {
		track(ID, 150, 0);
		StringJoiner prints = new StringJoiner(",");
		for (int i = 119; i >= 0; i--) {
			if ((i < 30 || i >= 90) && i % 10 < 3) prints.add(pair(hash(i + 15), 125 * i));
		}
		String json = compare(body(REF, prints.toString(), ""));
		assertTrue(json.contains("\"offset_seconds\":15.000,\"time_factor\":1.000,\"hits\":18"), json);
		assertTrue(json.contains("\"query_start_seconds\":0.000,\"query_end_seconds\":112.000,"
				+ "\"reference_start_seconds\":15.000,\"reference_end_seconds\":127.000"), json);
		assertEquals(List.of(0, 12, 84, 96, 108), bins(json));
		assertEquals(1, json.split("\"offset_seconds\"").length - 1);
	}

	@Test
	void tenPercentBelowSearchThresholdsStillHitEveryBin() {
		track(ID, 60, 0);
		String json = compare(body(REF, query(60, 10), ""));
		assertEquals(List.of(0, 12, 24, 36, 48), bins(json));
		assertTrue(json.contains("\"time_factor\":1.000,\"hits\":6"), json);
	}

	@Test
	void unrelatedMissingAndIncompleteReferencesStayInRequestOrder() {
		track(ID, 60, 0);
		track(123, 60, 60);
		storage.storeMetadata(5, "incomplete.wav", 0, 0);
		String unknown = "USSM12006051";
		String json = compare(body("{\"identifier\":123},{\"isrc\":\"" + unknown
				+ "\"},{\"identifier\":4},{\"identifier\":5}", query(60, 1), ""));
		assertTrue(json.endsWith("\"references\":[{\"isrc\":\"OTHER\",\"identifier\":123,\"indexed\":true,"
				+ "\"duration_seconds\":60.000,\"fingerprints_count\":60,\"hits\":0,\"noise_hits_per_bin\":0.0,\"alignments\":[]},"
				+ "{\"isrc\":\"" + unknown + "\",\"identifier\":" + FileUtils.getIdentifier(unknown) + ",\"indexed\":false},"
				+ "{\"isrc\":null,\"identifier\":4,\"indexed\":false},{\"isrc\":null,\"identifier\":5,\"indexed\":false}]}"), json);
	}

	@Test
	void versionsShareOnlyTheirSecondHalf() {
		track(ID, 120, 0);
		track(2, 120, 60);
		String json = compare(body(REF + ",{\"identifier\":2}", query(120, 1), ""));
		int second = json.indexOf("\"identifier\":2,");
		assertEquals(List.of(0, 12, 24, 36, 48, 60, 72, 84, 96, 108), bins(json.substring(0, second)));
		assertEquals(List.of(60, 72, 84, 96, 108), bins(json.substring(second)));
	}

	@Test
	void repeatedPlayRetainsEachQueryTimeAndBreaksPeakTiesBySmallerOffset() {
		track(ID, 60, 0);
		StringJoiner prints = new StringJoiner(",");
		for (int i = 0; i < 120; i++) prints.add(pair(hash(i % 60), i * 125));
		String full = body(REF, prints.toString(), "");
		String json = compare(full);
		assertEquals(json, compare(full));
		assertTrue(json.contains("\"hits\":120,\"noise_hits_per_bin\":0.0"), json);
		assertEquals(List.of(60, 72, 84, 96, 108, 0, 12, 24, 36, 48), bins(json));
		assertTrue(json.indexOf("\"offset_seconds\":-60.000") < json.indexOf("\"offset_seconds\":0.000"), json);
		String limited = compare(body(REF, prints.toString(), ",\"max_alignments\":1"));
		assertEquals(List.of(60, 72, 84, 96, 108), bins(limited));
		assertTrue(limited.contains("\"noise_hits_per_bin\":6.0"), limited);
	}

	@Test
	void longDriftUsesOlafFactorAndProjectsBinStartsAlongTheLine() {
		StringJoiner prints = new StringJoiner(",");
		for (int i = 0; i < 600; i++) {
			storage.addToStoreQueue(hash(i), ID, 250 + 98 * i);
			prints.add(pair(hash(i), 100 * i));
		}
		storage.storeMetadata(ID, "other-name.mp3", 480, 600);
		String json = compare(body(REF, prints.toString(), ""));
		assertTrue(json.contains("\"offset_seconds\":2.000,\"time_factor\":1.020,\"hits\":600"), json);
		assertTrue(json.contains("\"query_start_seconds\":12.0,\"prints\":15,\"hits\":15,\"reference_start_seconds\":13.76"), json);
		assertTrue(json.contains("\"noise_hits_per_bin\":0.0"), json);
		assertEquals(40, bins(json).size());
	}

	@Test
	void nearHashesCountOncePerPrintAndNoiseUsesOnlyPopulatedBins() {
		storage.storeMetadata(ID, "music.wav", 50, 6);
		storage.addToStoreQueue(100, ID, 0);
		storage.addToStoreQueue(102, ID, 1);
		storage.addToStoreQueue(200, ID, 125);
		storage.addToStoreQueue(300, ID, 281);
		storage.addToStoreQueue(300, ID, 282);
		storage.addToStoreQueue(400, ID, 500);
		// Offsets 31 and 32 blocks straddle the inclusive 250 ms tolerance.
		String json = compare(body(REF, "[100,0],[200,125],[300,250],[400,3750],[600,5]", ""));
		assertTrue(json.contains("\"hits\":6,\"noise_hits_per_bin\":1.0"), json);
		assertTrue(json.contains("\"time_factor\":1.000,\"hits\":3"), json);
		assertTrue(json.contains("\"bins\":[{\"query_start_seconds\":0.0,\"prints\":4,\"hits\":3,"), json);
		assertEquals(List.of(0), bins(json));
	}

	@Test
	void multipleStoredRowsForOnePrintCannotFormAnAlignment() {
		storage.storeMetadata(ID, ISRC, 5, 3);
		for (int t = 0; t < 3; t++) storage.addToStoreQueue(0, ID, t);
		String json = compare(body(REF, "[0,0]", ""));
		assertTrue(json.contains("\"hits\":3,\"noise_hits_per_bin\":3.0,\"alignments\":[]"), json);
	}

	@Test
	void parsesWhitespaceReorderedFieldsAndAliasesOfOneReference() {
		track(ID, 12, 0);
		String body = " { \n \"prints\" : [ [ " + hash(0) + " , 0 ], [" + hash(1) + ",125], ["
				+ hash(2) + ",250] ], \"max_alignments\" : 10, \"references\" : [ { \"identifier\" : " + ID
				+ " },  " + REF + " ], \"bin_seconds\" : 1 , \"request_id\" : \"a}[]\\\"b\" } ";
		String json = compare(body);
		assertTrue(json.startsWith("{\"status\":\"ok\",\"request_id\":\"a}[]\\\"b\",\"query_duration_seconds\":2.008,"
				+ "\"query_fingerprints\":3,\"bin_seconds\":1,\"processing_time_ms\":0,\"references\":["
				+ "{\"isrc\":\"" + ISRC + "\",\"identifier\":" + ID + ",\"indexed\":true"), json);
		assertEquals(List.of(0, 1, 2, 0, 1, 2), bins(json));
	}

	@Test
	void rejectsOutOfRangeMalformedAndMissingInput() {
		for (String refs : List.of("", (REF + ",").repeat(8) + REF, "{}", "{\"isrc\":\" \"}", "{\"identifier\":0}",
				"{\"identifier\":2147483648}", "{\"isrc\":\"x\",\"identifier\":1}", "{\"identifier\":{\"identifier\":5}}", REF + ",")) {
			assertThrows(IllegalArgumentException.class, () -> compare(body(refs, "[1,0]", "")), refs);
		}
		for (String option : List.of("\"bin_seconds\":0", "\"bin_seconds\":61", "\"bin_seconds\":1.5",
				"\"max_alignments\":0", "\"max_alignments\":11", "\"max_alignments\":\"5\"")) {
			assertThrows(IllegalArgumentException.class, () -> compare(body(REF, "[1,0]", "," + option)), option);
		}
		for (String prints : List.of("", "[1]", "[1,2,3]", "[-1,0]", "[17179869184,0]", "[1,2147483648]", "[1,0],")) {
			assertThrows(IllegalArgumentException.class, () -> compare(body(REF, prints, "")), prints);
		}
		String noId = "{\"references\":[" + REF + "],\"prints\":[[1,0]]}";
		assertThrows(IllegalArgumentException.class, () -> DeviceCompareRequest.parse(noId, true));
		assertNull(DeviceCompareRequest.parse(noId, false).requestId);
		assertThrows(IllegalArgumentException.class, () -> compare(body(REF, "[1,0]", "") + "}"));
	}

	@Test
	void acceptsTheMaximumPrintCountAndRejectsOneMore() {
		String prints = "[17179869183,2147483647],".repeat(199_999) + "[1,0]";
		String refs = (REF + ",").repeat(7) + REF;
		String json = compare(body(refs, prints, ",\"bin_seconds\":60"));
		assertTrue(json.contains("\"query_duration_seconds\":17179869.184,\"query_fingerprints\":200000"), json);
		assertThrows(IllegalArgumentException.class, () -> compare(body(refs, prints + ",[1,0]", "")));
	}
}
