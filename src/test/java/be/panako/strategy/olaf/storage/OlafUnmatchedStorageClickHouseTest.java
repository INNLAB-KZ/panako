package be.panako.strategy.olaf.storage;

import be.panako.strategy.olaf.OlafFingerprint;
import org.junit.jupiter.api.Test;

import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.ResultSet;
import java.sql.Statement;
import java.util.List;
import java.util.UUID;
import java.util.stream.Collectors;

import static org.junit.jupiter.api.Assertions.*;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

/** Disposable local ClickHouse only; never connects to production. */
class OlafUnmatchedStorageClickHouseTest {

	@Test
	void retriedInsertsDoNotDoubleRowsAndHotReadsBackInOrder() throws Exception {
		String url = System.getenv("UNMATCHED_CLICKHOUSE_TEST_URL");
		assumeTrue(url != null && !url.isEmpty(), "UNMATCHED_CLICKHOUSE_TEST_URL not set");
		assertTrue(url.matches("jdbc:ch://(localhost|127\\.0\\.0\\.1):[0-9]+(\\?.*)?"));
		String database = "panako_unmatched_test_" + UUID.randomUUID().toString().replace("-", "");
		String base = url.replaceAll("\\?.*", ""), query = url.substring(base.length());
		String databaseUrl = base + "/" + database + query;

		try (Connection admin = DriverManager.getConnection(url); Statement ddl = admin.createStatement()) {
			ddl.execute("CREATE DATABASE " + database);
			try {
				assertThrows(IllegalStateException.class, () -> new OlafUnmatchedStorageClickHouse(databaseUrl),
						"Workers must not start without the hand-made tables");

				try (Connection connection = DriverManager.getConnection(databaseUrl);
					 Statement statement = connection.createStatement()) {
					for (String sql : schemaStatements()) statement.execute(sql);

					OlafUnmatchedStorageClickHouse storage = new OlafUnmatchedStorageClickHouse(databaseUrl);
					String recording = "rec'1\\x";
					List<OlafFingerprint> prints = List.of(
							new OlafFingerprint(300L, 30), new OlafFingerprint(100L, 10), new OlafFingerprint(200L, 20));

					storage.insertHot(recording, prints);
					storage.insertHot(recording, prints);
					List<OlafFingerprint> hot = storage.readHot(recording);
					assertEquals(List.of(10, 20, 30), hot.stream().map(p -> p.t1).collect(Collectors.toList()));
					assertEquals(List.of(100L, 200L, 300L), hot.stream().map(OlafFingerprint::hash).collect(Collectors.toList()));
					assertTrue(storage.readHot("other").isEmpty());

					storage.insertHot("other", List.of(new OlafFingerprint(400L, 40)));
					assertEquals(1, storage.readHot("other").size(), "Another recording is not a retry");

					storage.insertCold(recording, prints.subList(0, 2));
					storage.insertCold(recording, prints.subList(0, 2));
					assertEquals(2, count(statement, "olaf_unmatched_cold"));
					// Cold holds hashes 300 (t 30) and 100 (t 10); 200 is only hot.
					List<OlafUnmatchedStorage.ColdHit> hits = new java.util.ArrayList<>(
							storage.findCold(List.of(200L, 999L, 300L, 300L)));
					assertEquals(1, hits.size(), "Only cold hashes are found, each once");
					assertEquals(recording, hits.get(0).recordingId);
					assertEquals(30, hits.get(0).tAbs);
					assertEquals(300L, hits.get(0).hash);
					assertEquals(4, count(statement, "olaf_unmatched_hot"));
				}
			} finally {
				ddl.execute("DROP DATABASE " + database);
			}
		}
	}

	@Test
	void batchSearchReturnsTheSameHitsAsTheMemoryStore() throws Exception {
		String url = System.getenv("UNMATCHED_CLICKHOUSE_TEST_URL");
		assumeTrue(url != null && !url.isEmpty(), "UNMATCHED_CLICKHOUSE_TEST_URL not set");
		assertTrue(url.matches("jdbc:ch://(localhost|127\\.0\\.0\\.1):[0-9]+(\\?.*)?"));
		String database = "panako_unmatched_test_" + UUID.randomUUID().toString().replace("-", "");
		String base = url.replaceAll("\\?.*", ""), query = url.substring(base.length());
		String databaseUrl = base + "/" + database + query;

		java.util.Random random = new java.util.Random(7);
		List<OlafFingerprint> trackA = new java.util.ArrayList<>(), trackB = new java.util.ArrayList<>();
		for (int i = 0; i < 400; i++) {
			trackA.add(new OlafFingerprint(1_000_000L + random.nextInt(5_000_000), i * 3));
			trackB.add(new OlafFingerprint(1_000_000L + random.nextInt(5_000_000), i * 3));
		}
		// rec-1 plays A from block 5000, rec-2 plays A twice and B once, rec-3 is noise only.
		// Hash 77 is common: in every recording far more often than the limit.
		java.util.Map<String, List<OlafFingerprint>> cold = new java.util.LinkedHashMap<>();
		cold.put("rec-1", shifted(trackA, 5000, 0.7, random));
		List<OlafFingerprint> two = new java.util.ArrayList<>(shifted(trackA, 2000, 0.6, random));
		two.addAll(shifted(trackA, 40000, 0.5, random));
		two.addAll(shifted(trackB, 90000, 0.8, random));
		cold.put("rec-2", two);
		cold.put("rec-3", new java.util.ArrayList<>());
		for (List<OlafFingerprint> list : cold.values()) {
			for (int i = 0; i < 3000; i++) list.add(new OlafFingerprint(1_000_000L + random.nextInt(5_000_000), random.nextInt(450000)));
			for (int i = 0; i < 40; i++) list.add(new OlafFingerprint(77L, random.nextInt(450000)));
		}
		List<OlafUnmatchedStorage.BatchPrint> prints = new java.util.ArrayList<>();
		for (OlafFingerprint p : trackA) for (int d = -2; d <= 2; d++) prints.add(new OlafUnmatchedStorage.BatchPrint(1, p.hash() + d, p.t1));
		for (OlafFingerprint p : trackB) for (int d = -2; d <= 2; d++) prints.add(new OlafUnmatchedStorage.BatchPrint(2, p.hash() + d, p.t1));
		prints.add(new OlafUnmatchedStorage.BatchPrint(1, 77L, 9));

		OlafUnmatchedStorageMemory memory = new OlafUnmatchedStorageMemory();
		cold.forEach(memory::insertCold);
		List<String> expected = keys(collect(memory, prints));
		assertFalse(expected.isEmpty());
		assertTrue(expected.stream().noneMatch(k -> k.endsWith("|77")), "common hash is ignored");
		assertTrue(expected.stream().noneMatch(k -> k.contains("|rec-3|")), "noise pair is dropped");

		try (Connection admin = DriverManager.getConnection(url); Statement ddl = admin.createStatement()) {
			ddl.execute("CREATE DATABASE " + database);
			try {
				try (Connection connection = DriverManager.getConnection(databaseUrl);
					 Statement statement = connection.createStatement()) {
					for (String sql : schemaStatements()) statement.execute(sql);
				}
				OlafUnmatchedStorageClickHouse storage = new OlafUnmatchedStorageClickHouse(databaseUrl);
				cold.forEach(storage::insertCold);
				assertEquals(expected, keys(collect(storage, prints)));
			} finally {
				ddl.execute("DROP DATABASE " + database);
			}
		}
	}

	private static List<OlafUnmatchedStorage.BatchHit> collect(OlafUnmatchedStorage storage,
																List<OlafUnmatchedStorage.BatchPrint> prints) {
		List<OlafUnmatchedStorage.BatchHit> all = new java.util.ArrayList<>();
		List<Long> order = new java.util.ArrayList<>();
		storage.findColdBatch(prints, 100, 250, 10, 3, hits -> {
			order.add(hits.get(0).trackId);
			assertTrue(hits.stream().allMatch(h -> h.trackId == hits.get(0).trackId), "one track per call");
			all.addAll(hits);
		});
		assertEquals(order.stream().sorted().collect(Collectors.toList()), order, "tracks in ascending order");
		return all;
	}

	private static List<OlafFingerprint> shifted(List<OlafFingerprint> track, int start, double keep, java.util.Random random) {
		List<OlafFingerprint> out = new java.util.ArrayList<>();
		for (OlafFingerprint p : track) if (random.nextDouble() < keep) out.add(new OlafFingerprint(p.hash(), p.t1 + start));
		return out;
	}

	private static List<String> keys(List<OlafUnmatchedStorage.BatchHit> hits) {
		return hits.stream().map(h -> h.trackId + "|" + h.recordingId + "|" + h.tAbs + "|" + h.t1 + "|" + h.hash)
				.sorted().collect(Collectors.toList());
	}

	private static long count(Statement statement, String table) throws Exception {
		try (ResultSet rs = statement.executeQuery("SELECT count() FROM " + table)) {
			assertTrue(rs.next());
			return rs.getLong(1);
		}
	}

	private static List<String> schemaStatements() throws Exception {
		String sql = Files.readAllLines(Path.of("resources/sql/unmatched_tables.sql")).stream()
				.filter(line -> !line.trim().startsWith("--"))
				.collect(Collectors.joining("\n"));
		return java.util.Arrays.stream(sql.split(";"))
				.map(String::trim).filter(s -> !s.isEmpty()).collect(Collectors.toList());
	}
}
