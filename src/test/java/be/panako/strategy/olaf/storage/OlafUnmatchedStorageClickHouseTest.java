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
