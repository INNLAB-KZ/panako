package be.panako.strategy.olaf.storage;

import be.panako.strategy.olaf.OlafFingerprint;
import be.panako.util.Config;
import be.panako.util.Key;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.stream.Collectors;

import static org.junit.jupiter.api.Assertions.*;

class OlafUnmatchedStorageMemoryTest {

	@Test
	void retryIsIgnoredAndPrintsComeBackInTimeOrder() {
		OlafUnmatchedStorageMemory storage = new OlafUnmatchedStorageMemory();
		storage.insertHot("r1", List.of(new OlafFingerprint(2L, 20), new OlafFingerprint(1L, 10)));
		storage.insertHot("r1", List.of(new OlafFingerprint(9L, 90)));
		assertEquals(List.of(10, 20), storage.readHot("r1").stream().map(p -> p.t1).collect(Collectors.toList()));

		storage.insertCold("r1", List.of(new OlafFingerprint(1L, 10)));
		storage.insertCold("r1", List.of(new OlafFingerprint(2L, 20)));
		assertEquals(1, storage.readCold("r1").size());
		assertTrue(storage.readHot("missing").isEmpty());
	}

	@Test
	void disabledOrUnconfiguredStorageIsAbsent() {
		String enabled = Config.get(Key.UNMATCHED_ENABLED);
		String url = Config.get(Key.UNMATCHED_CLICKHOUSE_URL);
		try {
			Config.set(Key.UNMATCHED_ENABLED, "FALSE");
			Config.set(Key.UNMATCHED_CLICKHOUSE_URL, "jdbc:ch://127.0.0.1:1/default");
			assertTrue(OlafUnmatchedStorage.fromConfig().isEmpty());
			Config.set(Key.UNMATCHED_ENABLED, "TRUE");
			Config.set(Key.UNMATCHED_CLICKHOUSE_URL, " ");
			assertTrue(OlafUnmatchedStorage.fromConfig().isEmpty());
		} finally {
			Config.set(Key.UNMATCHED_ENABLED, enabled);
			Config.set(Key.UNMATCHED_CLICKHOUSE_URL, url);
		}
	}
}
