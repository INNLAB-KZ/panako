package be.panako.strategy.olaf.storage;

import org.junit.jupiter.api.Test;

import java.util.LinkedHashSet;
import java.util.List;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.assertEquals;

class OlafClickHouseQuerySqlTest {
	private static final List<Long> HASHES = List.of(3_000_000_000L, 3_000_000_001L);
	private static final String REGULAR_SQL =
			"SELECT hash, resource_id, t1 FROM olaf_fingerprints WHERE hash IN (3000000000,3000000001)";

	@Test
	void regularQueryUsesTheExistingHashFilter() {
		assertEquals(REGULAR_SQL, OlafStorageClickHouse.buildQuerySql(HASHES, null));
	}

	@Test
	void comparisonQueryUsesIntegerResourceIds() {
		Set<Integer> resources = new LinkedHashSet<>(List.of(-5, 42, Integer.MAX_VALUE));
		assertEquals(REGULAR_SQL + " AND resource_id IN (-5,42,2147483647)",
				OlafStorageClickHouse.buildQuerySql(HASHES, resources));
	}

	@Test
	void emptyResourceFilterMatchesNoRows() {
		assertEquals(REGULAR_SQL + " AND 0", OlafStorageClickHouse.buildQuerySql(HASHES, Set.of()));
	}
}
