package be.panako.strategy.olaf.storage;

import be.panako.util.Config;
import be.panako.util.Key;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.lang.reflect.Proxy;
import java.sql.*;
import java.util.List;
import java.util.Properties;
import java.util.logging.Logger;

import static org.junit.jupiter.api.Assertions.*;

class OlafClickHouseMetadataCacheTest {
    private final MetadataDriver driver = new MetadataDriver();
    private String previousUrl;
    private OlafStorageClickHouse storage;

    @BeforeEach
    void setup() throws Exception {
        previousUrl = Config.get(Key.OLAF_CLICKHOUSE_URL);
        DriverManager.registerDriver(driver);
        Config.set(Key.OLAF_CLICKHOUSE_URL, "jdbc:olaf-metadata-test:local");
        storage = newStorage();
    }

    private OlafStorageClickHouse newStorage() throws Exception {
        var constructor = OlafStorageClickHouse.class.getDeclaredConstructor();
        constructor.setAccessible(true);
        return constructor.newInstance();
    }

    @AfterEach
    void cleanup() throws Exception {
        OlafStorageClickHouse.disableMetadataCache();
        Config.set(Key.OLAF_CLICKHOUSE_URL, previousUrl);
        DriverManager.deregisterDriver(driver);
    }

    @Test
    void cacheIsDisabledByDefault() {
        assertNotNull(storage.getMetadataExt(1));
        assertNotNull(storage.getMetadata(1));
        assertEquals(2, driver.queries);
    }

    @Test
    void enablingCacheDoesNotOpenAConnection() {
        int before = driver.connections;
        OlafStorageClickHouse.enableMetadataCache(60_000, 10);
        assertEquals(before, driver.connections);
    }

    @Test
    void ttlAndSizeMustBePositive() {
        assertThrows(IllegalArgumentException.class, () -> OlafStorageClickHouse.enableMetadataCache(0, 1));
        assertThrows(IllegalArgumentException.class, () -> OlafStorageClickHouse.enableMetadataCache(-1, 1));
        assertThrows(IllegalArgumentException.class, () -> OlafStorageClickHouse.enableMetadataCache(1, 0));
        assertThrows(IllegalArgumentException.class, () -> OlafStorageClickHouse.enableMetadataCache(1, -1));
    }

    @Test
    void cachedReadsReturnIndependentCopiesOfAllFields() {
        OlafStorageClickHouse.enableMetadataCache(60_000, 10);
        OlafResourceMetadataExt first = storage.getMetadataExt(1);
        assertEquals("track-1", first.base.path);
        first.base.path = "changed";
        OlafResourceMetadataExt second = storage.getMetadataExt(1);
        assertEquals(1, driver.queries);
        assertNotSame(first, second);
        assertNotSame(first.base, second.base);
        assertEquals("track-1", second.base.path);
        assertEquals(1, second.base.identifier);
        assertEquals(12.5, second.base.duration);
        assertEquals(42, second.base.numFingerprints);
        assertEquals("title", second.title);
        assertEquals("audio", second.audioUrl);

        second.base.path = "also changed";
        assertEquals("track-1", storage.getMetadata(1).path);
        assertEquals(1, driver.queries);
    }

    @Test
    void cacheEntriesAreLocalToEachStorageInstance() throws Exception {
        OlafStorageClickHouse.enableMetadataCache(60_000, 10);
        assertNotNull(storage.getMetadata(1));
        assertNotNull(newStorage().getMetadata(1));
        assertEquals(2, driver.queries);
    }

    @Test
    void missingRowIsNotCached() {
        OlafStorageClickHouse.enableMetadataCache(60_000, 10);
        driver.missing = true;
        assertNull(storage.getMetadataExt(1));
        driver.missing = false;
        assertEquals("track-1", storage.getMetadata(1).path);
        assertEquals(2, driver.queries);
    }

    @Test
    void failedQueryIsNotCached() {
        OlafStorageClickHouse.enableMetadataCache(60_000, 10);
        driver.fail = true;
        assertNull(storage.getMetadataExt(1));
        driver.fail = false;
        assertNotNull(storage.getMetadataExt(1));
        assertEquals(2, driver.queries);
    }

    @Test
    void expiredRowIsReadAgain() throws Exception {
        OlafStorageClickHouse.enableMetadataCache(50, 10);
        assertNotNull(storage.getMetadata(1));
        Thread.sleep(150);
        assertNotNull(storage.getMetadata(1));
        assertEquals(2, driver.queries);
    }

    @Test
    void storeAndDeleteInvalidateOnlyTheWrittenIdentifier() {
        OlafStorageClickHouse.enableMetadataCache(60_000, 10);
        assertNotNull(storage.getMetadata(1));
        assertNotNull(storage.getMetadata(2));
        storage.storeMetadataExt(1, "updated", 20, 100, "new title", null);
        assertNotNull(storage.getMetadata(1));
        assertNotNull(storage.getMetadata(2));
        assertEquals(3, driver.queries);

        storage.deleteMetadata(1);
        driver.missing = true;
        assertNull(storage.getMetadata(1));
        assertNotNull(storage.getMetadata(2));
        assertEquals(4, driver.queries);
    }

    @Test
    void bulkDeleteAndClearInvalidateCachedRows() {
        OlafStorageClickHouse.enableMetadataCache(60_000, 10);
        for (long id = 1; id <= 3; id++) assertNotNull(storage.getMetadata(id));
        storage.deleteByResourceIds(List.of(1L, 2L));
        int afterDelete = driver.queries;
        for (long id = 1; id <= 3; id++) assertNotNull(storage.getMetadata(id));
        assertEquals(afterDelete + 2, driver.queries);

        storage.clear();
        driver.missing = true;
        for (long id = 1; id <= 3; id++) assertNull(storage.getMetadata(id));
        assertEquals(afterDelete + 5, driver.queries);
    }

    @Test
    void writeDuringQueryPreventsCachingTheOldRow() {
        OlafStorageClickHouse.enableMetadataCache(60_000, 10);
        driver.duringRead = () -> storage.deleteMetadata(1);
        assertNotNull(storage.getMetadata(1));
        driver.missing = true;
        assertNull(storage.getMetadata(1));
        assertEquals(2, driver.queries);
    }

    @Test
    void thirdIdentifierEvictsLeastRecentlyAccessedRow() {
        OlafStorageClickHouse.enableMetadataCache(60_000, 2);
        assertEquals(1, storage.getMetadata(1).identifier);
        assertEquals(2, storage.getMetadata(2).identifier);
        assertEquals(1, storage.getMetadata(1).identifier);
        assertEquals(3, storage.getMetadata(3).identifier);
        assertEquals(1, storage.getMetadata(1).identifier);
        assertEquals(3, driver.queries);
        assertEquals(2, storage.getMetadata(2).identifier);
        assertEquals(4, driver.queries);
    }

    private static class MetadataDriver implements Driver {
        int connections, queries;
        boolean missing, fail;
        Runnable duringRead;

        @Override public boolean acceptsURL(String url) { return url.startsWith("jdbc:olaf-metadata-test:"); }
        @Override public Connection connect(String url, Properties properties) {
            if (!acceptsURL(url)) return null;
            connections++;
            return proxy(Connection.class, (method, args) -> {
                if (method.equals("createStatement")) return statement();
                if (method.equals("prepareStatement")) return preparedStatement((String) args[0]);
                if (method.equals("close")) return null;
                throw new UnsupportedOperationException(method);
            });
        }

        private Statement statement() {
            return proxy(Statement.class, (method, args) -> {
                if (method.equals("execute")) return true; // Schema, deletes and truncation.
                if (method.equals("executeQuery")) {
                    assertTrue(((String) args[0]).contains("FROM olaf_metadata"));
                    queries++;
                    return result(0, false); // No counts for the bulk delete.
                }
                if (method.equals("close")) return null;
                throw new UnsupportedOperationException(method);
            });
        }

        private PreparedStatement preparedStatement(String sql) {
            assertTrue(sql.contains("olaf_metadata"));
            long[] id = new long[1];
            return proxy(PreparedStatement.class, (method, args) -> {
                if (method.equals("setLong")) id[0] = (long) args[1];
                if (method.startsWith("set") || method.equals("close")) return null;
                if (method.equals("executeUpdate")) return 1;
                if (method.equals("executeQuery")) {
                    queries++;
                    if (fail) throw new SQLException("simulated metadata query failure");
                    ResultSet row = result((int) id[0], !missing);
                    if (duringRead != null) duringRead.run();
                    return row;
                }
                throw new UnsupportedOperationException(method);
            });
        }

        private ResultSet result(int id, boolean present) {
            boolean[] available = {present};
            return proxy(ResultSet.class, (method, args) -> {
                if (method.equals("close")) return null;
                if (method.equals("next")) {
                    boolean next = available[0];
                    available[0] = false;
                    return next;
                }
                if (method.equals("getInt")) return "resource_id".equals(args[0]) ? id : 42;
                if (method.equals("getFloat")) return 12.5f;
                if (method.equals("getString")) {
                    if ("path".equals(args[0])) return "track-" + id;
                    if ("title".equals(args[0])) return "title";
                    if ("audio_url".equals(args[0])) return "audio";
                }
                if (method.equals("wasNull")) return false;
                throw new UnsupportedOperationException(method);
            });
        }

        @Override public DriverPropertyInfo[] getPropertyInfo(String u, Properties p) { return new DriverPropertyInfo[0]; }
        @Override public int getMajorVersion() { return 1; }
        @Override public int getMinorVersion() { return 0; }
        @Override public boolean jdbcCompliant() { return false; }
        @Override public Logger getParentLogger() { return Logger.getGlobal(); }
    }

    @FunctionalInterface interface Call { Object invoke(String method, Object[] args) throws Throwable; }
    private static <T> T proxy(Class<T> type, Call call) {
        return type.cast(Proxy.newProxyInstance(type.getClassLoader(), new Class<?>[]{type},
                (object, method, args) -> call.invoke(method.getName(), args)));
    }
}
