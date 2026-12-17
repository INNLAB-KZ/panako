package be.panako.strategy.olaf.storage;

import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;

class JdbcUrlRedactionTest {
    @Test
    void passwordIsNotLogged() {
        String url = "jdbc:ch://10.0.1.2:8123/default?user=default&password=secret";
        String redacted = OlafStorageClickHouse.redactJdbcUrl(url);
        assertFalse(redacted.contains("secret"));
        assertEquals("jdbc:ch://10.0.1.2:8123/default?<redacted>", redacted);
    }

    @Test
    void urlWithoutQueryIsUnchanged() {
        assertEquals("jdbc:ch://host:8123/db", OlafStorageClickHouse.redactJdbcUrl("jdbc:ch://host:8123/db"));
    }
}
