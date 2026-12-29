package be.panako.http;

import be.panako.strategy.olaf.storage.OlafStorageMemory;
import be.panako.util.Config;
import be.panako.util.Key;
import com.sun.net.httpserver.HttpServer;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.net.InetSocketAddress;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;

import static org.junit.jupiter.api.Assertions.*;

class CompareFingerprintsHandlerTest {
	private static final String PATH = "/api/v1/compare/fingerprints";
	private HttpServer server;
	private String oldStorage, oldCache, oldKey;

	@BeforeEach
	void start() throws Exception {
		oldStorage = Config.get(Key.OLAF_STORAGE);
		oldCache = Config.get(Key.OLAF_CACHE_TO_FILE);
		oldKey = Config.get(Key.API_KEY);
		Config.set(Key.OLAF_STORAGE, "MEM");
		Config.set(Key.OLAF_CACHE_TO_FILE, "FALSE");
		Config.set(Key.API_KEY, "compare-test");
		server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
		server.createContext(PATH, new ApiKeyFilter(new CompareFingerprintsHandler()));
		server.start();
	}

	@AfterEach
	void stop() {
		server.stop(0);
		OlafStorageMemory.getInstance().clear();
		Config.set(Key.OLAF_STORAGE, oldStorage);
		Config.set(Key.OLAF_CACHE_TO_FILE, oldCache);
		Config.set(Key.API_KEY, oldKey);
	}

	private HttpResponse<String> send(String suffix, String body, boolean authenticated) throws Exception {
		HttpRequest.Builder request = HttpRequest.newBuilder(URI.create("http://127.0.0.1:"
				+ server.getAddress().getPort() + PATH + suffix)).timeout(Duration.ofSeconds(5));
		if (authenticated) request.header("X-API-Key", "compare-test");
		if (body != null) request.header("Content-Type", "application/json").POST(HttpRequest.BodyPublishers.ofString(body));
		return HttpClient.newHttpClient().send(request.build(), HttpResponse.BodyHandlers.ofString());
	}

	@Test
	void comparesWithoutRequestId() throws Exception {
		OlafStorageMemory storage = OlafStorageMemory.getInstance();
		storage.storeMetadata(123, "FRX282511765.wav", 10, 3);
		for (int i = 1; i <= 3; i++) storage.addToStoreQueue(10 * i, 123, 125 + i);
		HttpResponse<String> response = send("", "{\"references\":[{\"identifier\":123}],"
				+ "\"prints\":[[10,1],[20,2],[30,3]]}", true);
		assertEquals(200, response.statusCode());
		assertTrue(response.body().startsWith("{\"status\":\"ok\",\"request_id\":null,"), response.body());
		assertTrue(response.body().contains("\"offset_seconds\":1.000,\"time_factor\":1.000,\"hits\":3"), response.body());
	}

	@Test
	void invalidRequestEchoesItsId() throws Exception {
		HttpResponse<String> response = send("", "{\"request_id\":\"bad\",\"references\":[{\"identifier\":1}],\"prints\":[]}", true);
		assertEquals(400, response.statusCode());
		assertTrue(response.body().startsWith("{\"status\":\"error\",\"request_id\":\"bad\",\"error\":\""), response.body());
	}

	@Test
	void requiresAuthenticationPostAndExactPath() throws Exception {
		assertEquals(401, send("", "{}", false).statusCode());
		assertEquals(405, send("", null, true).statusCode());
		assertEquals(404, send("/extra", "{}", true).statusCode());
	}
}
