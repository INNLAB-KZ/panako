package be.panako.http;

import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpHandler;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.logging.Level;
import java.util.logging.Logger;

/** Synchronous counterpart of the device comparison stream. */
final class CompareFingerprintsHandler implements HttpHandler {
	private static final Logger LOG = Logger.getLogger(CompareFingerprintsHandler.class.getName());

	@Override
	public void handle(HttpExchange exchange) throws IOException {
		if (!"/api/v1/compare/fingerprints".equals(exchange.getRequestURI().getPath())) {
			HttpUtil.sendJson(exchange, 404, DeviceCompare.error(null, "Not found"));
			return;
		}
		if (!"POST".equals(exchange.getRequestMethod())) {
			HttpUtil.sendJson(exchange, 405, DeviceCompare.error(null, "Method not allowed"));
			return;
		}
		String body = new String(exchange.getRequestBody().readAllBytes(), StandardCharsets.UTF_8);
		DeviceCompareRequest request;
		try {
			request = DeviceCompareRequest.parse(body, false);
		} catch (IllegalArgumentException e) {
			HttpUtil.sendJson(exchange, 400, DeviceCompare.error(DeviceCompareRequest.errorId(body), e.getMessage()));
			return;
		}
		try {
			HttpUtil.sendJson(exchange, 200, DeviceCompare.compare(request));
		} catch (RuntimeException e) {
			LOG.log(Level.SEVERE, "Device comparison failed", e);
			HttpUtil.sendJson(exchange, 500, DeviceCompare.error(request.requestId, "Comparison failed"));
		}
	}
}
