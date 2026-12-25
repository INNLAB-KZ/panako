package be.panako.http;

import be.panako.strategy.QueryResult;
import be.panako.strategy.Strategy;
import be.panako.util.Config;
import be.panako.util.Key;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;

import static org.junit.jupiter.api.Assertions.*;

/** Request parsing and window layout of listening-box chunks; no storage involved. */
class DeviceChunksTest {

	@Test
	void parsesIdsOffsetAndPrints() {
		DeviceChunks.Chunk c = DeviceChunks.parse("{\"chunk_id\":\"c-1\",\"recording_id\":\"r-1\","
				+ "\"device_id\":\"d-1\",\"offset_seconds\":123.456,"
				+ "\"prints\":[[17179869183,0], [2999046813 , 7500],[1,12]]}");
		assertEquals("c-1", c.chunkId);
		assertEquals("r-1", c.recordingId);
		assertEquals("d-1", c.deviceId);
		assertEquals("123.456", c.offsetSeconds);
		assertEquals(3, c.prints.size());
		assertEquals(17179869183L, c.prints.get(0).hash());
		assertEquals(7500, c.prints.get(1).t1);
		assertEquals(2999046813L, c.prints.get(1).hash());
	}

	@Test
	void emptyPrintsAndMissingOptionalFields() {
		DeviceChunks.Chunk c = DeviceChunks.parse("{\"prints\":[],\"chunk_id\":\"c-2\"}");
		assertTrue(c.prints.isEmpty());
		assertNull(c.recordingId);
		assertNull(c.offsetSeconds);
	}

	@Test
	void nestedKeysAreNotMistakenForTopLevelOnes() {
		DeviceChunks.Chunk c = DeviceChunks.parse("{\"meta\":{\"chunk_id\":\"wrong\"},\"chunk_id\":\"right\",\"prints\":[[5,1]]}");
		assertEquals("right", c.chunkId);
	}

	@Test
	void rejectsBadRequests() {
		assertThrows(IllegalArgumentException.class, () -> DeviceChunks.parse("{\"prints\":[[1,2]]}"));
		assertThrows(IllegalArgumentException.class, () -> DeviceChunks.parse("{\"chunk_id\":\"c\"}"));
		assertThrows(IllegalArgumentException.class, () -> DeviceChunks.parse("{\"chunk_id\":\"c\",\"prints\":[[1]]}"));
		assertThrows(IllegalArgumentException.class, () -> DeviceChunks.parse("{\"chunk_id\":\"c\",\"prints\":[[-1,2]]}"));
		assertThrows(IllegalArgumentException.class, () -> DeviceChunks.parse("{\"chunk_id\":\"c\",\"prints\":[[17179869184,2]]}"));
		assertThrows(IllegalArgumentException.class, () -> DeviceChunks.parse("{\"chunk_id\":\"c\",\"prints\":[[1,2]"));
		assertThrows(IllegalArgumentException.class,
				() -> DeviceChunks.parse("{\"chunk_id\":\"c\",\"offset_seconds\":\"x\",\"prints\":[]}"));
	}

	@Test
	void errorEchoesTheRequestIds() {
		String json = DeviceChunks.error("{\"chunk_id\":\"c-3\",\"recording_id\":\"r-3\",\"offset_seconds\":60,\"prints\":[[1]]}",
				"Bad print at index 0");
		assertTrue(json.startsWith("{\"status\":\"error\",\"chunk_id\":\"c-3\",\"recording_id\":\"r-3\","), json);
		assertTrue(json.contains("\"offset_seconds\":60,"), json);
		assertTrue(json.contains("\"source\":\"device\""), json);
		assertTrue(json.contains("\"error\":\"Bad print at index 0\""), json);
		assertTrue(DeviceChunks.error("not json", "x").contains("\"chunk_id\":null"));
	}

	@Test
	void shortChunkIsOneWindowOverTheWholeChunk() throws Exception {
		assertEquals(List.of("0+25"), windows(25.0));
	}

	@Test
	void tailAfterTheLastFullWindowGetsAWindowAlignedToTheEnd() throws Exception {
		int step = Config.getInt(Key.MONITOR_STEP_SIZE);
		int overlap = Config.getInt(Key.MONITOR_OVERLAP);
		assertEquals(30, step);
		assertEquals(10, overlap);
		// 75 s: monitor queries 0-30, 20-50 and 40-70; 70-75 would be left out without the tail window 45-75.
		assertEquals(List.of("0+30", "20+30", "40+30", "45+30"), windows(75.0));
		// 70 s: the monitor loop stops before 40-70 (it needs a window to end before the end), the tail adds it.
		assertEquals(List.of("0+30", "20+30", "40+30"), windows(70.0));
		// 60 s: monitor queries 0-30 and 20-50, the tail window is 30-60.
		assertEquals(List.of("0+30", "20+30", "30+30"), windows(60.0));
	}

	@Test
	void recognizeWithoutPrintsReturnsAnEmptyResult() throws Exception {
		String json = DeviceChunks.recognize(null,
				DeviceChunks.parse("{\"chunk_id\":\"c-4\",\"recording_id\":\"r-4\",\"device_id\":\"d-4\",\"offset_seconds\":0,\"prints\":[]}"));
		assertTrue(json.startsWith("{\"chunk_id\":\"c-4\",\"recording_id\":\"r-4\",\"device_id\":\"d-4\",\"offset_seconds\":0,"), json);
		assertTrue(json.contains("\"source\":\"device\""), json);
		assertTrue(json.contains("\"status\":\"ok\""), json);
		assertTrue(json.contains("\"matches\":[]"), json);
		assertTrue(json.contains("\"prints_count\":0"), json);
	}

	private static List<String> windows(double duration) throws Exception {
		List<String> seen = Collections.synchronizedList(new ArrayList<>());
		MonitorHandler.WindowQuerier recorder = (Strategy s, int offset, int length, int max) -> {
			seen.add(offset + "+" + length);
			return new ArrayList<QueryResult>();
		};
		DeviceChunks.scan(null, recorder, duration);
		List<String> sorted = new ArrayList<>(seen);
		sorted.sort(java.util.Comparator.comparingInt(w -> Integer.parseInt(w.substring(0, w.indexOf('+')))));
		return sorted;
	}
}
