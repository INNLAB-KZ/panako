package be.panako.http;

import be.panako.util.FileUtils;

import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;

/** A single pass over the comparison request, including the box's [hash,t1] pairs. */
final class DeviceCompareRequest {
	static final class Reference {
		final String isrc;
		final int identifier;

		Reference(String isrc, int identifier) {
			this.isrc = isrc;
			this.identifier = identifier;
		}
	}

	static final class Print {
		final long hash;
		final int block;
		int group;

		Print(long hash, int block) {
			this.hash = hash;
			this.block = block;
		}
	}

	String requestId;
	int binSeconds = 12;
	int maxAlignments = 3;
	final List<Reference> references = new ArrayList<>();
	final List<Print> prints = new ArrayList<>();

	private DeviceCompareRequest() {}

	/** Recover the correlation ID even if a different field failed before we reached it. */
	static String errorId(String body) {
		int start = DeviceChunks.valueStart(body, "request_id");
		if (start < 0) return null;
		Reader in = new Reader(body);
		in.pos = start;
		try {
			return in.string();
		} catch (IllegalArgumentException e) {
			return null;
		}
	}

	static DeviceCompareRequest parse(String body, boolean requireId) {
		Reader in = new Reader(body);
		DeviceCompareRequest request = new DeviceCompareRequest();
		Set<String> fields = new HashSet<>();
		in.expect('{');
		do {
			String key = in.string();
			if (!fields.add(key)) throw new IllegalArgumentException("Duplicate request field");
			in.expect(':');
			switch (key) {
				case "request_id":
					request.requestId = in.string();
					if (request.requestId.isBlank()) throw new IllegalArgumentException("Empty 'request_id'");
					break;
				case "references":
					in.expect('[');
					if (in.take(']')) throw new IllegalArgumentException("Empty 'references'");
					do {
						if (request.references.size() == 8) throw new IllegalArgumentException("Too many references");
						request.references.add(in.reference());
					} while (in.take(','));
					in.expect(']');
					break;
				case "prints":
					in.expect('[');
					if (in.take(']')) throw new IllegalArgumentException("Empty 'prints'");
					do {
						if (request.prints.size() == 200_000) throw new IllegalArgumentException("Too many prints");
						in.expect('[');
						long hash = in.integer("hash", 0, (1L << 34) - 1);
						in.expect(',');
						int t1 = (int) in.integer("t1", 0, Integer.MAX_VALUE);
						in.expect(']');
						request.prints.add(new Print(hash, t1));
					} while (in.take(','));
					in.expect(']');
					break;
				case "bin_seconds":
					request.binSeconds = (int) in.integer(key, 1, 60);
					break;
				case "max_alignments":
					request.maxAlignments = (int) in.integer(key, 1, 10);
					break;
				default:
					throw new IllegalArgumentException("Unknown comparison field");
			}
		} while (in.take(','));
		in.expect('}');
		in.skip();
		if (in.pos != in.body.length()) throw new IllegalArgumentException("Trailing data");
		if (requireId && request.requestId == null) throw new IllegalArgumentException("Missing 'request_id'");
		if (request.references.isEmpty()) throw new IllegalArgumentException("Missing 'references'");
		if (request.prints.isEmpty()) throw new IllegalArgumentException("Missing 'prints'");
		return request;
	}

	private static final class Reader {
		final String body;
		int pos;

		Reader(String body) {
			if (body == null || body.isEmpty()) throw new IllegalArgumentException("Empty request");
			this.body = body;
		}

		Reference reference() {
			expect('{');
			String key = string();
			expect(':');
			Reference reference;
			if ("isrc".equals(key)) {
				String isrc = string();
				if (isrc.isBlank()) throw new IllegalArgumentException("Empty 'isrc'");
				reference = new Reference(isrc, FileUtils.getIdentifier(isrc));
			} else if ("identifier".equals(key)) {
				reference = new Reference(null, (int) integer(key, 1, Integer.MAX_VALUE));
			} else {
				throw new IllegalArgumentException("Expected 'isrc' or 'identifier'");
			}
			expect('}');
			return reference;
		}

		void skip() {
			while (pos < body.length() && Character.isWhitespace(body.charAt(pos))) pos++;
		}

		boolean take(char c) {
			skip();
			if (pos >= body.length() || body.charAt(pos) != c) return false;
			pos++;
			return true;
		}

		void expect(char c) {
			if (!take(c)) throw new IllegalArgumentException("Expected '" + c + "' at position " + pos);
		}

		long integer(String key, int min, long max) {
			skip();
			int start = pos;
			long value = 0;
			while (pos < body.length()) {
				char c = body.charAt(pos);
				if (c < '0' || c > '9') break;
				pos++;
				value = value * 10 + (c - '0');
				if (value > max) break;
			}
			if (pos == start || value < min || value > max || (pos > start + 1 && body.charAt(start) == '0')) {
				throw new IllegalArgumentException("Expected '" + key + "' between " + min + " and " + max);
			}
			return value;
		}

		String string() {
			expect('"');
			StringBuilder out = new StringBuilder();
			while (pos < body.length()) {
				char c = body.charAt(pos++);
				if (c == '"') return out.toString();
				if (c == '\\') {
					if (pos == body.length()) break;
					char escape = body.charAt(pos++);
					if (escape == 'u' && pos + 4 <= body.length()) {
						c = 0;
						for (int i = 0; i < 4; i++) {
							int digit = Character.digit(body.charAt(pos++), 16);
							if (digit < 0) throw new IllegalArgumentException("Bad Unicode escape");
							c = (char) (c * 16 + digit);
						}
						if (c < ' ') throw new IllegalArgumentException("Invalid control character");
					} else {
						int index = "\"\\/nrt".indexOf(escape);
						if (index < 0) throw new IllegalArgumentException("Bad string escape");
						c = "\"\\/\n\r\t".charAt(index);
					}
				} else if (c < ' ') {
					throw new IllegalArgumentException("Invalid string");
				}
				out.append(c);
			}
			throw new IllegalArgumentException("Unterminated string");
		}
	}
}
