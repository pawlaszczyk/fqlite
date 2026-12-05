package fqlite.blob;

import java.nio.ByteBuffer;
import java.nio.charset.CharacterCodingException;
import java.nio.charset.CodingErrorAction;
import java.nio.charset.StandardCharsets;
import java.util.Base64;

import fqlite.viewer.parser.JsonParser;

/**
 * Decoder for serialized Sendbird objects (Sendbird Chat SDK: {@code BaseMessage.serialize()},
 * {@code BaseChannel.serialize()}). Apps that use Sendbird for chat keep the SDK's message and
 * channel objects in BLOB columns such as {@code serializedSendbirdMessage} or
 * {@code serializedSendbirdChannel}.
 * <p>
 * Layout: the object as JSON text, Base64-encoded (MIME style, lines of 76 characters separated
 * by CR LF), then every byte XORed with the low byte of its position:
 * {@code blob[i] = base64[i] ^ (i & 0xFF)}. Decoding reverses the two steps.
 * <p>
 * There is no magic number. {@link #isSendbird(byte[])} accepts a BLOB only if, after the XOR,
 * it consists of Base64 characters only and decodes to valid UTF-8 JSON (object or array). The
 * first byte is checked first ('e' or 'W', the Base64 start of '{' or '['), so the test costs
 * next to nothing for other BLOBs.
 */
public final class Sendbird {

	private Sendbird() {
	}

	/** smallest BLOB recognised automatically: Base64 of "{}" has 4 characters */
	private static final int MIN_LENGTH = 4;

	/** the obfuscation layer removed: Base64 text (with line breaks) */
	public static byte[] unxor(byte[] b) {
		byte[] x = new byte[b.length];
		for (int i = 0; i < b.length; i++)
			x[i] = (byte) (b[i] ^ (i & 0xFF));
		return x;
	}

	/** the reverse of {@link #decode}: JSON text to a serialized Sendbird BLOB (for tests) */
	public static byte[] encode(String json) {
		return unxor(Base64.getMimeEncoder().encode(json.getBytes(StandardCharsets.UTF_8)));
	}

	/**
	 * True if the bytes are a serialized Sendbird object: XOR layer, Base64 and a JSON object
	 * or array that parses completely.
	 */
	public static boolean isSendbird(byte[] b) {
		if (b == null || b.length < MIN_LENGTH)
			return false;
		// '{' -> Base64 'e', '[' -> 'W' (position 0: XOR with 0)
		if (b[0] != 'e' && b[0] != 'W')
			return false;
		try {
			decode(b);
			return true;
		} catch (DecodeException e) {
			return false;
		}
	}

	/**
	 * Decodes a serialized Sendbird object into its JSON text.
	 *
	 * @throws DecodeException if the bytes are not a serialized Sendbird object
	 */
	public static String decode(byte[] b) {
		if (b == null)
			throw new DecodeException("no data");
		byte[] x = unxor(b);
		for (int i = 0; i < x.length; i++) {
			int c = x[i] & 0xFF;
			boolean ok = (c >= 'A' && c <= 'Z') || (c >= 'a' && c <= 'z') || (c >= '0' && c <= '9')
					|| c == '+' || c == '/' || c == '=' || c == '\r' || c == '\n';
			if (!ok)
				throw new DecodeException("no Base64 character after XOR at offset " + i);
		}
		byte[] raw;
		try {
			raw = Base64.getMimeDecoder().decode(x);
		} catch (IllegalArgumentException e) {
			throw new DecodeException("invalid Base64: " + e.getMessage());
		}
		String json;
		try {
			json = StandardCharsets.UTF_8.newDecoder().onMalformedInput(CodingErrorAction.REPORT)
					.onUnmappableCharacter(CodingErrorAction.REPORT).decode(ByteBuffer.wrap(raw)).toString();
		} catch (CharacterCodingException e) {
			throw new DecodeException("decoded content is not UTF-8");
		}
		String t = json.strip();
		if (!((t.startsWith("{") && t.endsWith("}")) || (t.startsWith("[") && t.endsWith("]"))))
			throw new DecodeException("decoded content is no JSON object or array");
		try {
			new JsonParser().parse(t);
		} catch (Exception e) {
			throw new DecodeException("decoded content is no valid JSON: " + e.getMessage());
		}
		return json;
	}

	/** JSON text if the bytes are a serialized Sendbird object, otherwise null */
	public static String tryJson(byte[] b) {
		if (b == null || b.length < MIN_LENGTH || (b[0] != 'e' && b[0] != 'W'))
			return null;
		try {
			return decode(b);
		} catch (DecodeException e) {
			return null;
		}
	}
}
