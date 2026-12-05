package fqlite.blob;

import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.charset.StandardCharsets;

/**
 * Header of a Windows DPAPI blob ({@code CryptProtectData}). Windows applications keep secrets
 * protected with DPAPI in BLOB columns, e.g. Chromium before version 80 ({@code Login
 * Data.password_value}, {@code Cookies.encrypted_value}), and Chromium's AES key in "Local State"
 * is a DPAPI blob too. Decrypting needs the user's master key; the header names it.
 * <p>
 * Layout (little-endian): version (4, = 1), provider GUID (16,
 * {@code df9d8cd0-1501-11d1-8c7a-00c04fc297eb}), master key version (4), master key GUID (16),
 * flags (4), description length (4) + description (UTF-16LE), encryption algorithm (4) + key
 * length (4), salt length (4) + salt, HMAC key length (4) + key, hash algorithm (4) + length (4),
 * HMAC2 key length (4) + key, data length (4) + data, signature length (4) + signature.
 */
public final class Dpapi {

	private Dpapi() {
	}

	/** version 1 + provider GUID df9d8cd0-1501-11d1-8c7a-00c04fc297eb */
	static final byte[] MAGIC = { 0x01, 0x00, 0x00, 0x00, (byte) 0xD0, (byte) 0x8C, (byte) 0x9D, (byte) 0xDF, 0x01, 0x15,
			(byte) 0xD1, 0x11, (byte) 0x8C, 0x7A, 0x00, (byte) 0xC0, 0x4F, (byte) 0xC2, (byte) 0x97, (byte) 0xEB };

	public record Header(String masterKey, int masterKeyVersion, int flags, String description, int cryptAlg,
			int cryptKeyLen, int hashAlg, int hashLen, int saltLen, int dataLen, int signLen, boolean complete) {

		/** e.g. "DPAPI master key {…}, AES-256/SHA-512, description "…"" */
		public String summary() {
			StringBuilder sb = new StringBuilder("DPAPI master key {").append(masterKey).append("}, ")
					.append(algName(cryptAlg)).append('/').append(algName(hashAlg));
			if (!description.isEmpty())
				sb.append(", description \"").append(description).append('"');
			sb.append(", ").append(dataLen).append(" bytes encrypted");
			if (!complete)
				sb.append(" (truncated)");
			return sb.toString();
		}
	}

	public static boolean isDpapi(byte[] b) {
		if (b == null || b.length < MAGIC.length + 24)
			return false;
		for (int i = 0; i < MAGIC.length; i++)
			if (b[i] != MAGIC[i])
				return false;
		return true;
	}

	/** GUID in its text form (first three fields little-endian) */
	static String guid(ByteBuffer bb) {
		long d1 = bb.getInt() & 0xFFFFFFFFL;
		int d2 = bb.getShort() & 0xFFFF, d3 = bb.getShort() & 0xFFFF;
		byte[] d4 = new byte[8];
		bb.get(d4);
		StringBuilder sb = new StringBuilder(String.format("%08x-%04x-%04x-", d1, d2, d3));
		for (int i = 0; i < 8; i++) {
			if (i == 2)
				sb.append('-');
			sb.append(String.format("%02x", d4[i]));
		}
		return sb.toString();
	}

	public static String algName(int alg) {
		return switch (alg) {
			case 0x6601 -> "DES";
			case 0x6603 -> "3DES";
			case 0x6609 -> "3DES-112";
			case 0x660E -> "AES-128";
			case 0x660F -> "AES-192";
			case 0x6610 -> "AES-256";
			case 0x8003 -> "MD5";
			case 0x8004 -> "SHA-1";
			case 0x800C -> "SHA-256";
			case 0x800D -> "SHA-384";
			case 0x800E -> "SHA-512";
			default -> String.format("ALG_0x%04X", alg);
		};
	}

	/**
	 * Reads the header. A blob cut off after the description (e.g. a partly overwritten deleted
	 * record) still yields master key and description, flagged as incomplete.
	 *
	 * @return the header or null if the bytes are no DPAPI blob
	 */
	public static Header parse(byte[] b) {
		if (!isDpapi(b))
			return null;
		ByteBuffer bb = ByteBuffer.wrap(b).order(ByteOrder.LITTLE_ENDIAN);
		bb.position(MAGIC.length);
		int mkVersion = bb.getInt();
		String mk = guid(bb);
		if (bb.remaining() < 8)
			return null;
		int flags = bb.getInt();
		int descLen = bb.getInt();
		if (descLen < 0 || descLen > bb.remaining() || descLen % 2 != 0)
			return null;
		byte[] d = new byte[descLen];
		bb.get(d);
		String desc = new String(d, StandardCharsets.UTF_16LE);
		int z = desc.indexOf('\0');
		if (z >= 0)
			desc = desc.substring(0, z);
		int[] f = new int[8]; // cryptAlg, cryptLen, salt, hmacKey, hashAlg, hashLen, hmac2, data
		int signLen = -1;
		boolean complete = false;
		try {
			f[0] = bb.getInt();
			f[1] = bb.getInt();
			f[2] = skip(bb);
			f[3] = skip(bb);
			f[4] = bb.getInt();
			f[5] = bb.getInt();
			f[6] = skip(bb);
			f[7] = skip(bb);
			signLen = skip(bb);
			complete = true;
		} catch (RuntimeException e) {
			// truncated: keep what was read
		}
		return new Header(mk, mkVersion, flags, desc, f[0], f[1], f[4], f[5], f[2], f[7], signLen, complete);
	}

	/** reads a length and skips that many bytes */
	private static int skip(ByteBuffer bb) {
		int n = bb.getInt();
		if (n < 0 || n > bb.remaining())
			throw new IndexOutOfBoundsException();
		bb.position(bb.position() + n);
		return n;
	}
}
