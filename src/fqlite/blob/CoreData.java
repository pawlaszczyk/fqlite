package fqlite.blob;

import java.io.File;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;

import fqlite.util.BinaryFormatDetector;

/**
 * Binary attributes of Apple Core Data with "Allows External Storage"
 * ({@code allowsExternalBinaryDataStorage}). Core Data puts one marker byte in front of the value:
 * <ul>
 * <li>{@code 0x01} + the data: the value is stored in the database itself (inline);</li>
 * <li>{@code 0x02} + UUID (36 ASCII characters) + {@code 0x00}: the value is stored in the file
 * {@code .<store>_SUPPORT/_EXTERNAL_DATA/<UUID>} next to the database ({@code <store>} is the
 * database file name without extension). Core Data does this for values from about 100 KB.</li>
 * </ul>
 * Checked with stores written by Core Data itself (macOS 15/iOS 18 SDK) and with Threema
 * ({@code ZIMAGEDATA.ZDATA}, {@code ZFILEDATA.ZDATA}).
 * <p>
 * The marker byte {@code 0x01} alone is far too common: an inline value is only recognised if the
 * rest starts with a strong signature (picture, video, audio, PDF, plist, gzip, JSONB ...).
 */
public final class CoreData {

	private CoreData() {
	}

	public static final byte INLINE = 0x01, EXTERNAL = 0x02;

	/** true for {@code 0x02} + UUID + optional NUL */
	public static boolean isExternalRef(byte[] b) {
		if (b == null || (b.length != 37 && b.length != 38) || b[0] != EXTERNAL)
			return false;
		if (b.length == 38 && b[37] != 0)
			return false;
		for (int i = 0; i < 36; i++) {
			int c = b[1 + i] & 0xFF;
			boolean dash = i == 8 || i == 13 || i == 18 || i == 23;
			if (dash ? c != '-' : !((c >= '0' && c <= '9') || (c >= 'A' && c <= 'F') || (c >= 'a' && c <= 'f')))
				return false;
		}
		return true;
	}

	/** the UUID (= file name in _EXTERNAL_DATA) of an external reference, otherwise null */
	public static String externalUuid(byte[] b) {
		return isExternalRef(b) ? new String(b, 1, 36, StandardCharsets.US_ASCII) : null;
	}

	/** true for {@code 0x01} + data with a strong signature */
	public static boolean isInline(byte[] b) {
		if (b == null || b.length < 5 || b[0] != INLINE)
			return false;
		return BinaryFormatDetector.isStrong(BinaryFormatDetector.detectSignature(Arrays.copyOfRange(b, 1, Math.min(b.length, 1 + 4096))));
	}

	/** the value without the inline marker; any other value unchanged */
	public static byte[] content(byte[] b) {
		return isInline(b) ? Arrays.copyOfRange(b, 1, b.length) : b;
	}

	/**
	 * The file an external reference points to: {@code <dir>/.<store>_SUPPORT/_EXTERNAL_DATA/<UUID>}.
	 *
	 * @param dbPath path of the database file
	 * @return the file (it may not exist) or null if the value is no external reference
	 */
	public static File externalFile(String dbPath, byte[] b) {
		String uuid = externalUuid(b);
		if (uuid == null || dbPath == null)
			return null;
		File db = new File(dbPath);
		String name = db.getName();
		int dot = name.lastIndexOf('.');
		String store = dot > 0 ? name.substring(0, dot) : name;
		File dir = db.getAbsoluteFile().getParentFile();
		return new File(new File(new File(dir, "." + store + "_SUPPORT"), "_EXTERNAL_DATA"), uuid);
	}
}
