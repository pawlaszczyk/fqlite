package fqlite.blob;

import java.io.File;
import java.io.IOException;
import java.io.InputStream;
import java.nio.file.Files;

import fqlite.util.BinaryFormatDetector;
import fqlite.util.BinaryFormatDetector.BinaryFormat;

/**
 * One-line description of BLOB values that are no picture or document but say something by
 * themselves: Chromium-encrypted values, DPAPI blobs and Core Data references to external files.
 * Shown in the table cell after {@code [BLOB-n]}, in the tooltip and in the headless API.
 */
public final class BlobInfo {

	private BlobInfo() {
	}

	/**
	 * @param b      the BLOB value
	 * @param dbPath path of the database (resolves Core Data external files), may be null
	 * @return the description or null if the value is none of these formats
	 */
	public static String describe(byte[] b, String dbPath) {
		if (b == null || b.length < 2)
			return null;
		if (CoreData.isExternalRef(b))
			return coreDataExternal(b, dbPath);
		if (Dpapi.isDpapi(b)) {
			Dpapi.Header h = Dpapi.parse(b);
			return h == null ? "DPAPI blob (damaged header)" : h.summary();
		}
		if (Chromium.isChromium(b))
			return Chromium.analyze(b).summary();
		return null;
	}

	private static String coreDataExternal(byte[] b, String dbPath) {
		String uuid = CoreData.externalUuid(b);
		File f = CoreData.externalFile(dbPath, b);
		StringBuilder sb = new StringBuilder("Core Data external file ").append(uuid);
		if (f == null)
			return sb.toString();
		String rel = f.getParentFile().getParentFile().getName() + File.separator + "_EXTERNAL_DATA" + File.separator + uuid;
		if (!f.isFile())
			return sb.append(" (not found: ").append(rel).append(')').toString();
		sb.append(" (found, ").append(f.length()).append(" bytes");
		String label = formatName(f);
		if (label != null)
			sb.append(", ").append(label);
		return sb.append(')').toString();
	}

	/** format of a file by its first bytes, e.g. "JPEG", or null */
	public static String formatName(File f) {
		try (InputStream in = Files.newInputStream(f.toPath())) {
			BinaryFormat bf = BinaryFormatDetector.detectSignature(in.readNBytes(4096));
			return bf == BinaryFormat.BIN ? null : bf.name();
		} catch (IOException e) {
			return null;
		}
	}
}
