import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.Statement;
import java.util.Arrays;
import java.util.HexFormat;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Random;

import fqlite.blob.BlobDecoder;
import fqlite.blob.BlobInfo;
import fqlite.blob.Chromium;
import fqlite.blob.Codecs;
import fqlite.blob.CoreData;
import fqlite.blob.Dpapi;
import fqlite.headless.FQLiteHeadless;
import fqlite.headless.RecoveredRecord;
import fqlite.headless.RecoveryResult;
import fqlite.types.BLOBTYPE;
import fqlite.util.BinaryFormatDetector;
import fqlite.util.BinaryFormatDetector.BinaryFormat;

/**
 * Checks the BLOB formats added in 5.41: pictures/video/audio (WebP, AVIF, MP4, MOV, 3GP, M4A,
 * Matroska, WebM, AVI, WAV, Ogg, Opus, AMR, MP3, FLAC, CAF), Chromium-encrypted values, DPAPI
 * blobs, Core Data external storage (inline marker and references to external files) and
 * Snappy-compressed values (Firefox LocalStorage). The Snappy vectors were produced with the
 * reference library (libsnappy), the expected plaintexts are given as SHA-256.
 * No GUI. Run with ./gradlew blobFormatsTest (working directory: project root).
 * <p>
 * Test data:
 * <ul>
 * <li>tests/data/blobformats: written by cwebp, sips (HEIC, AVIF), afconvert (M4A, CAF, 3GP, FLAC),
 * AVFoundation (MP4, MOV) and Python's wave module (WAV); AMR, Ogg/Opus, Ogg/Vorbis, Matroska,
 * WebM, AVI and MP3 constructed after their specifications (RFC 4867, RFC 3533/7845, EBML, RIFF,
 * ISO 11172-3); FLAC: first 2 KB of an afconvert file.</li>
 * <li>Chromium: encrypted with OpenSSL (PBKDF2-HMAC-SHA1 "saltysalt", AES-128-CBC, IV 16 spaces),
 * independently of the Java code.</li>
 * <li>Core Data: byte layout taken from a store written by Core Data itself (NSPersistentStore,
 * allowsExternalBinaryDataStorage).</li>
 * <li>DPAPI: synthetic blob built after the documented DPAPI_BLOB layout (Python).</li>
 * </ul>
 */
public class BlobFormatsTest {

	static final Path DATA = Path.of("tests", "data", "blobformats");

	static final Map<String, BinaryFormat> MEDIA = new LinkedHashMap<>();
	static {
		MEDIA.put("sample.webp", BinaryFormat.WEBP);
		MEDIA.put("sample.avif", BinaryFormat.AVIF);
		MEDIA.put("sample.heic", BinaryFormat.HEIC);
		MEDIA.put("sample.mp4", BinaryFormat.MP4);
		MEDIA.put("sample.mov", BinaryFormat.MOV);
		MEDIA.put("sample.3gp", BinaryFormat.THREEGP);
		MEDIA.put("sample.m4a", BinaryFormat.M4A);
		MEDIA.put("sample.mkv", BinaryFormat.MKV);
		MEDIA.put("sample.webm", BinaryFormat.WEBM);
		MEDIA.put("sample.avi", BinaryFormat.AVI);
		MEDIA.put("sample.wav", BinaryFormat.WAV);
		MEDIA.put("sample.ogg", BinaryFormat.OGG);
		MEDIA.put("sample.opus", BinaryFormat.OPUS);
		MEDIA.put("sample.amr", BinaryFormat.AMR);
		MEDIA.put("sample.mp3", BinaryFormat.MP3);
		MEDIA.put("sample-noid3.mp3", BinaryFormat.MP3);
		MEDIA.put("sample.flac", BinaryFormat.FLAC);
		MEDIA.put("sample.caf", BinaryFormat.CAF);
	}

	// Chromium (OpenSSL): Linux v10 "geheim123"; cookie (db v24+, SHA-256(".example.org") + "sessionid=abc");
	// macOS v10 "mac-secret" with Keychain password "testpw" (1003 iterations)
	static final String LINUX_PW = "763130701ad6c771a86bd8c8fd9cc92d9748e7";
	static final String LINUX_COOKIE = "763130997a768d3761d0d1794ad96ed756c2d2e579b437c49fef1635f87eaa2a88d73a95f2c47b5057c198e8ff495509508f37";
	static final String MAC_PW = "76313044f3e756957ac2392a7958da2bf01c89";

	// DPAPI blob: master key 12345678-9abc-def0-1122-334455667788, description "Test secret",
	// AES-256 / SHA-512, 48 bytes data
	static final String DPAPI = "01000000D08C9DDF0115D1118C7A00C04FC297EB0100000078563412BC9AF0DE11223344556677880000000018000000540065007300740020007300650063007200650074000000106600000001000020000000000102030405060708090A0B0C0D0E0F101112131415161718191A1B1C1D1E1F000000000E8000000002000020000000000000000000000000000000000000000000000000000000000000000000000030000000000102030405060708090A0B0C0D0E0F101112131415161718191A1B1C1D1E1F202122232425262728292A2B2C2D2E2F4000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000";

	// Core Data external reference as written by Core Data: 0x02 + UUID + 0x00 (38 bytes)
	static final String UUID1 = "E68EAD39-80B3-4B42-BD61-AC87E58730FE";
	static final String UUID2 = "E18895E5-2589-4869-906D-92A4A64C6878";

	static int failures = 0;

	static void check(boolean ok, String what) {
		if (!ok) {
			failures++;
			System.out.println("FAIL: " + what);
		}
	}

	static byte[] ref(String uuid) {
		byte[] b = new byte[38];
		b[0] = 2;
		System.arraycopy(uuid.getBytes(StandardCharsets.US_ASCII), 0, b, 1, 36);
		return b;
	}

	static byte[] inline(byte[] content) {
		byte[] b = new byte[content.length + 1];
		b[0] = 1;
		System.arraycopy(content, 0, b, 1, content.length);
		return b;
	}

	static BLOBTYPE blobtype(BinaryFormat f) {
		return f == BinaryFormat.JPEG ? BLOBTYPE.JPG : f == BinaryFormat.BIN ? BLOBTYPE.UNKOWN : BLOBTYPE.valueOf(f.name());
	}

	public static void main(String[] args) throws Exception {
		HexFormat hex = HexFormat.of();

		// 1. pictures, video, audio (also behind a Core Data inline marker)
		for (Map.Entry<String, BinaryFormat> m : MEDIA.entrySet()) {
			byte[] b = Files.readAllBytes(DATA.resolve(m.getKey()));
			BinaryFormat f = BinaryFormatDetector.detect(b);
			check(f == m.getValue(), m.getKey() + ": detected " + f + ", expected " + m.getValue());
			check(BinaryFormatDetector.detect(inline(b)) == m.getValue(), m.getKey() + " behind Core Data inline marker: " + BinaryFormatDetector.detect(inline(b)));
			check(BinaryFormatDetector.icon(f) != null, m.getKey() + ": no icon");
			check(BinaryFormatDetector.isMedia(f), m.getKey() + ": not media");
			check(!blobtype(f).extension.equals(".bin"), m.getKey() + ": no file extension");
			check(Arrays.equals(b, CoreData.content(inline(b))), m.getKey() + ": Core Data content() wrong");
		}

		// 2. no false positives
		Random rnd = new Random(7);
		Map<BinaryFormat, Integer> fp = new LinkedHashMap<>();
		for (int n = 0; n < 200000; n++) {
			byte[] b = new byte[2 + rnd.nextInt(200)];
			rnd.nextBytes(b);
			if (n % 4 == 0)
				b[0] = (byte) 0xFF; // MPEG audio frame sync
			if (n % 4 == 1)
				b[0] = 1; // Core Data inline marker
			BinaryFormat f = BinaryFormatDetector.detect(b);
			if (f.ordinal() >= BinaryFormat.WEBP.ordinal() && f != BinaryFormat.BIN)
				fp.merge(f, 1, Integer::sum);
		}
		System.out.println("random BLOBs taken for a new format: " + fp);
		check(fp.isEmpty(), "random BLOBs taken for a new format: " + fp);
		check(BinaryFormatDetector.detect(inline("BM..not a bitmap".getBytes(StandardCharsets.US_ASCII))) == BinaryFormat.BIN, "0x01 + 'BM' taken for an inline bitmap");
		check(!CoreData.isInline(new byte[] { 1, 2, 3, 4, 5, 6 }), "0x01 + random taken for Core Data inline");
		check(!Chromium.isChromium("v10 this is plain text, no cipher".getBytes(StandardCharsets.US_ASCII)), "plain text 'v10...' taken for Chromium");
		check(!CoreData.isExternalRef(Arrays.copyOf(ref(UUID1), 39)), "external reference with trailing bytes accepted");
		byte[] badRef = ref(UUID1);
		badRef[9] = 'X';
		check(!CoreData.isExternalRef(badRef), "external reference with a broken UUID accepted");

		// 3. Chromium
		Chromium.Info li = Chromium.analyze(hex.parseHex(LINUX_PW));
		check(li != null && "geheim123".equals(li.plaintext()), "Linux v10 not decrypted: " + li);
		check(li != null && li.summary().equals("Chromium v10 (AES-128-CBC, Linux default key \"peanuts\") → \"geheim123\""), "summary: " + (li == null ? null : li.summary()));
		Chromium.Info lc = Chromium.analyze(hex.parseHex(LINUX_COOKIE));
		check(lc != null && "sessionid=abc".equals(lc.plaintext()), "Linux v10 cookie (v24 host hash) not decrypted: " + lc);
		Chromium.Info mac = Chromium.analyze(hex.parseHex(MAC_PW));
		check(mac != null && !mac.decrypted() && mac.note().startsWith("macOS"), "macOS v10: " + mac);
		check("mac-secret".equals(Chromium.decryptCbc(hex.parseHex(MAC_PW), "testpw", 1003)), "macOS v10 with Keychain password not decrypted");
		check(Chromium.decryptCbc(hex.parseHex(MAC_PW), "wrong", 1003) == null, "macOS v10 decrypted with a wrong password");
		byte[] gcm = new byte[3 + 12 + 21 + 16];
		rnd.nextBytes(gcm);
		gcm[0] = 'v'; gcm[1] = '1'; gcm[2] = '0';
		Chromium.Info win = Chromium.analyze(gcm);
		check(win != null && win.scheme().equals("AES-256-GCM") && win.note().startsWith("Windows"), "Windows v10: " + win);
		gcm[1] = '2';
		check(BinaryFormatDetector.detect(gcm) == BinaryFormat.CHROMIUM && Chromium.analyze(gcm).note().contains("app-bound"), "v20: " + Chromium.analyze(gcm));
		byte[] v11 = new byte[3 + 32];
		rnd.nextBytes(v11);
		v11[0] = 'v'; v11[1] = '1'; v11[2] = '1';
		check(Chromium.analyze(v11) != null && Chromium.analyze(v11).note().contains("Keyring"), "v11: " + Chromium.analyze(v11));
		check(BinaryFormatDetector.detect(hex.parseHex(LINUX_PW)) == BinaryFormat.CHROMIUM, "Chromium not detected");

		// 4. DPAPI
		byte[] dp = hex.parseHex(DPAPI);
		Dpapi.Header h = Dpapi.parse(dp);
		check(h != null && h.complete() && h.masterKey().equals("12345678-9abc-def0-1122-334455667788"), "DPAPI master key: " + h);
		check(h != null && h.description().equals("Test secret") && h.cryptAlg() == 0x6610 && h.hashAlg() == 0x800E && h.dataLen() == 48 && h.signLen() == 64, "DPAPI fields: " + h);
		check(h != null && h.summary().equals("DPAPI master key {12345678-9abc-def0-1122-334455667788}, AES-256/SHA-512, description \"Test secret\", 48 bytes encrypted"), "DPAPI summary: " + (h == null ? null : h.summary()));
		Dpapi.Header ht = Dpapi.parse(Arrays.copyOf(dp, 100));
		check(ht != null && !ht.complete() && ht.description().equals("Test secret"), "truncated DPAPI blob: " + ht);
		check(BinaryFormatDetector.detect(dp) == BinaryFormat.DPAPI, "DPAPI not detected");

		// 5. Core Data
		check(BinaryFormatDetector.detect(ref(UUID1)) == BinaryFormat.COREDATA_EXT, "external reference not detected");
		check(UUID1.equals(CoreData.externalUuid(ref(UUID1))), "UUID of external reference");
		check(CoreData.isExternalRef(Arrays.copyOf(ref(UUID1), 37)), "external reference without NUL");
		byte[] webp = Files.readAllBytes(DATA.resolve("sample.webp"));
		BlobDecoder.Result dr = BlobDecoder.decode(ref(UUID1));
		check(dr.chain().equals("Core Data (external file)") && dr.structured(), "BlobDecoder external: " + dr.chain());
		check(BlobDecoder.decode(inline("bplist00Ð\u0008\u0000\u0000\u0000\u0000\u0000\u0000\u0001\u0001\u0000\u0000\u0000\u0000\u0000\u0000\u0000\u0001\u0000\u0000\u0000\u0000\u0000\u0000\u0000\u0000\u0000\u0000\u0000\u0000\u0000\u0000\u0000\u0009".getBytes(StandardCharsets.ISO_8859_1))).chain().startsWith("Core Data (inline)"), "BlobDecoder inline");

		// 5b. Snappy (raw blocks as in Firefox LocalStorage, framed stream); vectors from libsnappy
		Map<String, String> snappy = new LinkedHashMap<>();
		snappy.put("firefox-ls-utf8.snappy", "1042dfd5ef4c227002983767c1a112778ec95df6b45094b8bf0cbe20c75af14d");
		snappy.put("firefox-ls-utf16.snappy", "d7b21363e0b1d16c53110b7b036c7b7546d1884be6158167b7f438fbd9ea3072");
		snappy.put("big.snappy", "615f4dca5200984d5ab1e252dddd6aeccb8924d9e376a9f457a835d16203f326");
		snappy.put("framed.sz", "1042dfd5ef4c227002983767c1a112778ec95df6b45094b8bf0cbe20c75af14d");
		java.security.MessageDigest sha = java.security.MessageDigest.getInstance("SHA-256");
		for (Map.Entry<String, String> m : snappy.entrySet()) {
			byte[] b = Files.readAllBytes(DATA.resolve(m.getKey()));
			check(Codecs.detect(b) == Codecs.Codec.SNAPPY, m.getKey() + ": detected " + Codecs.detect(b));
			Codecs.Unwrapped u = Codecs.unwrap(b);
			check(u.error() == null && u.chain().equals("Snappy"), m.getKey() + ": " + u.chain() + " " + u.error());
			check(hex.formatHex(sha.digest(u.data())).equals(m.getValue()), m.getKey() + ": wrong plaintext");
		}
		byte[] ls = Files.readAllBytes(DATA.resolve("firefox-ls-utf8.snappy"));
		check(BlobDecoder.decode(ls).chain().equals("Snappy → JSON"), "BlobDecoder Snappy: " + BlobDecoder.decode(ls).chain());
		check(BlobDecoder.text(Codecs.unwrap(Files.readAllBytes(DATA.resolve("firefox-ls-utf16.snappy"))).data()).startsWith("Zuletzt besucht"), "UTF-16LE text");
		Codecs.Unwrapped cut = Codecs.unwrap(Arrays.copyOf(Files.readAllBytes(DATA.resolve("framed.sz")), 2000));
		check(cut.error() != null && cut.data().length > 0, "truncated framed stream: " + cut.error());
		check(Codecs.detect(Arrays.copyOf(ls, ls.length - 1)) == null, "truncated raw Snappy block accepted");
		int snFp = 0;
		for (int n = 0; n < 1000000; n++) {
			byte[] b = new byte[8 + rnd.nextInt(300)];
			rnd.nextBytes(b);
			if (n % 2 == 0) // plausible header: declared length a bit above the input length
				b[0] = (byte) Math.min(127, b.length + rnd.nextInt(40));
			if (n % 4 == 1)
				for (int i = 1; i < b.length; i++) // ASCII text
					b[i] = (byte) (0x20 + rnd.nextInt(95));
			if (Codecs.detect(b) == Codecs.Codec.SNAPPY)
				snFp++;
		}
		System.out.println("random BLOBs taken for Snappy: " + snFp);
		check(snFp == 0, "random BLOBs taken for Snappy: " + snFp);
		for (String f : MEDIA.keySet())
			check(Codecs.detect(Files.readAllBytes(DATA.resolve(f))) != Codecs.Codec.SNAPPY, f + " taken for Snappy");
		for (String t : new String[] { "hello world, hello world", "{\"a\":1,\"b\":[1,2,3]}", "1234567890abcdef" })
			check(Codecs.detect(t.getBytes(StandardCharsets.UTF_8)) == null, "text taken for Snappy: " + t);

		// 5d. raw deflate holding an NSKeyedArchiver bplist (Core Data Z_MODELCACHE.Z_CONTENT);
		// synthetic model (Python plistlib + zlib, wbits -15): 3 entities whose relationships point
		// to each other (cycle) and a chain of 40 objects that each reference the next one twice
		byte[] mc = Files.readAllBytes(DATA.resolve("modelcache.deflate"));
		byte[] mcStored = Files.readAllBytes(DATA.resolve("modelcache-stored.deflate"));
		String mcSha = "58274a5dd17c7ee066372f564fecd9c3a320a254d104c27fcbbbd7e4f02f56dd";
		for (byte[] v : new byte[][] { mc, mcStored }) {
			check(Codecs.detect(v) == Codecs.Codec.DEFLATE, "raw deflate not detected");
			Codecs.Unwrapped u = Codecs.unwrap(v);
			check(u.error() == null && hex.formatHex(sha.digest(u.data())).equals(mcSha), "raw deflate: " + u.chain() + " " + u.error());
			long t0 = System.nanoTime();
			BlobDecoder.Result mr = BlobDecoder.decode(v);
			check((System.nanoTime() - t0) < 5_000_000_000L, "keyed archive with shared objects: too slow");
			check(mr.chain().equals("deflate → bplist (NSKeyedArchiver)"), "model cache chain: " + mr.chain());
			Map<?, ?> model = (Map<?, ?>) mr.value();
			check("NSManagedObjectModel".equals(model.get("$class")), "model cache root: " + model.get("$class"));
			List<?> ents = (List<?>) ((Map<?, ?>) model.get("NSEntities")).get("values");
			check(ents.size() == 3 && ents.stream().allMatch(e -> e instanceof Map<?, ?> em && em.containsKey("NSProperties")),
					"entities not expanded in the entity list: " + ents);
			String tree = String.valueOf(mr.value());
			check(tree.contains("→ #") && tree.contains("NSEntityDescription Contact"), "no reference to an entity: " + tree.substring(0, 200));
		}
		check(Codecs.detect(Arrays.copyOfRange(mc, 1, mc.length)) == null, "shifted deflate stream accepted");
		int dfFp = 0;
		for (int n = 0; n < 1000000; n++) {
			byte[] b = new byte[8 + rnd.nextInt(300)];
			rnd.nextBytes(b);
			if (Codecs.detect(b) == Codecs.Codec.DEFLATE)
				dfFp++;
		}
		System.out.println("random BLOBs taken for raw deflate: " + dfFp);
		check(dfFp == 0, "random BLOBs taken for raw deflate: " + dfFp);
		for (String f : MEDIA.keySet())
			check(Codecs.detect(Files.readAllBytes(DATA.resolve(f))) != Codecs.Codec.DEFLATE, f + " taken for raw deflate");

		// 5c. text preview: no random binary data shown as text
		int txFp = 0, txFp16 = 0;
		for (int n = 0; n < 1000000; n++) {
			byte[] b = new byte[8 + rnd.nextInt(n % 2 == 0 ? 8 : 64)];
			rnd.nextBytes(b);
			if (n % 3 == 0)
				for (int i = 1; i < b.length; i += 2)
					b[i] = 0; // UTF-16LE-like: every second byte zero
			BlobDecoder.PreviewText pt = BlobDecoder.previewText(b, 65536);
			if (pt != null && pt.utf16())
				txFp16++;
			else if (pt != null)
				txFp++;
		}
		System.out.println("random BLOBs (8-71 bytes) shown as text: UTF-8 " + txFp + ", UTF-16LE " + txFp16 + " of 1000000");
		check(txFp < 300 && txFp16 < 50, "too many random BLOBs shown as text: " + txFp + " / " + txFp16);
		byte[] longText = ("Lorem ipsum ä ö ü ß € ".repeat(5000)).getBytes(StandardCharsets.UTF_8);
		BlobDecoder.PreviewText lt = BlobDecoder.previewText(longText, 65536);
		check(lt != null && !lt.utf16() && lt.text().startsWith("Lorem ipsum"), "long UTF-8 text cut inside a character");
		byte[] long16 = ("Lorem ipsum dolor sit amet \uD83D\uDE00 ".repeat(3000)).getBytes(StandardCharsets.UTF_16LE);
		BlobDecoder.PreviewText l16 = BlobDecoder.previewText(long16, 65536);
		check(l16 != null && l16.utf16(), "long UTF-16LE text cut inside a surrogate pair");

		// 6. end to end: a Core Data-like store with external files, Chromium and DPAPI values
		Path dir = Files.createTempDirectory("fqlite-blobformats");
		Path db = dir.resolve("Store.sqlite");
		Path ext = dir.resolve(".Store_SUPPORT").resolve("_EXTERNAL_DATA");
		Files.createDirectories(ext);
		byte[] mp4 = Files.readAllBytes(DATA.resolve("sample.mp4"));
		Files.write(ext.resolve(UUID1), mp4);
		Map<String, byte[]> rows = new LinkedHashMap<>();
		rows.put("ext-found", ref(UUID1));
		rows.put("ext-missing", ref(UUID2));
		rows.put("inline-webp", inline(webp));
		rows.put("chromium-linux", hex.parseHex(LINUX_PW));
		rows.put("dpapi", dp);
		rows.put("opus", Files.readAllBytes(DATA.resolve("sample.opus")));
		rows.put("firefox-ls", Arrays.copyOf(ls, ls.length));
		rows.put("modelcache", mc);
		rows.put("text-utf8", "Thu Jul 02 2026 09:55:59 GMT+0200 (Mitteleuropäische Sommerzeit)".getBytes(StandardCharsets.UTF_8));
		rows.put("text-utf16", "Zuletzt besucht:\nStartseite".getBytes(StandardCharsets.UTF_16LE));
		rows.put("text-short", "X\0".getBytes(StandardCharsets.US_ASCII));
		rows.put("text-cjk16", "\u5f00\u5173\u72b6\u6001\u5f00\u5173".getBytes(StandardCharsets.UTF_16LE));
		try (Connection c = DriverManager.getConnection("jdbc:sqlite:" + db); Statement s = c.createStatement()) {
			s.execute("CREATE TABLE ZITEM(Z_PK INTEGER PRIMARY KEY, ZPAYLOAD BLOB, ZNOTE TEXT)");
			try (PreparedStatement p = c.prepareStatement("INSERT INTO ZITEM(ZPAYLOAD, ZNOTE) VALUES(?,?)")) {
				for (Map.Entry<String, byte[]> r : rows.entrySet()) {
					p.setBytes(1, r.getValue());
					p.setString(2, r.getKey());
					p.executeUpdate();
				}
			}
		}
		Map<String, String> expected = new LinkedHashMap<>();
		expected.put("ext-found", "[BLOB-0] Core Data external file " + UUID1 + " (found, " + mp4.length + " bytes, MP4)");
		expected.put("ext-missing", "[BLOB-0] Core Data external file " + UUID2 + " (not found: .Store_SUPPORT" + java.io.File.separator
				+ "_EXTERNAL_DATA" + java.io.File.separator + UUID2 + ")");
		expected.put("inline-webp", "[BLOB-0] ");
		expected.put("chromium-linux", "[BLOB-0] Chromium v10 (AES-128-CBC, Linux default key \"peanuts\") → \"geheim123\"");
		expected.put("dpapi", "[BLOB-0] " + h.summary());
		expected.put("opus", "[BLOB-0] ");
		String lsText = new String(Codecs.unwrap(ls).data(), StandardCharsets.UTF_8);
		expected.put("firefox-ls", "[BLOB-0] Snappy → " + lsText.substring(0, 200) + "…");
		expected.put("modelcache", "[BLOB-0] deflate → NSManagedObjectModel (Core Data model): 3 entities (Call, Contact, Handle)");
		expected.put("text-utf8", "[BLOB-0] Thu Jul 02 2026 09:55:59 GMT+0200 (Mitteleuropäische Sommerzeit)");
		expected.put("text-utf16", "[BLOB-0] (UTF-16LE) Zuletzt besucht: Startseite");
		expected.put("text-short", "[BLOB-0] ");
		expected.put("text-cjk16", "[BLOB-0] ");
		RecoveryResult r = FQLiteHeadless.analyze(db);
		List<RecoveredRecord> recs = r.getRecords("ZITEM");
		check(recs.size() == rows.size(), "records: " + recs.size() + " of " + rows.size());
		for (RecoveredRecord rec : recs) {
			String note = rec.getValues().get(2);
			String cell = rec.getValues().get(1);
			check(expected.containsKey(note) && expected.get(note).equals(cell), "cell " + note + ": '" + cell + "'");
			check(rows.containsKey(note) && Arrays.equals(rows.get(note), r.getBlob(rec, 1)), "raw BLOB bytes changed: " + note);
		}
		check(BlobInfo.describe(ref(UUID1), db.toString()).contains("found"), "BlobInfo external file");
		try (var w = Files.walk(dir)) {
			w.sorted(java.util.Comparator.reverseOrder()).forEach(p -> p.toFile().delete());
		}

		System.out.println(failures == 0 ? "BlobFormatsTest: all checks passed (" + MEDIA.size() + " media samples, " + snappy.size() + " Snappy vectors, 2 model caches)" : "BlobFormatsTest: " + failures + " failure(s)");
		System.exit(failures == 0 ? 0 : 1);
	}
}
