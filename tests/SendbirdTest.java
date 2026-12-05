import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.Statement;
import java.util.Arrays;
import java.util.Base64;
import java.util.HexFormat;
import java.util.List;
import java.util.Random;

import fqlite.blob.BlobDecoder;
import fqlite.blob.DecodeException;
import fqlite.blob.Sendbird;
import fqlite.headless.FQLiteHeadless;
import fqlite.headless.RecoveredRecord;
import fqlite.headless.RecoveryResult;
import fqlite.util.BinaryFormatDetector;

/**
 * Checks the decoder for serialized Sendbird objects (Base64 JSON, every byte XORed with the low
 * byte of its position) and its use in the recovery engine. No GUI. Run with ./gradlew sendbirdTest.
 * <p>
 * The reference vector was produced independently of {@link Sendbird#encode} (Python: MIME
 * Base64 with CR LF line breaks, then position-XOR), with a synthetic message object in the
 * layout of the Sendbird Chat SDK. It is longer than 256 bytes, so the XOR key wraps around.
 */
public class SendbirdTest {

	static final String REF_HEX = "657848775E5D487D515E6E67543F6264597B7D235A6F536F545A502B79455C73694B4D4A707070737A50635865401F4353027C5B6E07635E77507072656A464C2238001B1E123E7701040520414739783215241010223862311813322B34076C2A0D3B3B36093C2151010E28255B233B29433D371F443B1D134A372F3D4D333CF7E8DBB1ECEDE4EABDE5E8CDB5BCEDE2E7F8DDFADEEFCCC0ADF29791C5F0F2E6FAE79BCDC7C89F96CBEF93C1CDEAE8DAD2DCE4C0ECCFF0D1DCFEECC1D8FEF7CC89AC8CAC9D92F3B2929EB2ADA885A2B88A829BE59DB8B2AEBAEA8CAC95B4A9B6B9D2B49980A2DF93E5E3B2D8BED88DA8A598BD9ABD9CBAB4B2C899C9AA84B79570364B6D527F5C5F426F6B5C5D6441665A204A2152667740567553726B747C724C4B4311114D44707D406542666F4C685C5B68607D463B3D715778425E0F644F22061425201D0C340123252205243926320604630D02043F3C1E1F3213332A660632150A0708300F315A381B0E5F5B15391B02112C26011E1B4B2C0E263A120ADAB0BBF9898FE2C0CEB9EED3C1E4C1E5DDE2DBFEC2ECF5FAA1E0C2A9D2EBC4D8F5C8EDC9E69C";

	static final String REF_JSON = "{\"message_id\":4711,\"type\":\"MESG\",\"message\":\"Hallo Welt äöü 😀\","
			+ "\"created_at\":1668952971040,\"channel_url\":\"sendbird_group_channel_1_test\",\"channel_type\":\"group\","
			+ "\"custom_type\":\"\",\"user\":{\"user_id\":\"u_alice\",\"nickname\":\"Alice\",\"profile_url\":\"\",\"metadata\":{}},"
			+ "\"reactions\":[],\"sending_status\":3,\"error_code\":0}";

	static final String[] JSON = { REF_JSON, "{}", "[]", "[1,2,3]", "{\"channel_url\":\"sendbird_group_channel_x\",\"is_super\":false}",
			"{\"text\":\"" + "x".repeat(3000) + "\"}" };

	static int failures = 0;

	static void check(boolean ok, String what) {
		if (!ok) {
			failures++;
			System.out.println("FAIL: " + what);
		}
	}

	public static void main(String[] args) throws Exception {
		byte[] ref = HexFormat.of().parseHex(REF_HEX);

		// 1. reference vector (real layout: CR LF line breaks, XOR key wraps after 256 bytes)
		check(Sendbird.isSendbird(ref), "reference vector not recognised");
		check(REF_JSON.equals(Sendbird.decode(ref)), "reference vector decoded wrongly: " + Sendbird.tryJson(ref));
		check(Arrays.equals(ref, Sendbird.encode(REF_JSON)), "encode() does not reproduce the reference vector");
		check(BinaryFormatDetector.detect(ref) == BinaryFormatDetector.BinaryFormat.SENDBIRD, "BinaryFormatDetector: " + BinaryFormatDetector.detect(ref));
		BlobDecoder.Result br = BlobDecoder.decode(ref);
		check("Sendbird".equals(br.chain()) && br.structured(), "BlobDecoder chain: " + br.chain());

		// 2. round trip
		for (String j : JSON)
			check(j.equals(Sendbird.tryJson(Sendbird.encode(j))), "round trip: " + j.substring(0, Math.min(40, j.length())));

		// 3. no false positives
		byte[] plainB64 = Base64.getMimeEncoder().encode(REF_JSON.getBytes(StandardCharsets.UTF_8));
		check(!Sendbird.isSendbird(plainB64), "plain Base64 JSON (without XOR) taken for Sendbird");
		check(!Sendbird.isSendbird(REF_JSON.getBytes(StandardCharsets.UTF_8)), "plain JSON taken for Sendbird");
		check(!Sendbird.isSendbird(Sendbird.encode("hello world, no JSON")), "non-JSON content taken for Sendbird");
		check(!Sendbird.isSendbird(Sendbird.encode("{\"a\":")), "broken JSON taken for Sendbird");
		check(!Sendbird.isSendbird(HexFormat.of().parseHex("0C")), "JSONB {} taken for Sendbird");
		check(!Sendbird.isSendbird(null) && Sendbird.tryJson(new byte[0]) == null, "null/empty input");
		byte[] damaged = ref.clone();
		damaged[100] ^= 0x40;
		check(!Sendbird.isSendbird(damaged), "damaged vector taken for Sendbird");
		try {
			Sendbird.decode(new byte[] { 1, 2, 3, 4 });
			check(false, "decode() of garbage did not throw");
		} catch (DecodeException e) {
			// expected
		}
		Random rnd = new Random(42);
		int fp = 0;
		for (int n = 0; n < 200000; n++) {
			byte[] b = new byte[4 + rnd.nextInt(60)];
			rnd.nextBytes(b);
			if (rnd.nextBoolean())
				b[0] = (byte) (rnd.nextBoolean() ? 'e' : 'W');
			if (Sendbird.isSendbird(b))
				fp++;
		}
		System.out.println("random BLOBs taken for Sendbird: " + fp + " of 200000");
		check(fp == 0, "random BLOBs taken for Sendbird: " + fp);

		// 4. end to end: Sendbird BLOBs in a database recovered by FQLite
		Path dir = Files.createTempDirectory("fqlite-sendbird");
		Path db = dir.resolve("sendbird.db");
		try (Connection c = DriverManager.getConnection("jdbc:sqlite:" + db); Statement s = c.createStatement()) {
			s.execute("CREATE TABLE ChatMessage(uniqueID INTEGER PRIMARY KEY, serializedSendbirdMessage BLOB, note TEXT)");
			try (PreparedStatement p = c.prepareStatement("INSERT INTO ChatMessage VALUES(?,?,?)")) {
				for (int i = 0; i < JSON.length; i++) {
					p.setLong(1, i + 1);
					p.setBytes(2, i == 0 ? ref : Sendbird.encode(JSON[i]));
					p.setString(3, String.valueOf(i));
					p.executeUpdate();
				}
				p.setLong(1, JSON.length + 1);
				p.setBytes(2, plainB64);
				p.setString(3, "plain");
				p.executeUpdate();
			}
		}
		RecoveryResult r = FQLiteHeadless.analyze(db);
		List<RecoveredRecord> recs = r.getRecords("ChatMessage");
		check(recs.size() == JSON.length + 1, "records: " + recs.size() + " of " + (JSON.length + 1));
		for (RecoveredRecord rec : recs) {
			String note = rec.getValues().get(2);
			String cell = rec.getValues().get(1);
			String json = r.getJson(rec, 1);
			if ("plain".equals(note)) {
				check(json == null, "getJson of plain Base64: " + json);
				check(!cell.contains("Sendbird"), "cell of plain Base64: " + cell);
				continue;
			}
			int i = Integer.parseInt(note);
			check(JSON[i].equals(json), "getJson row " + i + ": " + json);
			String preview = JSON[i].length() > 200 ? JSON[i].substring(0, 200) + "…" : JSON[i];
			check(cell.equals("[BLOB-0] Sendbird " + preview), "cell row " + i + ": " + cell);
			byte[] expected = i == 0 ? ref : Sendbird.encode(JSON[i]);
			check(Arrays.equals(expected, r.getBlob(rec, 1)), "raw BLOB bytes changed, row " + i);
		}
		Files.deleteIfExists(db);
		Files.deleteIfExists(dir);

		System.out.println(failures == 0 ? "SendbirdTest: all checks passed" : "SendbirdTest: " + failures + " failure(s)");
		System.exit(failures == 0 ? 0 : 1);
	}
}
