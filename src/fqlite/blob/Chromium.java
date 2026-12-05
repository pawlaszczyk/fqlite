package fqlite.blob;

import java.nio.ByteBuffer;
import java.nio.charset.CharacterCodingException;
import java.nio.charset.CodingErrorAction;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;

import javax.crypto.Cipher;
import javax.crypto.SecretKeyFactory;
import javax.crypto.spec.IvParameterSpec;
import javax.crypto.spec.PBEKeySpec;
import javax.crypto.spec.SecretKeySpec;

/**
 * Values encrypted by Chromium's OSCrypt (Chrome, Edge, Brave, Opera, Vivaldi, Electron apps):
 * {@code Login Data.password_value}, {@code Cookies.encrypted_value}, {@code Web Data} (credit
 * cards, tokens) ... The value starts with a version prefix:
 * <ul>
 * <li>{@code v10}/{@code v11} on macOS and Linux: AES-128-CBC, IV = 16 spaces, PKCS#7 padding,
 * key = PBKDF2-HMAC-SHA1(password, "saltysalt", iterations, 16). macOS: password from the
 * Keychain ("Chrome Safe Storage"), 1003 iterations. Linux: 1 iteration; {@code v10} uses the
 * fixed password "peanuts" (no key store available), {@code v11} the password from GNOME
 * Keyring/KWallet.</li>
 * <li>{@code v10} on Windows (Chrome 80+): AES-256-GCM, {@code "v10" + nonce(12) + ciphertext +
 * tag(16)}, key in "Local State" ({@code os_crypt.encrypted_key}, protected with DPAPI).</li>
 * <li>{@code v20} on Windows (Chrome 127+): same layout, app-bound key.</li>
 * </ul>
 * Linux {@code v10} values are decrypted directly (fixed key). Since cookie database version 24
 * (Chrome 130) the plaintext of a cookie starts with SHA-256 of the host; it is removed.
 */
public final class Chromium {

	private Chromium() {
	}

	private static final byte[] SALT = "saltysalt".getBytes(StandardCharsets.US_ASCII);
	private static final byte[] IV = "                ".getBytes(StandardCharsets.US_ASCII);

	/** result of {@link #analyze} */
	public record Info(String version, String scheme, String plaintext, String note) {

		public boolean decrypted() {
			return plaintext != null;
		}

		/** one line for the table cell and the tooltip */
		public String summary() {
			if (plaintext != null)
				return "Chromium " + version + " (" + scheme + ", " + note + ") → \"" + plaintext + "\"";
			return "Chromium " + version + " encrypted (" + scheme + (note.isEmpty() ? "" : ", " + note) + ")";
		}
	}

	/**
	 * True for {@code v10}/{@code v11}/{@code v20} followed by data that can be a ciphertext:
	 * CBC blocks or nonce + tag, and at least one non-text byte (no plain string "v10...").
	 */
	public static boolean isChromium(byte[] b) {
		if (b == null || b.length < 3 + 16 || b[0] != 'v')
			return false;
		boolean v = (b[1] == '1' && (b[2] == '0' || b[2] == '1')) || (b[1] == '2' && b[2] == '0');
		if (!v)
			return false;
		int n = b.length - 3;
		boolean cbc = n % 16 == 0 && b[1] == '1'; // v10/v11 on macOS/Linux
		boolean gcm = n >= 12 + 16 && b[2] == '0'; // v10/v20 on Windows
		if (!cbc && !gcm)
			return false;
		for (int i = 3; i < b.length; i++) {
			int c = b[i] & 0xFF;
			if (c < 0x20 || c > 0x7E)
				return true;
		}
		return false;
	}

	public static Info analyze(byte[] b) {
		if (!isChromium(b))
			return null;
		String ver = new String(b, 0, 3, StandardCharsets.US_ASCII);
		int n = b.length - 3;
		if (ver.equals("v20"))
			return new Info(ver, "AES-256-GCM", null, "Windows app-bound key, Chrome 127+");
		if (ver.equals("v10")) {
			String p = decryptCbc(b, "peanuts", 1);
			if (p != null)
				return new Info(ver, "AES-128-CBC", p, "Linux default key \"peanuts\"");
			boolean cbc = n % 16 == 0, gcm = n >= 12 + 16;
			if (cbc && !gcm)
				return new Info(ver, "AES-128-CBC", null, "macOS, key from Keychain \"Chrome Safe Storage\"");
			if (gcm && !cbc)
				return new Info(ver, "AES-256-GCM", null, "Windows, key in Local State");
			return new Info(ver, "AES-256-GCM or AES-128-CBC", null,
					"Windows: key in Local State, macOS: Keychain \"Chrome Safe Storage\"");
		}
		// v11: Linux, password from the key store
		return new Info(ver, "AES-128-CBC", null, "Linux, password from GNOME Keyring/KWallet");
	}

	/**
	 * Decrypts a {@code v10}/{@code v11} value (macOS/Linux scheme) with a password. Use 1003
	 * iterations with the macOS Keychain password, 1 iteration on Linux.
	 *
	 * @return the plaintext, or null if the password does not fit (bad padding / no text)
	 */
	public static String decryptCbc(byte[] b, String password, int iterations) {
		if (b == null || b.length < 3 + 16 || (b.length - 3) % 16 != 0)
			return null;
		try {
			SecretKeyFactory f = SecretKeyFactory.getInstance("PBKDF2WithHmacSHA1");
			byte[] key = f.generateSecret(new PBEKeySpec(password.toCharArray(), SALT, iterations, 128)).getEncoded();
			Cipher c = Cipher.getInstance("AES/CBC/PKCS5Padding");
			c.init(Cipher.DECRYPT_MODE, new SecretKeySpec(key, "AES"), new IvParameterSpec(IV));
			byte[] p = c.doFinal(b, 3, b.length - 3);
			String s = text(p);
			if (s == null && p.length >= 32)
				s = text(Arrays.copyOfRange(p, 32, p.length)); // cookie db v24+: SHA-256(host) first
			return s;
		} catch (javax.crypto.BadPaddingException | javax.crypto.IllegalBlockSizeException e) {
			return null;
		} catch (java.security.GeneralSecurityException e) {
			return null;
		}
	}

	/** UTF-8 text without control characters (tab, CR, LF allowed), otherwise null */
	static String text(byte[] p) {
		String s;
		try {
			s = StandardCharsets.UTF_8.newDecoder().onMalformedInput(CodingErrorAction.REPORT)
					.onUnmappableCharacter(CodingErrorAction.REPORT).decode(ByteBuffer.wrap(p)).toString();
		} catch (CharacterCodingException e) {
			return null;
		}
		for (int i = 0; i < s.length(); i++) {
			char c = s.charAt(i);
			if ((c < 0x20 && c != '\t' && c != '\r' && c != '\n') || c == 0x7F)
				return null;
		}
		return s;
	}
}
