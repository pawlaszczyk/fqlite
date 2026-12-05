package fqlite.util;

import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.Set;

import fqlite.blob.Chromium;
import fqlite.blob.CoreData;
import fqlite.blob.Dpapi;

/**
 * This detector checks for common header signatures (magic bytes) within
 * a given byte-array.
 *
 * @author pawel
 */
public class BinaryFormatDetector {

    public enum BinaryFormat {
        PNG, GIF, BMP, JPEG, TIFF, HEIC, PDF, PLIST, GZIP, AVRO, JSONB, SENDBIRD,
        // pictures, video, audio
        WEBP, AVIF, MP4, M4A, MOV, THREEGP, AVI, MKV, WEBM, WAV, OGG, OPUS, AMR, MP3, FLAC, CAF,
        // encrypted values, references
        CHROMIUM, DPAPI, COREDATA_EXT,
        BIN
    }

    /** bytes of the value read for signature checks */
    private static final int HEAD = 4096;

    /**
     * Detects the binary format using Magic Bytes from start of an array (header matching).
     * A Core Data inline value (marker byte 0x01 in front) is reported as the format of its
     * content, see {@link CoreData}.
     * @param data the Byte-Array to check
     * @return the detected {@link BinaryFormat}, or BIN as fallback
     */
    public static BinaryFormat detect(byte[] data) {
        if (data == null || data.length < 2) {
            return BinaryFormat.BIN;
        }

        // Core Data: 0x02 + UUID = value stored in an external file
        if (CoreData.isExternalRef(data)) {
            return BinaryFormat.COREDATA_EXT;
        }
        // Core Data: 0x01 + value with a strong signature = inline value
        if (data[0] == CoreData.INLINE && data.length >= 5) {
            BinaryFormat inner = detectSignature(Arrays.copyOfRange(data, 1, Math.min(data.length, 1 + HEAD)));
            if (isStrong(inner)) {
                return inner;
            }
        }

        BinaryFormat f = detectSignature(data.length <= HEAD ? data : Arrays.copyOf(data, HEAD));
        if (f != BinaryFormat.BIN) {
            return f;
        }

        // Chromium OSCrypt value: "v10"/"v11"/"v20" + ciphertext (length checked on the whole value)
        if (Chromium.isChromium(data)) {
            return BinaryFormat.CHROMIUM;
        }

        // serialized Sendbird object (Base64 JSON, bytes XORed with their position): no magic
        // number - only accepted if the whole BLOB decodes to valid JSON
        if (fqlite.blob.Sendbird.isSendbird(data)) {
            return BinaryFormat.SENDBIRD;
        }

        // SQLite JSONB (3.45.0+): no magic number - only accepted if the whole BLOB is a
        // structurally valid JSONB array or object (checked last, after all signatures)
        if (fqlite.blob.Jsonb.isJsonb(data)) {
            return BinaryFormat.JSONB;
        }

        return BinaryFormat.BIN;
    }

    /** formats with a signature strong enough to be trusted behind a Core Data inline marker */
    public static boolean isStrong(BinaryFormat f) {
        return switch (f) {
            case BIN, BMP, COREDATA_EXT, CHROMIUM -> false;
            default -> true;
        };
    }

    /**
     * Signature checks only (magic bytes at the start of {@code data}); no checks that need
     * the whole value (Chromium, Sendbird, JSONB) and no Core Data handling.
     */
    public static BinaryFormat detectSignature(byte[] data) {
        if (data == null || data.length < 2) {
            return BinaryFormat.BIN;
        }

        // PNG: 89 50 4E 47 0D 0A 1A 0A
        if (data.length >= 8 && matchesAt(data, 0,
                (byte) 0x89, (byte) 0x50, (byte) 0x4E, (byte) 0x47,
                (byte) 0x0D, (byte) 0x0A, (byte) 0x1A, (byte) 0x0A)) {
            return BinaryFormat.PNG;
        }

        // GIF: "GIF8" (GIF87a oder GIF89a)
        if (data.length >= 4 && matchesAt(data, 0,
                (byte) 0x47, (byte) 0x49, (byte) 0x46, (byte) 0x38)) {
            return BinaryFormat.GIF;
        }

        // BMP: "BM"
        if (matchesAt(data, 0,
                (byte) 0x42, (byte) 0x4D)) {
            return BinaryFormat.BMP;
        }

        // JPEG: FF D8 FF
        if (data.length >= 3 && matchesAt(data, 0,
                (byte) 0xFF, (byte) 0xD8, (byte) 0xFF)) {
            return BinaryFormat.JPEG;
        }

        // TIFF Little-Endian (II): 49 49 2A 00
        if (data.length >= 4 && matchesAt(data, 0,
                (byte) 0x49, (byte) 0x49, (byte) 0x2A, (byte) 0x00)) {
            return BinaryFormat.TIFF;
        }

        // TIFF Big-Endian (MM): 4D 4D 00 2A
        if (data.length >= 4 && matchesAt(data, 0,
                (byte) 0x4D, (byte) 0x4D, (byte) 0x00, (byte) 0x2A)) {
            return BinaryFormat.TIFF;
        }

        // ISO Base Media File Format: box size + "ftyp" + major brand (HEIC, AVIF, MP4, MOV, 3GP, M4A)
        if (data.length >= 12 && matchesAt(data, 4, ascii("ftyp"))) {
            BinaryFormat f = ftyp(new String(data, 8, 4, StandardCharsets.ISO_8859_1));
            if (f != null) {
                return f;
            }
        }
        // old QuickTime files without ftyp box
        if (data.length >= 8 && (matchesAt(data, 4, ascii("moov")) || matchesAt(data, 4, ascii("wide")))
                && be32(data, 0) >= 8) {
            return BinaryFormat.MOV;
        }

        // RIFF container: WebP, WAV, AVI
        if (data.length >= 12 && matchesAt(data, 0, ascii("RIFF"))) {
            if (matchesAt(data, 8, ascii("WEBP"))) return BinaryFormat.WEBP;
            if (matchesAt(data, 8, ascii("WAVE"))) return BinaryFormat.WAV;
            if (matchesAt(data, 8, ascii("AVI "))) return BinaryFormat.AVI;
        }

        // PDF: "%PDF"
        if (data.length >= 4 && matchesAt(data, 0,
                (byte) 0x25, (byte) 0x50, (byte) 0x44, (byte) 0x46)) {
            return BinaryFormat.PDF;
        }

        // Binary plist: "bplist"
        if (data.length >= 6 && matchesAt(data, 0,
                (byte) 0x62, (byte) 0x70, (byte) 0x6C, (byte) 0x69,
                (byte) 0x73, (byte) 0x74)) {
            return BinaryFormat.PLIST;
        }

        // GZIP: 1F 8B
        if (data.length >= 2 && matchesAt(data, 0,
                (byte) 0x1F, (byte) 0x8B)) {
            return BinaryFormat.GZIP;
        }

        // Apache Avro: "Obj\x01"
        if (data.length >= 4 && matchesAt(data, 0,
                (byte) 0x4F, (byte) 0x62, (byte) 0x6A, (byte) 0x01)) {
            return BinaryFormat.AVRO;
        }

        // Ogg: "OggS" + version 0; Opus if the first packet is "OpusHead"
        if (data.length >= 27 && matchesAt(data, 0, ascii("OggS")) && data[4] == 0) {
            return data.length >= 36 && matchesAt(data, 28, ascii("OpusHead")) ? BinaryFormat.OPUS : BinaryFormat.OGG;
        }

        // AMR / AMR-WB (voice messages): "#!AMR\n", "#!AMR-WB\n"
        if (matchesAt(data, 0, ascii("#!AMR\n")) || matchesAt(data, 0, ascii("#!AMR-WB\n"))) {
            return BinaryFormat.AMR;
        }

        // FLAC: "fLaC"
        if (matchesAt(data, 0, ascii("fLaC"))) {
            return BinaryFormat.FLAC;
        }

        // Apple Core Audio Format (iMessage audio messages): "caff" + version 1
        if (data.length >= 8 && matchesAt(data, 0, ascii("caff")) && data[4] == 0 && data[5] == 1) {
            return BinaryFormat.CAF;
        }

        // EBML (Matroska/WebM): 1A 45 DF A3, DocType decides
        if (data.length >= 4 && matchesAt(data, 0, (byte) 0x1A, (byte) 0x45, (byte) 0xDF, (byte) 0xA3)) {
            return indexOf(data, ascii("webm"), 64) >= 0 ? BinaryFormat.WEBM : BinaryFormat.MKV;
        }

        // MP3: ID3v2 tag, or two consecutive valid MPEG audio frames (Layer III)
        if (data.length >= 10 && matchesAt(data, 0, ascii("ID3")) && data[3] >= 2 && data[3] <= 4 && (data[4] & 0xFF) != 0xFF) {
            return BinaryFormat.MP3;
        }
        if (isMpegAudio(data)) {
            return BinaryFormat.MP3;
        }

        // Windows DPAPI blob: version 1 + provider GUID
        if (Dpapi.isDpapi(data)) {
            return BinaryFormat.DPAPI;
        }

        return BinaryFormat.BIN;
    }

    private static final Set<String> HEIF = Set.of("heic", "heix", "heim", "heis", "hevc", "hevx", "hevm", "hevs", "mif1", "msf1");
    private static final Set<String> MP4 = Set.of("isom", "iso2", "iso3", "iso4", "iso5", "iso6", "iso7", "iso8", "iso9",
            "mp41", "mp42", "mp71", "avc1", "dash", "M4V ", "M4VH", "M4VP", "MSNV", "f4v ", "NDAS", "NDSC", "mmp4", "XAVC", "MP4 ");
    private static final Set<String> M4A = Set.of("M4A ", "M4B ", "M4P ", "F4A ", "F4B ");

    /** format of an ISO-BMFF file by its major brand, null for an unknown brand */
    private static BinaryFormat ftyp(String brand) {
        if (HEIF.contains(brand)) return BinaryFormat.HEIC;
        if (brand.equals("avif") || brand.equals("avis")) return BinaryFormat.AVIF;
        if (brand.equals("qt  ")) return BinaryFormat.MOV;
        if (brand.startsWith("3g")) return BinaryFormat.THREEGP;
        if (M4A.contains(brand)) return BinaryFormat.M4A;
        if (MP4.contains(brand)) return BinaryFormat.MP4;
        return null;
    }

    private static final int[] BR_V1_L3 = { 0, 32, 40, 48, 56, 64, 80, 96, 112, 128, 160, 192, 224, 256, 320 };
    private static final int[] BR_V2_L3 = { 0, 8, 16, 24, 32, 40, 48, 56, 64, 80, 96, 112, 128, 144, 160 };
    private static final int[][] SR = { { 11025, 12000, 8000 }, null, { 22050, 24000, 16000 }, { 44100, 48000, 32000 } };

    /** length of the MPEG audio Layer III frame at {@code p}, or -1 */
    private static int mpegFrame(byte[] d, int p) {
        if (p + 4 > d.length || (d[p] & 0xFF) != 0xFF || (d[p + 1] & 0xE0) != 0xE0)
            return -1;
        int ver = (d[p + 1] >> 3) & 3, layer = (d[p + 1] >> 1) & 3;
        int bri = (d[p + 2] >> 4) & 0xF, sri = (d[p + 2] >> 2) & 3, pad = (d[p + 2] >> 1) & 1;
        if (ver == 1 || layer != 1 || bri == 0 || bri == 15 || sri == 3)
            return -1;
        int sr = SR[ver][sri];
        return ver == 3 ? 144000 * BR_V1_L3[bri] / sr + pad : 72000 * BR_V2_L3[bri] / sr + pad;
    }

    private static boolean isMpegAudio(byte[] d) {
        int n = mpegFrame(d, 0);
        if (n < 24)
            return false;
        int m = mpegFrame(d, n);
        return m > 0 && ((d[1] ^ d[n + 1]) & 0x1E) == 0 && ((d[2] ^ d[n + 2]) & 0x0C) == 0;
    }

    /** emoji appended to the table cell of a recognised BLOB, or null */
    public static String icon(BinaryFormat f) {
        return switch (f) {
            case PNG, GIF, BMP, JPEG, TIFF, HEIC, WEBP, AVIF -> "🖼️"; // picture
            case PDF -> "📖"; // book
            case MP4, MOV, THREEGP, AVI, MKV, WEBM -> "🎬"; // clapper board
            case M4A, WAV, OGG, OPUS, AMR, MP3, FLAC, CAF -> "🔊"; // speaker
            case CHROMIUM, DPAPI -> "🔒"; // lock
            case COREDATA_EXT -> "🔗"; // link
            default -> null;
        };
    }

    /** badge text for the formats added in 5.41 (media, encrypted values, references), or null */
    public static String label(BinaryFormat f) {
        return switch (f) {
            case WEBP -> "WEBP (.webp)";
            case AVIF -> "AVIF (.avif)";
            case MP4 -> "MP4 (.mp4)";
            case M4A -> "M4A (.m4a)";
            case MOV -> "QUICKTIME (.mov)";
            case THREEGP -> "3GP (.3gp)";
            case AVI -> "AVI (.avi)";
            case MKV -> "MATROSKA (.mkv)";
            case WEBM -> "WEBM (.webm)";
            case WAV -> "WAV (.wav)";
            case OGG -> "OGG (.ogg)";
            case OPUS -> "OPUS (.opus)";
            case AMR -> "AMR (.amr)";
            case MP3 -> "MP3 (.mp3)";
            case FLAC -> "FLAC (.flac)";
            case CAF -> "CAF (.caf)";
            case CHROMIUM -> "CHROMIUM ENCRYPTED";
            case DPAPI -> "DPAPI BLOB";
            case COREDATA_EXT -> "CORE DATA EXTERNAL";
            case JSONB -> "JSONB";
            case SENDBIRD -> "SENDBIRD \u2192 JSON";
            default -> null;
        };
    }

    /** pictures, video and audio that are opened with the viewer of the operating system */
    public static boolean isMedia(BinaryFormat f) {
        return icon(f) != null && f != BinaryFormat.PDF && f != BinaryFormat.CHROMIUM
                && f != BinaryFormat.DPAPI && f != BinaryFormat.COREDATA_EXT;
    }

    private static byte[] ascii(String s) {
        return s.getBytes(StandardCharsets.ISO_8859_1);
    }

    private static long be32(byte[] d, int p) {
        return ((d[p] & 0xFFL) << 24) | ((d[p + 1] & 0xFFL) << 16) | ((d[p + 2] & 0xFFL) << 8) | (d[p + 3] & 0xFFL);
    }

    private static int indexOf(byte[] d, byte[] what, int limit) {
        int end = Math.min(d.length, limit) - what.length;
        for (int i = 0; i <= end; i++)
            if (matchesAt(d, i, what))
                return i;
        return -1;
    }

    /**
     *  Checks, whether the {@code offset} within an array holds the magic number bytes.
     */
    private static boolean matchesAt(byte[] data, int offset, byte... magic) {
        if (data.length < offset + magic.length) {
            return false;
        }
        for (int i = 0; i < magic.length; i++) {
            if (data[offset + i] != magic[i]) {
                return false;
            }
        }
        return true;
    }
}
