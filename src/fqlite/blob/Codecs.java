package fqlite.blob;

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.util.ArrayList;
import java.util.List;
import java.util.zip.DataFormatException;
import java.util.zip.GZIPInputStream;
import java.util.zip.Inflater;

import fqlite.base.Limits;

/**
 * Recognises compressed BLOB content by its signature and removes the compression - also
 * several nested layers (e.g. gzip inside zstd). Supported: gzip, zlib, zstd, LZ4 (frame,
 * legacy frame, Apple "bv41"), LZFSE/LZVN (Apple "bvx*"), Snappy (raw and framed) and raw
 * deflate (no header, e.g. Core Data {@code Z_MODELCACHE.Z_CONTENT}) when it holds a binary plist.
 */
public final class Codecs {

	private Codecs() {
	}

	public enum Codec {
		GZIP("gzip"), ZLIB("zlib"), ZSTD("zstd"), LZ4("LZ4"), LZ4_APPLE("LZ4 (Apple)"), LZFSE("LZFSE/LZVN"), SNAPPY("Snappy"), DEFLATE("deflate");

		public final String label;

		Codec(String label) {
			this.label = label;
		}
	}

	/** result of {@link #unwrap}: the layers removed (outermost first) and the content */
	public record Unwrapped(List<Codec> layers, byte[] data, String error) {
		public boolean compressed() {
			return !layers.isEmpty();
		}

		/** e.g. "zstd → gzip" */
		public String chain() {
			StringBuilder sb = new StringBuilder();
			for (Codec c : layers) {
				if (sb.length() > 0)
					sb.append(" → ");
				sb.append(c.label);
			}
			return sb.toString();
		}
	}

	/** the codec whose signature the data starts with, or null */
	public static Codec detect(byte[] d) {
		if (d == null || d.length < 4)
			return null;
		int b0 = d[0] & 0xFF, b1 = d[1] & 0xFF;
		if (b0 == 0x1F && b1 == 0x8B && (d[2] & 0xFF) == 8)
			return Codec.GZIP;
		if (Zstd.isZstd(d))
			return Codec.ZSTD;
		if (Lz4.isFrame(d) || Lz4.isLegacy(d))
			return Codec.LZ4;
		if (Lz4.isApple(d))
			return Codec.LZ4_APPLE;
		if (Lzfse.isLzfse(d) && d[3] != '$')
			return Codec.LZFSE;
		if (Snappy.isFramed(d))
			return Codec.SNAPPY;
		// raw Snappy has no signature: only a complete, consistent block counts;
		// checked before the weak zlib header (Firefox LocalStorage)
		if (Snappy.isRaw(d))
			return Codec.SNAPPY;
		// raw deflate has no header at all: only taken if the start inflates to a binary plist
		if (isDeflatedBPlist(d))
			return Codec.DEFLATE;
		// zlib: CM = 8 (deflate), window <= 32K, no preset dictionary, header checksum
		if ((b0 & 0x0F) == 8 && (b0 >>> 4) <= 7 && (b1 & 0x20) == 0 && ((b0 << 8) | b1) % 31 == 0)
			return Codec.ZLIB;
		return null;
	}

	public static byte[] decompress(Codec c, byte[] d, long limit) {
		return switch (c) {
		case GZIP -> stream(new GzipSafe(d), limit);
		case ZLIB -> inflate(d, limit, false);
		case DEFLATE -> inflate(d, limit, true);
		case ZSTD -> Zstd.decompress(d, limit);
		case LZ4 -> Lz4.frame(d, limit);
		case LZ4_APPLE -> Lz4.apple(d, limit);
		case LZFSE -> Lzfse.decompress(d, limit);
		case SNAPPY -> Snappy.decompress(d, limit);
		};
	}

	/** removes all compression layers (at most {@link Limits#BLOB_DECODE_DEPTH}) */
	public static Unwrapped unwrap(byte[] data) {
		List<Codec> layers = new ArrayList<>();
		byte[] cur = data;
		String error = null;
		for (int depth = 0; depth < Limits.BLOB_DECODE_DEPTH; depth++) {
			Codec c = detect(cur);
			if (c == null)
				break;
			try {
				byte[] next = decompress(c, cur, Limits.blobMaxBytes());
				if (next.length == 0 && c == Codec.ZLIB)
					break;
				layers.add(c);
				cur = next;
			} catch (RuntimeException e) {
				byte[] part = e instanceof DecodeException de ? de.partial : null;
				if (c == Codec.ZLIB && part != null && part.length < 32)
					part = null; // probably no zlib stream at all
				// a zlib header is a weak signature: only report errors for the strong ones
				if (c != Codec.ZLIB || (part != null && part.length > 0))
					error = c.label + ": " + e.getMessage();
				if (part != null && part.length > 0) { // damaged or truncated: keep what was decoded
					layers.add(c);
					cur = part;
					error += " - " + part.length + " bytes decoded before the error";
				}
				break;
			}
		}
		return new Unwrapped(layers, cur, error);
	}

	private static final byte[] BPLIST = { 'b', 'p', 'l', 'i', 's', 't' };

	/**
	 * Raw deflate stream (RFC 1951, no zlib/gzip header) whose first bytes inflate to
	 * {@code bplist}. Apple writes Core Data model caches this way. Without a signature of its
	 * own, raw deflate is only accepted with this 6-byte check of the decompressed data.
	 */
	static boolean isDeflatedBPlist(byte[] d) {
		if (d == null || d.length < 8)
			return false;
		int btype = (d[0] >>> 1) & 3;
		if (btype == 3) // reserved block type
			return false;
		if (btype == 0) { // stored block: LEN, NLEN, then the data itself
			int len = (d[1] & 0xFF) | (d[2] & 0xFF) << 8, nlen = (d[3] & 0xFF) | (d[4] & 0xFF) << 8;
			if ((len ^ 0xFFFF) != nlen || d.length < 5 + BPLIST.length)
				return false;
			for (int i = 0; i < BPLIST.length; i++)
				if (d[5 + i] != BPLIST[i])
					return false;
			return true;
		}
		Inflater inf = new Inflater(true);
		try {
			inf.setInput(d, 0, Math.min(d.length, 4096));
			byte[] head = new byte[BPLIST.length];
			int n = 0;
			while (n < head.length) {
				int k = inf.inflate(head, n, head.length - n);
				if (k == 0)
					return false;
				n += k;
			}
			for (int i = 0; i < BPLIST.length; i++)
				if (head[i] != BPLIST[i])
					return false;
			return true;
		} catch (DataFormatException e) {
			return false;
		} finally {
			inf.end();
		}
	}

	private static byte[] inflate(byte[] d, long limit, boolean raw) {
		String name = raw ? "deflate" : "zlib";
		Inflater inf = new Inflater(raw);
		ByteSink out = new ByteSink(d.length * 4, limit);
		try {
			inf.setInput(d);
			byte[] buf = new byte[65536];
			boolean dummy = false;
			while (!inf.finished()) {
				int n = inf.inflate(buf);
				if (n == 0) {
					// raw ("nowrap") mode may need one extra byte to finish (see Inflater)
					if (raw && inf.needsInput() && !dummy) {
						inf.setInput(new byte[1]);
						dummy = true;
						continue;
					}
					if (inf.needsInput() || inf.needsDictionary())
						throw new DecodeException(name + ": truncated or needs a dictionary", out.toArray());
				}
				out.put(buf, 0, n);
			}
			return out.toArray();
		} catch (DataFormatException e) {
			throw new DecodeException(name + ": " + e.getMessage(), out.toArray());
		} finally {
			inf.end();
		}
	}

	private static byte[] stream(InputStream in, long limit) {
		ByteSink out = new ByteSink(65536, limit);
		byte[] buf = new byte[65536];
		try (in) {
			int n;
			while ((n = in.read(buf)) > 0)
				out.put(buf, 0, n);
		} catch (IOException e) {
			if (out.size == 0)
				throw new DecodeException(e.getMessage());
			// truncated member: keep what was decoded
		}
		return out.toArray();
	}

	/** gzip stream that wraps the IOException of the constructor */
	private static final class GzipSafe extends InputStream {
		private final InputStream in;

		GzipSafe(byte[] d) {
			try {
				in = new GZIPInputStream(new ByteArrayInputStream(d), 65536);
			} catch (IOException e) {
				throw new DecodeException("gzip: " + e.getMessage());
			}
		}

		@Override
		public int read() throws IOException {
			return in.read();
		}

		@Override
		public int read(byte[] b, int off, int len) throws IOException {
			return in.read(b, off, len);
		}

		@Override
		public void close() throws IOException {
			in.close();
		}
	}
}
