package fqlite.blob;

/**
 * Snappy decoder: the raw block format and the framing format (stream identifier
 * {@code FF 06 00 00 "sNaPpY"}). Raw Snappy is used e.g. by Firefox for LocalStorage values
 * ({@code storage/default/<origin>/ls/data.sqlite}, column {@code value} with
 * {@code compression_type = 1}) and by Chromium/LevelDB-based stores.
 * <p>
 * A raw block has no magic number: it starts with the uncompressed length (varint) followed by
 * literal and copy elements. {@link #isRaw} accepts a value only if the whole input parses, every
 * copy refers to data already produced, the produced size equals the declared length exactly and
 * the data actually got smaller (compressors store incompressible data uncompressed). CRCs of the
 * framing format are not verified.
 */
public final class Snappy {

	private Snappy() {
	}

	/** smallest raw block considered (shorter values are hardly ever compressed) */
	static final int MIN_RAW = 8;

	private static final byte[] STREAM_ID = { (byte) 0xFF, 6, 0, 0, 's', 'N', 'a', 'P', 'p', 'Y' };

	static boolean isFramed(byte[] d) {
		if (d.length < STREAM_ID.length + 4)
			return false;
		for (int i = 0; i < STREAM_ID.length; i++)
			if (d[i] != STREAM_ID[i])
				return false;
		return true;
	}

	/** validating pass over a raw block without producing output (see class comment) */
	static boolean isRaw(byte[] d) {
		if (d == null || d.length < MIN_RAW)
			return false;
		long[] hdr = varint(d, 0, d.length);
		if (hdr == null)
			return false;
		long expected = hdr[0];
		if (expected < d.length || expected > Integer.MAX_VALUE - 16)
			return false;
		int ip = (int) hdr[1];
		long produced = 0;
		boolean copy = false;
		while (ip < d.length) {
			int tag = d[ip++] & 0xFF;
			int len;
			long dist;
			switch (tag & 3) {
			case 0 -> {
				len = tag >>> 2;
				if (len >= 60) {
					int n = len - 59;
					if (ip + n > d.length)
						return false;
					len = 0;
					for (int i = 0; i < n; i++)
						len |= (d[ip + i] & 0xFF) << (8 * i);
					ip += n;
					if (len < 0)
						return false;
				}
				len += 1;
				if (ip + len > d.length || len < 0)
					return false;
				ip += len;
				produced += len;
				if (produced > expected)
					return false;
				continue;
			}
			case 1 -> {
				if (ip + 1 > d.length)
					return false;
				len = ((tag >>> 2) & 7) + 4;
				dist = ((tag >>> 5) << 8) | (d[ip] & 0xFF);
				ip += 1;
			}
			case 2 -> {
				if (ip + 2 > d.length)
					return false;
				len = (tag >>> 2) + 1;
				dist = (d[ip] & 0xFF) | (d[ip + 1] & 0xFF) << 8;
				ip += 2;
			}
			default -> {
				if (ip + 4 > d.length)
					return false;
				len = (tag >>> 2) + 1;
				dist = (d[ip] & 0xFFL) | (d[ip + 1] & 0xFFL) << 8 | (d[ip + 2] & 0xFFL) << 16 | (d[ip + 3] & 0xFFL) << 24;
				ip += 4;
			}
			}
			if (dist == 0 || dist > produced)
				return false;
			produced += len;
			if (produced > expected)
				return false;
			copy = true;
		}
		return copy && produced == expected;
	}

	/** decompresses a raw block or a framed stream */
	static byte[] decompress(byte[] d, long limit) {
		if (isFramed(d))
			return framed(d, limit);
		long[] hdr = varint(d, 0, d.length);
		if (hdr == null)
			throw new DecodeException("Snappy: bad length header");
		if (hdr[0] > limit)
			throw new DecodeException("decompressed size exceeds the limit of " + limit + " bytes");
		ByteSink out = new ByteSink((int) hdr[0], limit);
		try {
			block(d, (int) hdr[1], d.length, out);
		} catch (DecodeException | IndexOutOfBoundsException e) {
			throw new DecodeException("Snappy: " + e.getMessage(), out.toArray());
		}
		if (out.size != hdr[0])
			throw new DecodeException("Snappy: " + out.size + " bytes decoded, " + hdr[0] + " expected", out.toArray());
		return out.toArray();
	}

	/** decodes the elements of a raw block {@code [ip, end)} into {@code out} */
	private static void block(byte[] in, int ip, int end, ByteSink out) {
		while (ip < end) {
			int tag = in[ip++] & 0xFF;
			int len;
			int dist;
			switch (tag & 3) {
			case 0 -> {
				len = tag >>> 2;
				if (len >= 60) {
					int n = len - 59;
					if (ip + n > end)
						throw new DecodeException("truncated literal length");
					len = 0;
					for (int i = 0; i < n; i++)
						len |= (in[ip + i] & 0xFF) << (8 * i);
					ip += n;
				}
				len += 1;
				if (len <= 0 || ip + len > end)
					throw new DecodeException("literal beyond the end of the block");
				out.put(in, ip, len);
				ip += len;
				continue;
			}
			case 1 -> {
				if (ip + 1 > end)
					throw new DecodeException("truncated copy");
				len = ((tag >>> 2) & 7) + 4;
				dist = ((tag >>> 5) << 8) | (in[ip] & 0xFF);
				ip += 1;
			}
			case 2 -> {
				if (ip + 2 > end)
					throw new DecodeException("truncated copy");
				len = (tag >>> 2) + 1;
				dist = (in[ip] & 0xFF) | (in[ip + 1] & 0xFF) << 8;
				ip += 2;
			}
			default -> {
				if (ip + 4 > end)
					throw new DecodeException("truncated copy");
				len = (tag >>> 2) + 1;
				dist = (in[ip] & 0xFF) | (in[ip + 1] & 0xFF) << 8 | (in[ip + 2] & 0xFF) << 16 | (in[ip + 3] & 0xFF) << 24;
				ip += 4;
			}
			}
			out.match(dist, len);
		}
	}

	/** framing format: chunks of type(1) + length(3, LE) + data */
	private static byte[] framed(byte[] d, long limit) {
		ByteSink out = new ByteSink(d.length * 3, limit);
		int p = 0;
		try {
			while (p + 4 <= d.length) {
				int type = d[p] & 0xFF;
				int len = (d[p + 1] & 0xFF) | (d[p + 2] & 0xFF) << 8 | (d[p + 3] & 0xFF) << 16;
				p += 4;
				if (p + len > d.length)
					throw new DecodeException("truncated chunk");
				if (type == 0x00) { // compressed: CRC(4) + raw block
					if (len < 4)
						throw new DecodeException("bad compressed chunk");
					long[] hdr = varint(d, p + 4, p + len);
					if (hdr == null)
						throw new DecodeException("bad length header in chunk");
					int before = out.size;
					block(d, (int) hdr[1], p + len, out);
					if (out.size - before != hdr[0])
						throw new DecodeException("chunk length mismatch");
				} else if (type == 0x01) { // uncompressed: CRC(4) + data
					if (len < 4)
						throw new DecodeException("bad uncompressed chunk");
					out.put(d, p + 4, len - 4);
				} else if (type >= 0x02 && type <= 0x7F) {
					throw new DecodeException("reserved unskippable chunk 0x" + Integer.toHexString(type));
				} // 0x80-0xFF incl. stream identifier and padding: skip
				p += len;
			}
		} catch (DecodeException | IndexOutOfBoundsException e) {
			throw new DecodeException("Snappy: " + e.getMessage(), out.toArray());
		}
		return out.toArray();
	}

	/** {value, position after the varint} or null (more than 5 bytes / truncated) */
	private static long[] varint(byte[] d, int p, int end) {
		long v = 0;
		for (int i = 0; i < 5 && p < end; i++) {
			int b = d[p++] & 0xFF;
			v |= (long) (b & 0x7F) << (7 * i);
			if ((b & 0x80) == 0)
				return v > 0xFFFFFFFFL ? null : new long[] { v, p };
		}
		return null;
	}
}
