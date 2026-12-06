package fqlite.util;

import java.awt.Graphics2D;
import java.awt.image.BufferedImage;
import java.io.BufferedOutputStream;
import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.EOFException;
import java.io.FileOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.nio.Buffer;
import java.nio.BufferUnderflowException;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.time.*;
import java.time.format.DateTimeFormatter;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.BitSet;
import java.util.HashSet;
import java.util.LinkedList;
import java.util.List;
import java.util.Set;
import java.util.concurrent.atomic.AtomicInteger;
import javax.imageio.ImageIO;
import fqlite.base.*;
import fqlite.descriptor.AbstractDescriptor;
import fqlite.descriptor.IndexDescriptor;
import fqlite.descriptor.TableDescriptor;
import fqlite.log.AppLog;
import fqlite.parser.SQLiteSchemaParser;
import fqlite.pattern.HeaderPattern;
import fqlite.pattern.IntegerConstraint;
import fqlite.types.BLOBElement;
import fqlite.types.BLOBTYPE;
import fqlite.types.SerialTypes;
import fqlite.types.StorageClass;
import fqlite.types.TimeStamp;

/**
 * This class offers several useful methods that are needed from time to time
 * for the acquisition process.
 *
 * @author pawlaszc
 */
public class Auxiliary {

    // -------------------------------------------------------------------------
    // Constants
    // -------------------------------------------------------------------------

    public static final String TABLELEAFPAGE    = "0d";
    public static final String TABLEINTERIORPAGE = "05";
    public static final String INDEXLEAFPAGE    = "0a";
    public static final String INDEXINTERIORPAGE = "02";
    public static final String OVERFLOWPAGE     = "00";

    /** UNIX Epoch in seconds — valid range 2010–2050 */
    static final long UNIX_MIN_SECONDS   = 1_262_304_000L;
    static final long UNIX_MAX_SECONDS   = 2_524_608_000L;

    /** UNIX Epoch in milliseconds — valid range 2010–2050 */
    static final long UNIX_MIN_DATE      = 1_262_304_000_000L;
    static final long UNIX_MAX_DATE      = 2_524_608_000_000L;

    /** UNIX Epoch in microseconds */
    static final long UNIX_MIN_DATE_NANO = 1_262_304_000_000_000L;
    static final long UNIX_MAX_DATE_NANO = 2_524_608_000_000_000L;

    /** UNIX Epoch in nanoseconds */
    static final long UNIX_MIN_DATE_PICO = 1_262_304_000_000_000_000L;
    static final long UNIX_MAX_DATE_PICO = 2_524_608_000_000_000_000L;

    /** CFAbsoluteTime: seconds since 2001-01-01 — valid range Jul 2010 – Sep 2064 */
    static final double MAC_MIN_DATE      = 300_000_000;
    static final double MAC_MAX_DATE      = 800_000_000;

    /** CFAbsoluteTime in nanoseconds */
    static final long MAC_NANO_MIN_DATE   = 300_000_000_000_000_000L;
    static final long MAC_NANO_MAX_DATE   = 800_000_000_000_000_000L;

    /** MAC_EPOCH_OFFSET: seconds between 1970-01-01 and 2001-01-01 */
    private static final long MAC_EPOCH_OFFSET = 978_307_200L;

    /**
     * WEBKIT_EPOCH_OFFSET: seconds between 1601-01-01 (Windows / WebKit epoch)
     * and the Unix epoch 1970-01-01.
     * Used by Chromium / WebKit to store timestamps as microseconds since 1601-01-01.
     */
    private static final long WEBKIT_EPOCH_OFFSET = 11_644_473_600L;

    /**
     * WebKit / Chrome timestamp in microseconds since 1601-01-01.
     * Valid range 2010–2050 expressed in that epoch:
     *   lower = UNIX_MIN_SECONDS + WEBKIT_EPOCH_OFFSET (in µs)
     *   upper = UNIX_MAX_SECONDS + WEBKIT_EPOCH_OFFSET (in µs)
     */
    static final long WEBKIT_MIN_DATE = (UNIX_MIN_SECONDS + 11_644_473_600L) * 1_000_000L;
    static final long WEBKIT_MAX_DATE = (UNIX_MAX_SECONDS + 11_644_473_600L) * 1_000_000L;

    /**
     * Returns a {@link DateTimeFormatter} built from the user-configurable
     * pattern stored in {@link Global#TIMESTAMP_FORMAT}.
     * Falls back to a safe ISO-like default when the pattern is invalid.
     */
    static DateTimeFormatter getTimestampFormatter() {
        try {
            return DateTimeFormatter.ofPattern(Global.TIMESTAMP_FORMAT);
        } catch (IllegalArgumentException e) {
            AppLog.error("Invalid TIMESTAMP_FORMAT pattern \"" + Global.TIMESTAMP_FORMAT
                    + "\", falling back to default. Cause: " + e.getMessage());
            return DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss Z");
        }
    }

    /**
     * Returns the display time zone based on {@link Global#TIMESTAMP_USE_UTC}:
     * {@link ZoneOffset#UTC} when the flag is {@code true}, otherwise the
     * JVM's default (local) time zone.
     */
    static java.time.ZoneId getTimestampZone() {
        return Global.TIMESTAMP_USE_UTC ? ZoneOffset.UTC : ZoneId.systemDefault();
    }

    protected static final char[] HEX_ARRAY = "0123456789abcdef".toCharArray();

    // Pre-allocated singleton SqliteElement instances to avoid repeated allocation
    static final SqliteElement PRIMKEY  = new SqliteElement(SerialTypes.PRIMARY_KEY,  StorageClass.INT,   0);
    static final SqliteElement INT8     = new SqliteElement(SerialTypes.INT8,         StorageClass.INT,   1);
    static final SqliteElement INT16    = new SqliteElement(SerialTypes.INT16,        StorageClass.INT,   2);
    static final SqliteElement INT24    = new SqliteElement(SerialTypes.INT24,        StorageClass.INT,   3);
    static final SqliteElement INT32    = new SqliteElement(SerialTypes.INT32,        StorageClass.INT,   4);
    static final SqliteElement INT48    = new SqliteElement(SerialTypes.INT48,        StorageClass.INT,   6);
    static final SqliteElement INT64    = new SqliteElement(SerialTypes.INT64,        StorageClass.INT,   8);
    static final SqliteElement FLOAT64  = new SqliteElement(SerialTypes.FLOAT64,      StorageClass.FLOAT, 8);
    static final SqliteElement CONST0   = new SqliteElement(SerialTypes.INT0,         StorageClass.INT,   0);
    static final SqliteElement CONST1   = new SqliteElement(SerialTypes.INT1,         StorageClass.INT,   0);

    // -------------------------------------------------------------------------
    // Fields
    // -------------------------------------------------------------------------

    public AtomicInteger found = new AtomicInteger();
    public Job job;

    // -------------------------------------------------------------------------
    // Constructor
    // -------------------------------------------------------------------------

    /**
     * Constructor. An object reference to the job is required so that results
     * can be returned to the calling job environment.
     *
     * @param job the current recovery job
     */
    public Auxiliary(Job job) {
        this.job = job;
    }

    // -------------------------------------------------------------------------
    // Page-type helpers
    // -------------------------------------------------------------------------

    /**
     * Returns the numeric page type for the given 2-nibble hex prefix.
     * <p>
     * There are four basic B-tree page types in SQLite:
     * <ol>
     *   <li>Table-leaf page (0x0D) → 8</li>
     *   <li>Table-interior page (0x05) → 5</li>
     *   <li>Index-leaf page (0x0A) → 10</li>
     *   <li>Index-interior page (0x02) → 2</li>
     * </ol>
     * Overflow/dropped pages start with 0x00 and return 0.
     * Any unrecognised prefix returns -1.
     *
     * @param content the page content as a hex string (first two chars used)
     * @return numeric page type, or -1 for unknown
     */
    public static int getPageType(String content) {
        switch (content.substring(0, 2)) {
            case TABLELEAFPAGE:     return 8;
            case TABLEINTERIORPAGE: return 5;
            case INDEXLEAFPAGE:     return 10;
            case INDEXINTERIORPAGE: return 2;
            case OVERFLOWPAGE:      return 0;   // overflow or dropped page
            default:                return -1;
        }
    }

    // -------------------------------------------------------------------------
    // Master-table record reading
    // -------------------------------------------------------------------------

    /**
     * Reads a schema record from the SQLite master table (sqlite_master) into
     * the job's descriptor structures.
     *
     * @param job    the current recovery job
     * @param start  byte offset of the record within the buffer
     * @param buffer the database content
     * @param header hex-encoded header string for the record
     * @return {@code true} if the record was parsed successfully
     * @throws IOException on read errors
     */
    public boolean readMasterTableRecord(Job job, long start, BigByteBuffer buffer, String header)
            throws IOException {

        int mt = (int) start / job.ps;
        job.mastertable.add(mt + 1);

        SqliteElement[] columns = masterRecordToColumns(header);
        if (columns == null) {
            return false;
        }

        String cl  = header.substring(2);
        int    pll = this.computePayloadLength(cl.substring(0, 12));

        buffer.position(start + 8);
        int so       = computePayload(pll);
        int overflow = -1;

        /* Handle overflow pages */
        if (so < pll) {
            long last = buffer.position();

            overflow = buffer.getInt(job.ps - 4);
            if (overflow > job.numberofpages) {
                return false;
            }

            job.mastertable.add(overflow);

            byte[] extended = readOverflow(job, overflow - 1);

            byte[] originalbuffer = new byte[job.ps];
            for (int bb = 0; bb < job.ps; bb++) {
                originalbuffer[bb] = buffer.get(bb);
            }

            ByteArrayOutputStream outputStream = new ByteArrayOutputStream();
            outputStream.write(originalbuffer);
            outputStream.write(extended);

            buffer = BigByteBuffer.wrap(outputStream.toByteArray());
            buffer.position(last);
        }

        int    con        = 0;
        String objecttype = null;
        String namespace  = null;
        String tablename  = null;
        int    rootpage   = -1;
        String statement  = null;
        boolean autoindex = false;

        for (SqliteElement en : columns) {
            if (en == null) {
                con++;
                continue;
            }

            byte[] value = new byte[en.getlength()];
            try {
                buffer.get(value);
            } catch (BufferUnderflowException bue) {
                return false;
            }

            switch (con) {
                case 0:
                    objecttype = en.toString(value, true, true);
                    break;
                case 1:
                    namespace = en.toString(value, true, true);
                    if (namespace.startsWith("sqlite_autoindex_")) {
                        /*
                         * UNIQUE and PRIMARY KEY constraints create internal indexes with names
                         * of the form "sqlite_autoindex_TABLE_N".
                         */
                        autoindex = true;
                    }
                    break;
                case 2:
                    tablename = en.toString(value, true, true);
                    break;
                case 3:
                    if (value.length == 0) {
                        AppLog.debug("Seems to be a virtual component -> no root page");
                    } else {
                        try {
                            if      (en.type == SerialTypes.INT8)  rootpage = SqliteElement.decodeInt8(value[0]);
                            else if (en.type == SerialTypes.INT16)  rootpage = SqliteElement.decodeInt16(new byte[]{value[0], value[1]});
                            else if (en.type == SerialTypes.INT24)  rootpage = SqliteElement.decodeInt24(new byte[]{value[0], value[1], value[2]});
                            else if (en.type == SerialTypes.INT32)  rootpage = SqliteElement.decodeInt32(new byte[]{value[0], value[1], value[2], value[3]});
                            else return false;
                        } catch (Exception err) {
                            return false;
                        }
                    }
                    if (autoindex) {
                        createAutoIndexRecord(objecttype, namespace, tablename, rootpage);
                        break;
                    }
                    break;
                case 4:
                    statement = en.toString(value, true, true);
                    con++;
                    // All needed data collected — stop reading
                    if (!autoindex) {
                        SQLiteSchemaParser.parse(job, tablename, rootpage, statement);
                    } else {
                        autoindex = false;
                    }
                    job.mastertable.add(mt);
                    return true;
                default:
                    break;
            }
            con++;
        }

        if (!autoindex) {
            SQLiteSchemaParser.parse(job, tablename, rootpage, statement);
        }

        job.mastertable.add(mt);
        return true;
    }

    // -------------------------------------------------------------------------
    // Auto-index helpers
    // -------------------------------------------------------------------------

    private boolean createAutoIndexRecord(String objecttype, String namespace,
                                          String tablename, int rootpage) {
        ArrayList<String> colnames = new ArrayList<>();
        colnames.add("col1");

        IndexDescriptor ids = new IndexDescriptor(job, namespace, tablename, "", colnames);
        ids.root = rootpage;

        if (!job.indices.contains(ids)) {
            job.indices.add(ids);
        }
        return true;
    }

    // -------------------------------------------------------------------------
    // Deleted-record carving
    // -------------------------------------------------------------------------

    /**
     * Extracts a previously deleted record from unallocated (free) space.
     *
     * @param job        the current recovery job
     * @param buffer     data page to analyse
     * @param bs         bit-set tracking already-visited byte ranges
     * @param m          the pattern match describing the record header
     * @param next       the next match on the same page (may be {@code null})
     * @param pagenumber the 1-based page number being analysed
     * @param fallback   fallback serial-type string used when the first column is unknown
     * @return a {@link CarvingResult} or {@code null} if the record is invalid
     * @throws IOException on buffer read errors
     */
    /** marker in the "[pll|hl]" column: the record could only be recovered partially */
    public static final String FLAG_TRUNCATED = "\u26A0 truncated";
    /** marker in the "[pll|hl]" column: an overflow page of the record was reused (now a freelist trunk) */
    public static final String FLAG_OVERFLOW_OVERWRITTEN = "\u26A0 overflow overwritten";

    /** marker in the "[pll|hl]" column: deleted record is an older version of a live record (UPDATE) */
    public static final String FLAG_UPDATED = "\u21BB old version (UPDATE)";
    /** marker for WAL rows: a later frame holds a different version of the row (UPDATE); followed by the frame number */
    public static final String FLAG_WAL_SUPERSEDED = "\u21BB updated in WAL frame ";
    /** marker for WAL rows: a later frame of the same page no longer contains the row (DELETE); followed by the frame number */
    public static final String FLAG_WAL_DELETED = "\u2717 deleted in WAL frame ";
    /** rollback journal: the row of the journal snapshot no longer exists in the database */
    public static final String FLAG_RJ_DELETED = "\u2717 deleted after journal snapshot (not in database)";
    /** rollback journal: the database holds a newer version of the row */
    public static final String FLAG_RJ_SUPERSEDED = "\u21BB old version (UPDATE), newer version in database";

    /** record the file offset and length of every value (job.cellLayout); disabled for carving in WAL/journal pages */
    public boolean recordCellLayout = true;

    /** table descriptor by name (for pages that are not part of the db file's page map) */
    private AbstractDescriptor descriptorByName(String name) {
        if (name == null || job == null || job.headers == null)
            return null;
        for (TableDescriptor t : job.headers)
            if (name.equals(t.tblname))
                return t;
        return null;
    }

    /** stores the value layout of a recovered record: key = filetype + ":" + record offset */
    private void storeCellLayout(int filetag, String recordOffset, List<String> cells) {
        if (cells == null || recordOffset == null || cells.isEmpty() || job == null)
            return;
        job.cellLayout.put(filetag + ":" + recordOffset, String.join(" ", cells));
    }

    /** pages (0-based) read by the last call of readOverflowIterativ */
    private final List<Integer> lastOverflowPages = new ArrayList<>();

    public CarvingResult readDeletedRecord(AbstractDescriptor ad, Job job, ByteBuffer buffer, BitSet bs,
                                           Match m, Match next, int pagenumber,
                                           String fallback) throws IOException {

        boolean repeat = false;
        int round = 1;

        do{
            String damage = null;     // set when the recovered content is incomplete / overwritten
            List<String> cells = recordCellLayout ? new ArrayList<>() : null;   // offset:length per value
            final long pageBase = (pagenumber - 1L) * job.ps;

            if(round > 10)
            {
                return null;
            }
            else
                repeat = true;

            int cnumber = -1;
            if (ad != null && ad.columnnames != null) {
                ad.columnnames.size();
            }

            LinkedList<String> record = new LinkedList<>();
            LinkedList<byte[]> hexdump = new LinkedList<>();
            List<SqliteElement> columns;
            int rowid = -1;

            // Guard: m.end must be within buffer bounds
            if (m.end < 0 || m.end > buffer.limit()) {
                AppLog.debug("readDeletedRecord: m.end=" + m.end + " out of buffer limit=" + buffer.limit() + ", skipping.");
                return null;
            }
            buffer.position(m.end);

            /* CASE 1: Complete but deleted record — try to read ROWID */
            if (m.match.startsWith("RI")) {
                String withoutRI = m.match.substring(2);
                String headerlengthbyte = withoutRI.substring(0, 2);
                int headerlength = varintHexString2Integer(headerlengthbyte);

                if (headerlength != (withoutRI.length() / 2)) {
                    return null;
                }

                m.match = m.match.replace("RI", "");
                // Guard: re-check after RI-strip
                if (m.end < 0 || m.end > buffer.limit()) {
                    AppLog.debug("readDeletedRecord: m.end=" + m.end + " out of buffer limit after RI-strip, skipping.");
                    return null;
                }
                buffer.position(m.end);
            }

            String header = m.match.substring(2);

            /* CASE 2: Partial header — first column overwritten */
            if (header.startsWith("XX")) {
                header = resolvePartialHeader(header, buffer, m, next, round, fallback);
                if (m.end < 0 || m.end > buffer.limit()) {
                    AppLog.debug("readDeletedRecord: m.end=" + m.end + " out of buffer limit after resolvePartialHeader, skipping.");
                    return null;
                }
                buffer.position(m.end);
            }

            columns = toColumns(header);
            if (columns == null) {
                AppLog.debug("No valid header-string: " + header);
                return null;
            }

            int pll = computePayloadLength(header);
            int so = computePayload(pll);

            record.add((pagenumber - 1) * job.ps + m.begin + "");
            hexdump.add(null);
            final String recOffStr = record.getLast();

            if (so < pll) {
                cells = null;        // spilled record: the values are split over overflow pages
                /* Spilled payload — read overflow */
                int phl = header.length() / 2;
                int last = buffer.position();
                AppLog.debug("Deleted spilled payload: " + so);
                AppLog.debug("Deleted pll payload: " + pll);

                int overflowSeekPos = buffer.position() + so - phl - 1;
                if (overflowSeekPos < 0 || overflowSeekPos + 4 > buffer.limit()) {
                    AppLog.debug("readDeletedRecord: overflow seek position " + overflowSeekPos + " out of buffer limit=" + buffer.limit() + ", treating as no-overflow.");
                    pll = so;
                    damage = FLAG_TRUNCATED;       // only the local part of a spilled record
                    // fall through to the no-overflow branch below by adjusting so
                    // We set bf=buffer and skip the getInt entirely
                    ByteBuffer bf = buffer;
                    bf.position(last);
                    int blobcolidx = 0;
                    for (SqliteElement en : columns) {
                        if (en == null) continue;
                        if ((bf.position() + en.getlength()) > bf.limit()) break;
                        byte[] value = new byte[en.getlength()];
                        bf.get(value);
                        blobcolidx = appendColumn(record, hexdump, en, value, blobcolidx, false, 0);
                    }
                    buffer.position(Math.min(last + so - phl - 1, buffer.limit()));
                    bs.set(m.end, buffer.position(), true);
                    long cursor = ((pagenumber - 1L) * job.ps) + buffer.position();
                    record.add(0, "[" + pll + "|" + header.length() / 2 + "] " + damage);
                    record.add(1, "" + rowid);
                    hexdump.add(0, null);
                    hexdump.add(1, null);
                    round++;
                    if ((record.size() - columns.size()) < 2) {
                        repeat = true;
                        continue;
                    }
                    return new CarvingResult(buffer.position(), cursor, new StringBuffer(), record, hexdump);
                }

                buffer.position(overflowSeekPos);
                int overflow = buffer.getInt();
                AppLog.debug("Deleted overflow: " + overflow + " " + Integer.toHexString(overflow));
                buffer.position(last);

                ByteBuffer bf;
                if (overflow > 0 && overflow < job.numberofpages && plausibleOverflow((long) pll - so)) {
                    byte[] c = allocPayload(pll);
                    if (c == null) return null;
                    byte[] originalbuffer = copyBufferToArray(buffer);
                    buffer.position(last);
                    System.arraycopy(originalbuffer, buffer.position(), c, 0, Math.min(so + 7, originalbuffer.length - buffer.position()));
                    int got = readOverflowInto(overflow - 1, false, c, so - phl - 1, pll - so);
                    if (got <= 0) {
                        // nothing of the chain readable: same as an unfollowable chain (local part only)
                        c = null;
                    }
                    for (int op : lastOverflowPages) {
                        // a freelist trunk page starts with [next trunk][count][leaf numbers...]:
                        // those bytes of the former overflow page are overwritten
                        if (job.freelistTrunks.contains(op + 1)) {
                            damage = FLAG_OVERFLOW_OVERWRITTEN;
                            AppLog.debug("readDeletedRecord: overflow page " + (op + 1) + " is now a freelist trunk page - content partly overwritten");
                        }
                    }
                    if (c == null) {
                        pll = so;
                        bf = buffer;
                        damage = FLAG_TRUNCATED;   // overflow chain not followable: local part only
                    } else {
                        if (got < pll - so) {
                            // chain ended early (pages reused): previously the whole record was
                            // dropped; now the part that could be read is kept and flagged
                            AppLog.debug("readDeletedRecord: overflow chain ended after " + got + " of " + (pll - so) + " bytes.");
                            if (damage == null)
                                damage = FLAG_TRUNCATED;
                        }
                        bf = ByteBuffer.wrap(c);
                    }
                } else {
                    pll = so;
                    bf = buffer;
                    damage = FLAG_TRUNCATED;       // overflow chain not followable: local part only
                }

                if (bf == null) return null;
                // the merged copy c starts at the record body; without overflow we read the page
                // buffer itself, there the body starts at 'last' (position(0) = page header bytes)
                bf.position(bf == buffer ? last : 0);

                int blobcolidx = 0;
                for (SqliteElement en : columns) {
                    if (en == null) continue;
                    if ((bf.position() + en.getlength()) > bf.limit()) {
                        AppLog.debug("readDeletedRecord: overflow bf underflow at pos=" + bf.position() + " needed=" + en.getlength() + " limit=" + bf.limit());
                        damage = FLAG_TRUNCATED;
                        break;
                    }
                    byte[] value = new byte[en.getlength()];
                    bf.get(value);
                    //hexdump.add(value);
                    blobcolidx = appendColumn(record, hexdump, en, value, blobcolidx, false, 0);
                }

                int finalPos = last + so - phl - 1;
                buffer.position(Math.min(finalPos, buffer.limit()));

            }
            else {
                /* No overflow */
                if (pll < 42) {
                    int blobcolidx = 0;
                    int number = -1;
                    for (SqliteElement en : columns) {
                        number++;
                        if (en == null) continue;

                        if (rowid >= 0 && en.getlength() == 0 && m.rowidcolum == number) {
                            record.add(rowid + "");
                            byte[] bytes = ByteBuffer.allocate(4).putInt(rowid).array();
                            hexdump.add(bytes);
                            if (cells != null) cells.add("rowid");
                            continue;
                        }

                        byte[] value = new byte[en.getlength()];
                        if ((buffer.position() + en.getlength()) > buffer.limit()) {
                            return null;
                        }
                        if (cells != null) cells.add((pageBase + buffer.position()) + ":" + value.length);
                        buffer.get(value);
                        //hexdump.add(value);
                        blobcolidx = appendColumn(record, hexdump, en, value, blobcolidx, false, 0);
                    }
                }
                else {
                    /* Large record — may be partial */
                    int nextrecord = bs.nextSetBit(buffer.position());
                    if (nextrecord == -1) nextrecord = job.ps;

                    boolean partial = false;
                    int blobcolidx = 0;
                    int cc = 0;

                    for (SqliteElement en : columns) {
                        if (partial) {
                            record.add("");
                            hexdump.add(null);
                            continue;
                        }
                        if (en == null){
                            record.add("");
                            continue;
                        }

                        if (rowid >= 0 && en.getlength() == 0 && m.rowidcolum == cc) {
                            record.add(rowid + "");
                            byte[] bytes = ByteBuffer.allocate(4).putLong(rowid).array();
                            hexdump.add(bytes);
                            if (cells != null) cells.add("rowid");
                            cc++;
                            continue;
                        }

                        if ((buffer.position() + en.getlength()) > buffer.limit()) {
                            return null;
                        }

                        if ((buffer.position() + en.getlength()) > nextrecord) {
                            /* Partial column — truncate */
                            int newlength = nextrecord - buffer.position();
                            if (newlength > 0 &&
                                (en.type == SerialTypes.BLOB || en.type == SerialTypes.STRING)) {
                                SqliteElement truncated = en.clone(en, newlength);
                                byte[] value = new byte[truncated.getlength()];
                                if (cells != null) cells.add((pageBase + buffer.position()) + ":" + value.length + "(truncated)");
                                buffer.get(value);
                                //hexdump.add(value);
                                blobcolidx = appendColumn(record, hexdump, truncated, value, blobcolidx, false, 0);
                            }
                            partial = true;
                            damage = FLAG_TRUNCATED;      // rest of the record overwritten by the next cell
                            continue;
                        }

                        byte[] value = new byte[en.getlength()];
                        if (cells != null) cells.add((pageBase + buffer.position()) + ":" + value.length);
                        buffer.get(value);
                        //hexdump.add(value);
                        blobcolidx = appendColumn(record, hexdump, en, value, blobcolidx, false, 0);
                        cc++;
                    }
                }
            }

            /* Mark bytes as visited */
            bs.set(m.end, buffer.position(), true);
            long cursor = ((pagenumber - 1L) * job.ps) + buffer.position();
            AppLog.debug("Visited: " + m.end + " to " + buffer.position());

            record.add(0, "[" + pll + "|" + header.length() / 2 + "]" + (damage != null ? " " + damage : ""));
            record.add(1, "" + rowid);
            hexdump.add(0, null);
            hexdump.add(1, null);

            String id = record.get(3);
            // in most cases the column byte length was set to 2 instead of 3 bytes for the int/rowid column
            // therefore, the 2-byte varint is only read half  -> 195 instead of 50001 or 50020
            round++;
            if ((record.size() - columns.size()) < 2) {
                repeat = true;
                continue;
            }
            else {
                // successful recovery -> number of columns does match to the number of fields
                storeCellLayout(Global.REGULAR_DB_FILE, recOffStr, cells);
                return new CarvingResult(buffer.position(), cursor, new StringBuffer(), record, hexdump);
            }
        }
        while(repeat);
        return null;
    }

    /**
     * Resolves a partially-overwritten header that starts with the placeholder "XX".
     */
    /**
     * Resolves the serial type of the first column of a freed cell whose first four bytes
     * (payload length, rowid, header length, serial type of column 1) were overwritten by the
     * 4-byte freeblock header [next freeblock (2)][freeblock size (2)].
     * <p>
     * Earlier versions always guessed serial type 02 (16-bit int) in round 1. For INT values
     * &gt; 32767 (serial type 03) this shifted every following column by one byte
     * (e.g. "Melanie|Bauer" was carved as "SMelani|eBaue"). Now, in this order:
     * <ol>
     * <li>freeblock holds exactly this cell: size - 4 - header - data(2..n) = length of column 1</li>
     * <li>freeblock was coalesced: take the length after which an intact cell of the same shape
     *     follows, otherwise the length after which a freed cell (freeblock remnant) of the same
     *     shape follows</li>
     * <li>fallback: serial type of column 1 seen in intact records of this page (if wider than
     *     02), then the legacy round-based guess (02, 03, ...)</li>
     * </ol>
     */
    private String resolvePartialHeader(String header, ByteBuffer buffer, Match m, Match next,
                                        int round, String fallback) {

        String rest  = header.substring(2);                // serial types of columns 2..n
        String guess = "0" + (1 + round) + rest;           // legacy heuristic: 02, 03, 04, ...

        if (round > 1)                                      // first round failed -> legacy guessing
            return guess;
        // page-level hint from intact records - only if it is wider than the legacy guess (02);
        // a narrower hint (01) decodes "successfully" but shifted and suppresses the retry rounds
        if (fallback != null && fallback.matches("0[3-6]"))
            guess = fallback + rest;

        long[] restTypes  = hexToSerialTypes(rest);
        int headerlength  = rest.length() / 2;
        int sizePos       = m.end - headerlength - 2;       // size field precedes column-2 type
        if (restTypes == null || sizePos < 2 || sizePos + 2 > buffer.limit())
            return guess;

        int fbstart = sizePos - 2;
        int fbend   = fbstart + Short.toUnsignedInt(buffer.getShort(sizePos));
        int data2n  = getPayloadLength(rest);
        if (fbend > buffer.limit())
            return guess;

        final int[][] all = {{1, 1}, {2, 2}, {3, 3}, {4, 4}, {5, 6}, {6, 8}};          // type, length

        // only lengths for which every TEXT column decodes as valid text (no control bytes,
        // well-formed UTF-8) - a wrong length shifts the text columns into binary garbage
        int datastart = m.end;
        List<int[]> candidates = new ArrayList<>();
        for (int[] c : all)
            if (textColumnsPlausible(buffer, datastart + c[1], restTypes))
                candidates.add(c);

        for (int[] c : candidates)                                                     // (1)
            if (datastart + data2n + c[1] == fbend)
                return String.format("%02x", c[0]) + rest;

        for (int pass = 0; pass < 2; pass++)                                           // (2)
            for (int[] c : candidates) {
                int cellend = datastart + data2n + c[1];
                if (cellend >= fbend) continue;
                boolean ok = pass == 0 ? isIntactCellOfShape(buffer, cellend, fbend, restTypes)
                                       : isFreedCellOfShape(buffer, cellend, restTypes);
                if (ok)
                    return String.format("%02x", c[0]) + rest;
            }

        // (3) no structural evidence: page hint / legacy guess if its text decodes, otherwise
        //     the first plausible length in order of frequency (02, 03, 01, 04, 05, 06)
        int hinted = Integer.parseInt(guess.substring(0, 2), 16);
        for (int t : new int[]{hinted, 2, 3, 1, 4, 5, 6})
            for (int[] c : candidates)
                if (c[0] == t)
                    return String.format("%02x", t) + rest;
        return guess;
    }

    /** true if all TEXT columns (serial types of columns 2..n) starting at pos decode as text */
    private boolean textColumnsPlausible(ByteBuffer b, int pos, long[] types) {
        if (job == null || job.db_encoding != StandardCharsets.UTF_8)
            return true;                                   // check only implemented for UTF-8
        for (long t : types) {
            int len = (int) contentLength(t);
            if (typeClass(t) == 'T') {
                if (pos < 0 || pos + len > b.limit())
                    return true;                           // spills to overflow - cannot judge
                byte[] raw = new byte[len];
                for (int i = 0; i < len; i++) raw[i] = b.get(pos + i);
                try {
                    String s = StandardCharsets.UTF_8.newDecoder()
                            .onMalformedInput(java.nio.charset.CodingErrorAction.REPORT)
                            .onUnmappableCharacter(java.nio.charset.CodingErrorAction.REPORT)
                            .decode(ByteBuffer.wrap(raw)).toString();
                    for (int i = 0; i < s.length(); i++) {
                        char c = s.charAt(i);
                        if (c < 0x20 && c != '\t' && c != '\n' && c != '\r') return false;
                    }
                } catch (java.nio.charset.CharacterCodingException e) {
                    return false;
                }
            }
            pos += len;
        }
        return true;
    }

    /** serial type class: N(ull) matches anything, I(nt), R(eal), T(ext), B(lob) */
    private static char typeClass(long t) {
        if (t == 0) return 'N';
        if (t == 7) return 'R';
        if (t <= 9) return 'I';
        if (t >= 13 && (t & 1) == 1) return 'T';
        if (t >= 12) return 'B';
        return 'X';
    }

    private static boolean sameShape(long[] a, long[] b) {
        if (a == null || a.length != b.length) return false;
        for (int i = 0; i < a.length; i++) {
            char x = typeClass(a[i]), y = typeClass(b[i]);
            if (x == 'X' || y == 'X') return false;
            if (x != 'N' && y != 'N' && x != y) return false;
        }
        return true;
    }

    private static long contentLength(long t) {
        if (t >= 12) return (t - 12) / 2;
        return new int[]{0, 1, 2, 3, 4, 6, 8, 8, 0, 0, 0, 0}[(int) t];
    }

    private static long[] readTypesAt(ByteBuffer b, int[] p, int n, int limit) {
        long[] t = new long[n];
        for (int i = 0; i < n; i++) t[i] = readVarintAt(b, p, limit);
        return t;
    }

    /** intact cell [pll][rowid][hlen][st1][st2..n] whose columns 2..n have the expected shape */
    private static boolean isIntactCellOfShape(ByteBuffer b, int pos, int limit, long[] rest) {
        try {
            int[] p = {pos};
            long pll = readVarintAt(b, p, limit);
            readVarintAt(b, p, limit);                                  // rowid
            int hstart = p[0];
            long hlen = readVarintAt(b, p, limit);
            if (hlen < 2 || hlen > 100) return false;
            long st1 = readVarintAt(b, p, limit);
            long[] t = readTypesAt(b, p, rest.length, limit);
            if (p[0] != hstart + hlen || !sameShape(t, rest) || typeClass(st1) == 'X') return false;
            long content = contentLength(st1);
            for (long x : t) content += contentLength(x);
            return hlen + content == pll;
        } catch (RuntimeException e) {
            return false;
        }
    }

    /** freed cell [next(2)][size(2)][st2..n] whose columns 2..n have the expected shape */
    private static boolean isFreedCellOfShape(ByteBuffer b, int pos, long[] rest) {
        try {
            int size = Short.toUnsignedInt(b.getShort(pos + 2));
            int[] p = {pos + 4};
            long[] t = readTypesAt(b, p, rest.length, b.limit());
            if (!sameShape(t, rest)) return false;
            long min = (p[0] - pos) + 1;
            for (long x : t) min += contentLength(x);
            return size >= min && pos + size <= b.limit();
        } catch (RuntimeException e) {
            return false;
        }
    }

    private static long[] hexToSerialTypes(String hex) {
        try {
            byte[] raw = new byte[hex.length() / 2];
            for (int i = 0; i < raw.length; i++)
                raw[i] = (byte) Integer.parseInt(hex.substring(2 * i, 2 * i + 2), 16);
            ByteBuffer bb = ByteBuffer.wrap(raw);
            List<Long> l = new ArrayList<>();
            int[] p = {0};
            while (p[0] < raw.length) l.add(readVarintAt(bb, p, raw.length));
            long[] r = new long[l.size()];
            for (int i = 0; i < r.length; i++) r[i] = l.get(i);
            return r;
        } catch (RuntimeException e) {
            return null;
        }
    }

    private static long readVarintAt(ByteBuffer b, int[] pos, int limit) {
        long v = 0;
        for (int k = 0; k < 9; k++) {
            if (pos[0] >= limit) throw new IndexOutOfBoundsException();
            int c = b.get(pos[0]++) & 0xFF;
            if (k == 8) return (v << 8) | c;
            v = (v << 7) | (c & 0x7F);
            if (c < 0x80) return v;
        }
        return v;
    }

    // -------------------------------------------------------------------------
    // Active-record reading
    // -------------------------------------------------------------------------

    /**
     * Reads an active (non-deleted) data record from the given page buffer.
     * <p>
     * A B-tree cell has the following on-disk layout:<br>
     * {@code [Payload length varint][Row ID varint][Header length varint][Serial types…][Data…]}
     *
     * @param cellstart      byte offset of the cell within the page
     * @param buffer         the page data
     * @param pagenumber_db  1-based page number in the database
     * @param bs             visited-bytes bit-set (may be {@code null})
     * @param maxlength      maximum bytes readable before the content area starts
     * @param withoutROWID   {@code true} for WITHOUT ROWID tables
     * @param filetype       one of {@link Global#ROLLBACK_JOURNAL_FILE},
     *                       {@link Global#WAL_ARCHIVE_FILE}, or a regular db file constant
     * @param offset         physical file offset override; use {@code -1} to derive from page
     * @return the record fields as a list, or {@code null} on error
     * @throws IOException on buffer read errors
     */
    public DataRow readRecord(int cellstart, ByteBuffer buffer, int pagenumber_db,
                              BitSet bs, int maxlength, boolean withoutROWID,
                              int filetype, long offset, String tblname) throws IOException {

        // ArrayList, not LinkedList: this is the dominant per-row allocation
        // for a normal (non-deleted-record) import — see the comment on
        // DataRow for why RandomAccess backing matters here at scale.
        ArrayList<String> record = new ArrayList<>();
        ArrayList<byte[]> hexdump = new ArrayList<>();

        boolean  unknown    = false;
        boolean  isVT       = false;
        int      rowid_col  = -1;

        buffer.position(0);

        AbstractDescriptor td = null;

        if(tblname != null && tblname.equals("room_master_table")) {
            AppLog.debug("readRecord: room_master_table hit.");
        }

        /* Populate table-name and offset metadata */

        // case 1: WAL-Archive
        if (filetype == Global.WAL_ARCHIVE_FILE) {

            if(tblname == null)
                return null;

            record.add(tblname);
            hexdump.add(null);

            if (pagenumber_db < job.pages.length && job.pages[pagenumber_db] != null) {
                td = job.pages[pagenumber_db];
                rowid_col = td.rowid_col;
                if ( td instanceof TableDescriptor) {
                    isVT  = td.sql.toUpperCase().contains("CREATE VIRTUAL");
                }

            }
            /* page not known to the db file (e.g. allocated in the WAL/journal beyond its end): use the owner table */
            if (td == null) {
                td = descriptorByName(tblname);
                if (td != null) {
                    rowid_col = td.rowid_col;
                    isVT = td.sql != null && td.sql.toUpperCase().contains("CREATE VIRTUAL");
                }
            }

            record.add(Global.REGULAR_RECORD.intern());
            hexdump.add(null);
            record.add(offset > -1 ? offset + "" : cellstart + "");
            hexdump.add(null);

        }

        // case 2: Rollback-Journal
        else if (filetype == Global.ROLLBACK_JOURNAL_FILE) {

            if(tblname == null)
                return null;

            record.add(tblname);
            hexdump.add(null);

            if (pagenumber_db < job.pages.length && job.pages[pagenumber_db] != null) {
                td = job.pages[pagenumber_db];
                rowid_col = td.rowid_col;
                if ( td instanceof TableDescriptor) {
                    isVT  = td.sql.toUpperCase().contains("CREATE VIRTUAL");
                }

            }
            /* page not known to the db file (e.g. allocated in the WAL/journal beyond its end): use the owner table */
            if (td == null) {
                td = descriptorByName(tblname);
                if (td != null) {
                    rowid_col = td.rowid_col;
                    isVT = td.sql != null && td.sql.toUpperCase().contains("CREATE VIRTUAL");
                }
            }

            record.add(Global.REGULAR_RECORD.intern());
            hexdump.add(null);
            record.add(offset > -1 ? offset + "" : cellstart + "");
            hexdump.add(null);

        }
        // case 3: regular db-page
        else if (job.pages[pagenumber_db] != null) {
            td = job.pages[pagenumber_db];
            rowid_col = td.rowid_col;
            if (td instanceof TableDescriptor) {
                td   = (TableDescriptor) td;
                isVT = isVirtualTable(td.getName());
            }
            record.add(td.getName().intern());
            hexdump.add(null);
            record.add(Global.REGULAR_RECORD.intern());
            hexdump.add(null);
            record.add((((pagenumber_db - 1L) * job.ps) + cellstart) + "");
            hexdump.add(null);
        } else {
            unknown = true;
        }

        AppLog.debug("Cellstart for pll: " + (((pagenumber_db - 1L) * job.ps) + cellstart));

        try {
            buffer.position(cellstart);
        } catch (Exception err) {
            AppLog.debug("ERROR: cellstart not in buffer: " + cellstart
                         + " pagenumber_db=" + (pagenumber_db - 1L) + " pagesize=" + job.ps);
            return null;
        }

        long pll64 = readVarLong(buffer);
        AppLog.debug("Payload length: " + pll64 + " (" + Long.toHexString(pll64) + ")");

        if (pll64 < 4) return null;
        if (pll64 > MAX_PAYLOAD) {
            // SQLite never writes a record larger than SQLITE_MAX_LENGTH (at most 2^31-1 bytes),
            // and a Java array cannot hold more: corrupted or manipulated cell
            AppLog.debug("readRecord: payload length " + pll64 + " exceeds the SQLite maximum - record skipped.");
            return null;
        }
        int pll = (int) pll64;

        // rowids are signed 64-bit integers (varint, 9 bytes for negative values)
        long rowid = 0;
        if (!withoutROWID) {
            if (unknown) {
                rowid = readVarLong(buffer);
            } else if (td != null ? td.ROWID
                       : (pagenumber_db >= job.pages.length || job.pages[pagenumber_db] == null || job.pages[pagenumber_db].ROWID)) {
                rowid = readVarLong(buffer);
            }
        }

        int phl = readUnsignedVarInt(buffer);
        if (phl == 0) return null;
        phl--;

        maxlength -= phl;
        if (phl == 0) return null;

        int    pp   = buffer.position();
        String hh   = getHeaderString(phl, buffer);
        buffer.position(pp);

        List<SqliteElement> columns = getColumns(phl, buffer);
        if (columns == null) {
            AppLog.debug("No valid header — skip recovery.");
            return null;
        }

        int co = 0;
        try {
            // handling of free list entries
            if (unknown) {
                td = matchTable(columns);
                if (td == null) {
                    record.add(Global.DELETED_RECORD_IN_PAGE.intern());
                    hexdump.add(null);
                }
                else {
                    record.add(td.tblname.intern());
                    hexdump.add(null);
                    job.pages[pagenumber_db] = td;
                    if (td != null) {
                        isVT = isVirtualTable(td.getName());
                    }
                    rowid_col = td.rowid_col;
                    record.add(Global.FREELIST_ENTRY.intern());
                }
                //record.add(Global.REGULAR_RECORD.intern());
                hexdump.add(null);
                record.add((((pagenumber_db - 1L) * job.ps) + cellstart) + "");
                hexdump.add(null);
            }
        } catch (NullPointerException err) {
            AppLog.debug("NPE during table matching: " + err.getMessage());
        }

        boolean error = false;
        int     so    = computePayload(pll);

        if (so < pll) {
            /* Spilled payload */
            int last = buffer.position();
            AppLog.debug("Regular spilled payload: " + so);

            if ((buffer.position() + so - phl - 1) > (buffer.limit() - 4)) return null;
            try {
                buffer.position(buffer.position() + so - phl - 1);
            } catch (Exception err) {
                return null;
            }

            int overflow = buffer.getInt();
            if (overflow < 0) return null;
            if (!plausibleOverflow((long) pll - so)) {
                AppLog.debug("readRecord: implausible payload length " + pll + " — record skipped.");
                return null;
            }
            AppLog.debug("Regular overflow: " + overflow + " (" + Integer.toHexString(overflow) + ")");

            buffer.position(last);

            // record body = local part + overflow chain, assembled in one array; the chain is
            // copied straight into it (no intermediate copies - matters for BLOBs of hundreds
            // of MiB up to the SQLite maximum of 2 GiB)
            byte[] c = allocPayload(pll);
            if (c == null) return null;
            byte[] originalbuffer = copyBufferToArray(buffer);
            buffer.position(last);

            if (so - phl > 0) {
                System.arraycopy(originalbuffer, buffer.position(), c, 0, so - phl);
            }
            try {
                int got = filetype == Global.WAL_ARCHIVE_FILE
                        ? readOverflowInto(overflow, true, c, so - phl - 1, pll - so)
                        : readOverflowInto(overflow - 1, false, c, so - phl - 1, pll - so);
                if (got < pll - so)
                    AppLog.debug("readRecord: overflow chain ended after " + got + " of " + (pll - so) + " bytes.");
            } catch (ArrayIndexOutOfBoundsException | NullPointerException err) {
                AppLog.debug("Overflow merge error: " + err.getMessage());
            }

            ByteBuffer bf = ByteBuffer.wrap(c);
            bf.position(0);
            int blobcolidx = 0;

            for (SqliteElement en : columns) {
                if (en == null) {
                    record.add("NULL".intern());
                    hexdump.add(null);
                    continue;
                }
                if (rowid_col == co && !withoutROWID) {
                    record.add(rowid + "".intern());
                    hexdump.add(null);
                    co++;
                    continue;
                }

                byte[] value = new byte[en.getlength()];
                if ((bf.limit() - bf.position()) < value.length) {
                    AppLog.debug("Buffer underflow: available=" + (bf.limit() - bf.position())
                                 + " needed=" + value.length);
                }
                try {
                    //hex - representation of the field value
                    bf.get(value);
                } catch (BufferUnderflowException err) {
                    AppLog.debug("readRecord() buffer underflow: " + err);
                    return null;
                }

                blobcolidx = appendValue(record, hexdump, en, value, blobcolidx, isVT, td, co, 2);
                co++;
                if (maxlength <= 0) break;
            }

        } else {
            /* No overflow */
            int blobcolidx = 0;
            // value layout of recovered data (WAL, journal, freelist pages); live records of the db are not recorded
            final int filetag = filetype == Global.WAL_ARCHIVE_FILE ? Global.WAL_ARCHIVE_FILE
                              : filetype == Global.ROLLBACK_JOURNAL_FILE ? Global.ROLLBACK_JOURNAL_FILE : Global.REGULAR_DB_FILE;
            final boolean layout = filetag != Global.REGULAR_DB_FILE || unknown;
            final String recOffStr = record.isEmpty() ? null : record.get(record.size() - 1);
            long cellBase = 0;
            try { cellBase = Long.parseLong(recOffStr) - cellstart; } catch (NumberFormatException | NullPointerException ignore) { }
            final List<String> cells = layout ? new ArrayList<>() : null;
            for (SqliteElement en : columns) {
                if (en == null) {
                    record.add("NULL".intern());
                    hexdump.add(null);
                    if (cells != null) cells.add("-");
                    continue;
                }
                if (rowid_col == co && !withoutROWID) {
                    record.add(rowid + "");
                    byte[] bytes = ByteBuffer.allocate(8).putLong(rowid).array();
                    hexdump.add(bytes);
                    if (cells != null) cells.add("rowid");
                    co++;
                    continue;
                }

                byte[] value;
                if (maxlength >= en.getlength()) {
                    value = new byte[Math.max(en.getlength(), 0)];
                } else {
                    value = null;
                }
                maxlength -= en.getlength();
                if (value == null) break;

                if (cells != null) cells.add((cellBase + buffer.position()) + ":" + value.length);
                try {
                    buffer.get(value);
                } catch (BufferUnderflowException err) {
                    AppLog.debug("readRecord() buffer underflow: " + err);
                    return null;
                }

                blobcolidx = appendValue(record, hexdump, en, value, blobcolidx, isVT, td, co, 2);
                co++;
                if (maxlength <= 0) break;
            }
            storeCellLayout(filetag, recOffStr, cells);
        }

        /*
         * Anti-forensics: header length + content length of all columns must equal the payload
         * length of the cell. A mismatch means the cell metadata was manipulated: either the
         * payload length (values still correct) or the serial types (e.g. a TEXT length changed -
         * the columns are then read with wrong boundaries, "No|ahKön" instead of "Noah|König").
         * The original boundaries cannot be reconstructed unambiguously, so mark the record.
         */
        String pllInfo = "[" + pll + "|" + hh.length() / 2 + "]";
        long contentLen = 0;
        for (SqliteElement en : columns)
            if (en != null) contentLen += Math.max(en.getlength(), 0);
        int headerTotal = phl + 1;     // the header-length value counts the whole header incl. itself
        if (headerTotal + contentLen != pll) {
            pllInfo += " \u26A0 header\u2260payload";
            AppLog.info("Possible manipulation: record at offset " + (offset > -1 ? offset : cellstart)
                    + " (page " + pagenumber_db + "): header " + headerTotal + " + content " + contentLen
                    + " bytes != payload length " + pll + " - cell metadata manipulated (payload length or serial"
                    + " types); if the serial types were changed, the column boundaries are unreliable.");
        }
        record.add(1, pllInfo);
        hexdump.add(1,null);
        record.add(2, "" + rowid);
        hexdump.add(2,null);



        if (bs != null) {
            bs.set(cellstart, so < pll ? cellstart + so + 4 : buffer.position());
        }

        if (error) {
            AppLog.error("Spilled overflow page error");
            return null;
        }

        //if (ad == null) {
        //    record.set(0, "fqlite_freelist".intern());
        //}

        return new DataRow(record,hexdump);
    }

    // -------------------------------------------------------------------------
    // Column append helpers (DRY replacements for duplicated BLOB blocks)
    // -------------------------------------------------------------------------

    /**
     * Appends a single column value to {@code record}, handling BLOB detection and
     * BLOB caching. Returns the updated {@code blobcolidx}.
     */
    private int appendColumn(List<String> record, List<byte[]> raw, SqliteElement en, byte[] value,
                             int blobcolidx, boolean isVT, int offsetidx) {
        if (en.serial == StorageClass.BLOB) {
            return appendBlobColumn(record, raw, en, value, blobcolidx, isVT, offsetidx);
        }
        record.add(en.toString(value, false, true));
        // Don't retain the raw on-disk bytes for non-BLOB columns: the parsed
        // String above is already the full forensic value, and storing a
        // byte[] per cell here too means every recovered row pays for its
        // data twice. At forensic-recovery scale (hundreds of thousands of
        // rows, many columns) this duplication was the dominant source of
        // sustained heap pressure / GC thrashing during big imports. The hex
        // viewer (GUI.updateHexDump) falls back to deriving display bytes
        // from the String on demand for the one cell the user clicks instead.
        raw.add(null);
        return blobcolidx;
    }

    /**
     * Like {@link #appendColumn} but additionally handles TIMESTAMP columns using
     * the table descriptor {@code td}.
     */
    private int appendValue(List<String> record, List<byte[]> hexdump, SqliteElement en,
                            byte[] value, int blobcolidx, boolean isVT,
                            AbstractDescriptor td, int co, int offsetidx) {
        if (en.serial == StorageClass.BLOB) {
            // NOTE: appendBlobColumn() is solely responsible for adding to
            // `hexdump` - exactly one entry, matching the one entry it adds
            // to `record`. Adding here as well used to double-count
            // whenever en.getBLOB() returned an empty string (e.g. a
            // zero-length BLOB cell): record got +1 but hexdump got +2,
            // pushing every later column's hexdump entry one slot ahead of
            // its TableColumn position. That is what caused the hexdump to
            // show the previous column's value for any row containing such
            // a BLOB column (e.g. typical for cell-tower/location BLOBs
            // that are often empty).
            return appendBlobColumn(record, hexdump, en, value, blobcolidx, isVT, offsetidx);
        }

        // For non-BLOB columns we intentionally do NOT retain the raw on-disk
        // bytes here (hexdump.add(null) below instead of hexdump.add(value)).
        // The parsed String already fully represents the value, and keeping
        // a byte[] per cell as well duplicated the entire dataset in RAM —
        // at forensic-recovery scale (hundreds of thousands of rows) this was
        // the dominant source of sustained GC pressure during big imports.
        // GUI.updateHexDump() derives display bytes from the String on
        // demand, lazily, only for the single cell the user actually clicks.
        if (td == null) {
            record.add(en.toString(value, false, true).intern());
                hexdump.add(null);
            return blobcolidx;
        }

        // Check for TIMESTAMP column type
        if (co < td.sqltypes.size()) {

            if(td.sqltypes.size() > 0) {
                String coltype = td.sqltypes.get(co);
                if ("TIMESTAMP".equals(coltype)) {
                    TimeStamp ts = timestamp2String(en, value);
                    if (ts != null) {
                        job.timestamps.put(ts.text, found);
                        record.add(ts.text.intern());
                        hexdump.add(null);
                        return blobcolidx;
                    }
                }
            }
        }

        if (en.type == SerialTypes.PRIMARY_KEY) {
            record.add("null".intern());
            hexdump.add(null);
        } else {
            String vv = en.toString(value, false, true);
            record.add(vv != null ? vv : "null".intern());
            hexdump.add(null);
        }
        return blobcolidx;
    }

    /**
     * Appends a BLOB column entry to {@code record} and caches the binary data.
     * Returns the updated blob index.
     */
    private int appendBlobColumn(List<String> record,List<byte[]> raw, SqliteElement en, byte[] value,
                                 int blobcolidx, boolean isVT, int offsetidx) {
        String text = en.getBLOB(value, !isVT);
        if (!text.isEmpty()) {
            String display = "[BLOB-" + blobcolidx + "] "; // + text;
            //if (!isVT && text.length() > 32) display += "..";
            if (isVT)
                display = "..";
            else
                {
                String preview = jsonbPreview(value) + sendbirdPreview(value) + snappyPreview(value) + deflatePreview(value) + infoPreview(value);
                display += preview.isEmpty() ? textPreview(value) : preview;
            }
            record.add(display);
            storeBLOB(record, blobcolidx, text, value, offsetidx);
            // Keep `raw` 1:1 with `record`: every branch of this method adds
            // exactly one `record` entry, so it must add exactly one `raw`
            // entry too. This branch used to add nothing to `raw` at all,
            // which - for callers that don't pre-add (appendColumn(), used
            // for carved/deleted rows) - left `raw` one entry short from
            // here on, shifting every later column's hexdump index one slot
            // behind its TableColumn position (showing the *next* column's
            // value instead of the clicked one).
            raw.add(value);
            return blobcolidx + 1;
        }

        record.add("");
        raw.add(null);
        return blobcolidx;
    }

    /** characters of a decoded JSONB value shown in the table cell after "[BLOB-n] " */
    public static final int JSONB_PREVIEW_CHARS = 200;

    /**
     * "JSONB {...}" if the BLOB is SQLite binary JSON (jsonb(), SQLite 3.45+), otherwise "".
     * The cell keeps its "[BLOB-n]" reference; the raw bytes stay in the BLOB cache unchanged.
     */
    static String jsonbPreview(byte[] value) {
        if (value == null || value.length < 2 || !fqlite.blob.Jsonb.isJsonb(value))
            return "";
        try {
            String json = fqlite.blob.Jsonb.toJson(value);
            if (json.length() > JSONB_PREVIEW_CHARS)
                json = json.substring(0, JSONB_PREVIEW_CHARS) + "\u2026";
            return "JSONB " + json;
        } catch (RuntimeException e) {
            return "";
        }
    }

    /**
     * "Sendbird {...}" if the BLOB is a serialized Sendbird message or channel (Base64 JSON,
     * bytes XORed with their position), otherwise "". The raw bytes stay in the BLOB cache.
     */
    static String sendbirdPreview(byte[] value) {
        String json = fqlite.blob.Sendbird.tryJson(value);
        if (json == null)
            return "";
        json = json.strip().replaceAll("\\s*\\R\\s*", " ");
        if (json.length() > JSONB_PREVIEW_CHARS)
            json = json.substring(0, JSONB_PREVIEW_CHARS) + "\u2026";
        return "Sendbird " + json;
    }

    /**
     * "Snappy → text" if the BLOB is Snappy-compressed text (e.g. Firefox LocalStorage values,
     * {@code ls/data.sqlite}), otherwise "". The raw bytes stay in the BLOB cache.
     */
    static String snappyPreview(byte[] value) {
        if (value == null || fqlite.blob.Codecs.detect(value) != fqlite.blob.Codecs.Codec.SNAPPY)
            return "";
        fqlite.blob.Codecs.Unwrapped u = fqlite.blob.Codecs.unwrap(value);
        fqlite.blob.BlobDecoder.PreviewText pt = fqlite.blob.BlobDecoder.previewText(u.data(), 65536);
        if (pt == null)
            return "Snappy (" + u.data().length + " bytes)";
        return "Snappy \u2192 " + (pt.utf16() ? "(UTF-16LE) " : "") + shorten(pt.text());
    }

    /**
     * "deflate → NSManagedObjectModel: 5 entities (A, B, …)" for a binary plist compressed with
     * raw deflate - Core Data writes its model cache ({@code Z_MODELCACHE.Z_CONTENT}) this way as
     * an NSKeyedArchiver archive. Other archives show the compact content. Otherwise "".
     */
    static String deflatePreview(byte[] value) {
        if (value == null || fqlite.blob.Codecs.detect(value) != fqlite.blob.Codecs.Codec.DEFLATE)
            return "";
        fqlite.blob.BlobDecoder.Result r = fqlite.blob.BlobDecoder.decode(value);
        String head = "deflate \u2192 ";
        if (r.value() instanceof java.util.Map<?, ?> m && "NSManagedObjectModel".equals(m.get("$class"))) {
            java.util.List<String> names = new java.util.ArrayList<>();
            if (m.get("NSEntities") instanceof java.util.Map<?, ?> e && e.get("values") instanceof java.util.List<?> l)
                for (Object o : l)
                    if (o instanceof java.util.Map<?, ?> em && em.get("NSEntityName") instanceof String n)
                        names.add(n);
            return shorten(head + "NSManagedObjectModel (Core Data model): " + names.size() + " entities ("
                    + String.join(", ", names) + ")");
        }
        String sum = fqlite.blob.BlobDecoder.summary(r);
        return sum == null ? head + r.format() : shorten(head + sum);
    }

    /**
     * The text if the BLOB is plain printable UTF-8 text (e.g. Firefox LocalStorage values without
     * compression, JSON/XML stored as BLOB), "(UTF-16LE) text" for UTF-16 text, otherwise "".
     * Only the first 64 KiB are checked. The raw bytes stay in the BLOB cache.
     */
    static String textPreview(byte[] value) {
        fqlite.blob.BlobDecoder.PreviewText pt = fqlite.blob.BlobDecoder.previewText(value, 65536);
        if (pt == null || pt.text().isBlank())
            return "";
        return (pt.utf16() ? "(UTF-16LE) " : "") + shorten(pt.text());
    }

    /** one line, at most {@link #JSONB_PREVIEW_CHARS} characters */
    private static String shorten(String text) {
        text = text.strip();
        boolean more = text.length() > 8 * JSONB_PREVIEW_CHARS;
        if (more)
            text = text.substring(0, 8 * JSONB_PREVIEW_CHARS);
        text = text.replaceAll("\\s*\\R\\s*", " ");
        if (text.length() > JSONB_PREVIEW_CHARS || more)
            text = text.substring(0, Math.min(text.length(), JSONB_PREVIEW_CHARS)) + "\u2026";
        return text;
    }

    /**
     * Description of a Chromium-encrypted value, a DPAPI blob or a Core Data reference to an
     * external file (see {@link fqlite.blob.BlobInfo}), otherwise "".
     */
    private String infoPreview(byte[] value) {
        String s = fqlite.blob.BlobInfo.describe(value, job == null ? null : job.path);
        return s == null ? "" : s;
    }

    // -------------------------------------------------------------------------
    // BLOB storage & thumbnail generation
    // -------------------------------------------------------------------------

    private void storeBLOB(List<String> record, int blobcolidx,
                           String tablecelltext, byte[] value, int offsetidx) {
        long hash = -1;
        if (record.get(offsetidx).length() > 2) {
            try {
                hash = Long.parseLong(record.get(offsetidx));
            } catch (NumberFormatException e) {
                System.out.println("Number format exception: compute hash failed ");
            }
        } else {
            hash = blobcolidx;
        }

        String base  = hash + "-" + blobcolidx;
        saveBLOB(base, tablecelltext, value);

    }

    /**
     * Determines the full path (with extension) for a BLOB, stores it in
     * {@code job.bincache}, and returns the path.
     */
    private void saveBLOB(String base, String text, byte[] value) {

        BinaryFormatDetector.BinaryFormat format = BinaryFormatDetector.detect(value);
        BLOBTYPE type = switch (format) {
            case JPEG -> BLOBTYPE.JPG;
            case BIN  -> BLOBTYPE.UNKOWN;
            default   -> BLOBTYPE.valueOf(format.name());
        };
        job.bincache.put(base, new BLOBElement(value, type));
    }

    // -------------------------------------------------------------------------
    // Conversion helpers
    // -------------------------------------------------------------------------

    /**
     * Converts a UTF-8 string to ISO-8859-1 representation.
     *
     * @param s the source string
     * @return converted string, or {@code null} on error
     */
    public static String convertToUTF8(String s) {
        return new String(s.getBytes(StandardCharsets.UTF_8), StandardCharsets.ISO_8859_1);
    }

    /**
     * Converts a byte array value to a semicolon-prefixed StringBuffer entry.
     *
     * @param col   column index (separator is prepended when col > 0)
     * @param en    the SQLite element descriptor
     * @param value the raw bytes
     * @return formatted StringBuffer
     */
    public StringBuffer write(int col, SqliteElement en, byte[] value) {
        StringBuffer val = new StringBuffer();
        if (col > 0) val.append(";");
        val.append(en.toString(value, false, true));
        return val;
    }

    // -------------------------------------------------------------------------
    // Timestamp conversion
    // -------------------------------------------------------------------------

    /**
     * Converts a 64-bit integer string representing various timestamp formats
     * (UNIX seconds/millis/micros/nanos, CFAbsoluteTime seconds/nanos) into a
     * human-readable UTC string.
     *
     * @param time the integer value as a string
     * @return formatted timestamp, or empty string on failure
     */
    public static String int2Timestamp(String time) {
        if (time == null || time.isEmpty() || "null".equals(time)) {
            return "";
        }

        long l;
        try {
            l = Long.parseLong(time);
        } catch (NumberFormatException err) {
            return "";
        }

        if (l > UNIX_MIN_SECONDS && l < UNIX_MAX_SECONDS) {
            return formatEpochSecond(l);
        }
        if (l > MAC_MIN_DATE && l < MAC_MAX_DATE) {
            return formatEpochSecond(MAC_EPOCH_OFFSET + l);
        }
        if (l > MAC_NANO_MIN_DATE && l < MAC_NANO_MAX_DATE) {
            return formatEpochSecond(MAC_EPOCH_OFFSET + l / 1_000_000_000L);
        }
        if (l > UNIX_MIN_DATE && l < UNIX_MAX_DATE) {
            return formatEpochMilli(l);
        }
        if (l > UNIX_MIN_DATE_NANO && l < UNIX_MAX_DATE_NANO) {
            return formatEpochMilli(l / 1_000L);
        }
        if (l > UNIX_MIN_DATE_PICO && l < UNIX_MAX_DATE_PICO) {
            return formatEpochMilli(l / 1_000_000L);
        }
        // WebKit / Chrome: microseconds since 1601-01-01 (Windows FILETIME epoch)
        if (l > WEBKIT_MIN_DATE && l < WEBKIT_MAX_DATE) {
            return formatEpochMilli((l / 1_000L) - (WEBKIT_EPOCH_OFFSET * 1_000L));
        }
        return "";
    }

    /**
     * Konvertiert einen Unix-Timestamp der Form "1682694647.05921500"
     * (Sekunden.Nanosekunden) in eine lesbare Zeitangabe.
     *
     * @param raw  z.B. "1682694647.05921500"
     * @return     z.B. "2023-04-28  17:30:47.059"
     */
    public static String convertTimestamp(String raw) {
        if (raw == null || raw.isBlank())
            return "";

        try {
            String[] parts = raw.split("\\.");

            long seconds = Long.parseLong(parts[0]);
            long nanos   = 0;

            if (parts.length > 1) {
                // Auf 9 Stellen normalisieren (Nanosekunden)
                String nanoPart = String.format("%-9s", parts[1]).replace(' ', '0');
                nanos = Long.parseLong(nanoPart.substring(0, 9));
            }

            Instant instant = Instant.ofEpochSecond(seconds, nanos);
            LocalDateTime dt = LocalDateTime.ofInstant(instant, ZoneId.systemDefault());

            return dt.format(DateTimeFormatter.ofPattern("yyyy-MM-dd  HH:mm:ss.SSS"));

        } catch (NumberFormatException | DateTimeException e) {
            return "invalid timestamp: " + raw;
        }
    }


    private static String formatEpochSecond(long epochSecond) {
        return ZonedDateTime.ofInstant(Instant.ofEpochSecond(epochSecond), getTimestampZone())
                .format(getTimestampFormatter());
    }

    private static String formatEpochMilli(long epochMilli) {
        return ZonedDateTime.ofInstant(Instant.ofEpochMilli(epochMilli), getTimestampZone())
                .format(getTimestampFormatter());
    }

    /**
     * Converts a typed SQLite element value into a {@link TimeStamp}.
     *
     * @param en    element descriptor (determines the integer width)
     * @param value raw bytes from the database
     * @return a {@link TimeStamp}, or {@code null} when the value cannot be parsed
     */
    private TimeStamp timestamp2String(SqliteElement en, byte[] value) {
        try {
            if (en.type == SerialTypes.INT48) {
                long l    = SqliteElement.decodeInt48ToLong(value) / 100;
                long time = MAC_EPOCH_OFFSET + l;
                return new TimeStamp(formatEpochSecond(time), l);

            } else if (en.type == SerialTypes.INT64) {
                long l = ByteBuffer.wrap(value).getLong();
                return new TimeStamp(formatEpochSecond(l), l);

            } else if (en.type == SerialTypes.FLOAT64) {
                double d    = ByteBuffer.wrap(value).getDouble();
                long   time = MAC_EPOCH_OFFSET + (long) d;
                return new TimeStamp(formatEpochSecond(time), d);

            } else if (en.type == SerialTypes.INT32) {
                int  l    = ByteBuffer.wrap(value).getInt();
                long time = MAC_EPOCH_OFFSET + (long) l;
                return new TimeStamp(formatEpochSecond(time), l);
            }
        } catch (Exception err) {
            AppLog.debug("DateTimeException in timestamp2String: " + err.getMessage());
        }
        return new TimeStamp("null", 0);
    }


    // -------------------------------------------------------------------------
    // Hash / export helpers
    // -------------------------------------------------------------------------

    /**
     * Computes a hash over the data columns of a record (skipping the first 5
     * metadata columns).
     */
    public static int computeHash(List<String> record) {
        return record.subList(5, record.size()).hashCode();
    }

    // -------------------------------------------------------------------------
    // Table matching
    // -------------------------------------------------------------------------

    private TableDescriptor matchTable(List<SqliteElement> header) {
        for (TableDescriptor table : job.headers) {
            if (table.getColumntypes().size() != header.size()) continue;

            boolean eq  = true;
            int     idx = 0;
            for (SqliteElement s : header) {
                if (!s.serial.name().equals(table.getColumntypes().get(idx))) {
                    eq = false;
                    break;
                }
                idx++;
            }
            if (eq) return table;
        }
        return null;
    }


    // -------------------------------------------------------------------------
    // Overflow page reading
    // -------------------------------------------------------------------------

    /**
     * Recursively reads all overflow pages that form a linked list starting at
     * {@code pagenumber} and concatenates their payloads.
     * <p>
     * Each overflow page begins with a 4-byte big-endian pointer to the next page
     * (0 = last page), followed by payload bytes.
     *
     * @param job        current recovery job
     * @param pagenumber 0-based page number of the first overflow page
     * @return all overflow payload bytes concatenated
     */
    /**
     * Reads all overflow pages iteratively (cycle-safe, no stack-overflow risk).
     * Replaces the former recursive implementation.
     *
     * @param job        current recovery job
     * @param pagenumber 0-based page number of the first overflow page
     * @return all overflow payload bytes concatenated
     */
    public static byte[] readOverflow(Job job, int pagenumber) {
        List<byte[]>    parts   = new LinkedList<>();
        Set<Integer>    visited = new HashSet<>();
        int             next    = pagenumber;

        while (true) {
            if (next < 0 || next >= job.numberofpages) break;
            if (visited.contains(next)) {
                AppLog.debug("readOverflow: cycle detected at page " + next + " — stopping.");
                break;
            }
            visited.add(next);

            ByteBuffer overflowpage = job.readPageWithNumber(next, job.ps);
            if (overflowpage == null) break;

            overflowpage.position(0);
            int nextRaw = overflowpage.getInt();

            byte[] current = new byte[job.ps - 4];
            overflowpage.position(4);
            overflowpage.get(current, 0, job.ps - 4);
            parts.add(current);

            if (nextRaw == 0) break;
            next = nextRaw - 1;
        }

        if (parts.isEmpty()) return new byte[0];
        int total = parts.stream().mapToInt(b -> b.length).sum();
        byte[] merged = new byte[total];
        int off = 0;
        for (byte[] part : parts) {
            System.arraycopy(part, 0, merged, off, part.length);
            off += part.length;
        }
        return merged;
    }

    /**
     * Iterative equivalent of {@link #readOverflow} — avoids stack-overflow risk
     * for very long overflow chains, and supports WAL-file overflow pages.
     */
    private byte[] readOverflowIterativ(int pagenumber, boolean fromWAL) {
        return readOverflowIterativ(pagenumber, fromWAL, Integer.MAX_VALUE);
    }

    /**
     * Returns true if an overflow payload of {@code overflowBytes} can physically fit into
     * the database. Carved (deleted) records often carry garbage payload lengths; without
     * this check a single bogus record could allocate gigabytes and walk the whole file.
     */
    private boolean plausibleOverflow(long overflowBytes) {
        if (overflowBytes <= 0) return false;
        long capacity = (long) job.numberofpages * (job.ps - 4);
        return overflowBytes <= capacity && overflowBytes < Integer.MAX_VALUE - 2L * job.ps;
    }

    /**
     * Reads an overflow chain, but stops as soon as {@code maxBytes} payload bytes have been
     * collected. The chain length is thus bounded by ceil(maxBytes / (ps-4)) pages instead of
     * following arbitrary (possibly reused or garbage) next-pointers through the whole file.
     */
    /**
     * Reads an overflow chain directly into {@code dest} at {@code destOff}, at most {@code len}
     * bytes. Same traversal as {@link #readOverflowIterativ(int, boolean, int)} (cycle and range
     * checks, {@link #lastOverflowPages}), but without collecting the pages in a list and
     * concatenating them afterwards: for large BLOBs this saves two full copies of the value.
     *
     * @return number of bytes copied (less than {@code len} if the chain ends early)
     */
    private int readOverflowInto(int pagenumber, boolean fromWAL, byte[] dest, int destOff, int len) {
        lastOverflowPages.clear();
        Set<Integer> visited = new HashSet<>();
        int next   = pagenumber;
        int saved  = -1;
        int frame  = -1;
        int copied = 0;
        len = Math.max(0, Math.min(len, dest.length - destOff));

        if (fromWAL) {
            saved = job.wal.wal.position();
            frame = saved / (job.ps + 24) + 1;
        }

        while (copied < len) {
            if (visited.contains(next)) {
                AppLog.debug("readOverflowInto: cycle detected at page " + next + " - stopping.");
                break;
            }
            if (!fromWAL && (next < 0 || next >= job.numberofpages)) {
                AppLog.debug("readOverflowInto: page " + next + " out of range - stopping.");
                break;
            }

            ByteBuffer overflowpage = fromWAL
                    ? job.readWALOverflowPage(frame, next, job.ps, pagenumber)
                    : job.readPageWithNumber(next, job.ps);
            visited.add(next);
            if (!fromWAL)
                lastOverflowPages.add(next);
            if (overflowpage == null) break;

            overflowpage.position(0);
            int nextRaw = overflowpage.getInt();
            next = fromWAL ? nextRaw : nextRaw - 1;

            int n = Math.min(job.ps - 4, len - copied);
            overflowpage.position(4);
            overflowpage.get(dest, destOff + copied, n);
            copied += n;

            boolean more = fromWAL ? (nextRaw > 0) : (next >= 0);
            if (!more) break;
        }

        if (fromWAL && saved > 0) {
            job.wal.wal.position(saved);
        }
        return copied;
    }

    private byte[] readOverflowIterativ(int pagenumber, boolean fromWAL, int maxBytes) {
        lastOverflowPages.clear();
        List<ByteBuffer> parts   = new LinkedList<>();
        long             collected = 0;
        Set<Integer>     visited = new HashSet<>();
        int              next    = pagenumber;
        int              saved   = -1;
        int              frame   = -1;

        if (fromWAL) {
            saved = job.wal.wal.position();
            frame = saved / (job.ps + 24) + 1;
        }

        while (true) {
            ByteBuffer overflowpage;

            if (visited.contains(next)) {
                AppLog.debug("readOverflowIterativ: cycle detected at page " + next + " — stopping.");
                break;
            }
            if (!fromWAL && (next < 0 || next >= job.numberofpages)) {
                AppLog.debug("readOverflowIterativ: page " + next + " out of range — stopping.");
                break;
            }

            if (fromWAL) {
                overflowpage = job.readWALOverflowPage(frame, next, job.ps, pagenumber);
            } else {
                overflowpage = job.readPageWithNumber(next, job.ps);
            }
            visited.add(next);
            if (!fromWAL)
                lastOverflowPages.add(next);

            if (overflowpage == null) break;

            overflowpage.position(0);
            int nextRaw = overflowpage.getInt();
            next = fromWAL ? nextRaw : nextRaw - 1;

            byte[] current = new byte[job.ps - 4];
            overflowpage.position(4);
            overflowpage.get(current, 0, job.ps - 4);
            parts.add(ByteBuffer.wrap(current));
            collected += current.length;
            if (collected >= maxBytes) break;

            boolean more = fromWAL ? (nextRaw > 0) : (next >= 0);
            if (!more) break;
        }

        if (fromWAL && saved > 0) {
            job.wal.wal.position(saved);
        }

        if (parts.isEmpty()) {
            return ByteBuffer.allocate(0).array();
        } else if (parts.size() == 1) {
            return parts.get(0).array();
        } else {
            ByteBuffer full = ByteBuffer.allocate(parts.stream().mapToInt(Buffer::capacity).sum());
            parts.forEach(full::put);
            full.flip();
            return full.array();
        }
    }

    // -------------------------------------------------------------------------
    // Payload length / spill computation
    // -------------------------------------------------------------------------

    /**
     * Computes the total payload length (header + data) from the hex-encoded
     * header string.
     *
     * @param header hex-encoded SQLite record header (without the header-length byte)
     * @return total number of bytes in the record
     */
    public int computePayloadLength(String header) {
        byte[]   bcol   = Auxiliary.decode(header);
        VIntIter columns = VIntIter.wrap(bcol, 1);
        long     pll    = header.length() / 2 + 1;

        while (columns.hasNext()) {
            pll += serialTypeByteLength(columns.nextLong());
        }
        return clampPayload(pll);
    }

    /**
     * Static variant of {@link #computePayloadLength} operating on a hex string.
     */
    public static int computePayloadLengthS(String header) {
        return computePayloadLengthByte(Auxiliary.decode(header), header.length() / 2 + 1);
    }

    /**
     * Computes the payload byte length from raw header bytes plus a pre-calculated
     * header offset.
     */
    public static int computePayloadLengthByte(byte[] bcol, int hoffset) {
        VIntIter columns = new VIntIter(bcol);
        long     pll     = hoffset;
        while (columns.hasNext()) {
            pll += serialTypeByteLength(columns.nextLong());
        }
        return clampPayload(pll);
    }

    /**
     * Largest payload (record) FQLite accepts: SQLite's hard limit SQLITE_MAX_LENGTH is
     * 2^31-1 bytes for a BLOB, a string and a whole row - also with the 64-bit APIs
     * (sqlite3_bind_blob64() etc. only widen the parameter type). A few bytes are kept free
     * because the JVM cannot allocate arrays of exactly Integer.MAX_VALUE elements.
     */
    public static final long MAX_PAYLOAD = Integer.MAX_VALUE - 16L;

    /** payload length as int; impossible lengths (above {@link #MAX_PAYLOAD}) become Integer.MAX_VALUE */
    private static int clampPayload(long pll) {
        return pll < 0 || pll > MAX_PAYLOAD ? Integer.MAX_VALUE : (int) pll;
    }

    /** buffer for a record body of {@code pll} bytes (+ slack for the copy of the local part); null if impossible */
    private byte[] allocPayload(int pll) {
        if (pll < 0 || pll > MAX_PAYLOAD) {
            AppLog.debug("payload length " + pll + " exceeds the SQLite maximum - record skipped.");
            return null;
        }
        try {
            return new byte[pll + 8];
        } catch (OutOfMemoryError e) {
            AppLog.error("Not enough memory for a record of " + pll + " bytes (large BLOB) - record skipped. Start FQLite with a larger -Xmx.");
            return null;
        }
    }

    /** Returns the data byte length for a given SQLite serial type code (64 bit: BLOBs/texts > 1 GiB). */
    private static long serialTypeByteLength(long serialType) {
        if (serialType < 0) return 0;
        if (serialType < 12) {
            switch ((int) serialType) {
                case 1: return 1;
                case 2: return 2;
                case 3: return 3;
                case 4: return 4;
                case 5: return 6;
                case 6: case 7: return 8;
                default: return 0;
            }
        }
        return (serialType % 2 == 0)
                ? (serialType - 12) / 2   // BLOB
                : (serialType - 13) / 2;  // STRING
    }

    /**
     * Computes how many payload bytes fit on the primary B-tree page (before
     * spilling to overflow pages).
     *
     * @param p total payload size
     * @return bytes stored on the primary page
     */
    private int computePayload(int p) {
        int u = job.ps;
        int x = u - 35;
        int m = ((u - 12) * 32 / 255) - 23;
        int k = m + ((p - m) % (u - 4));

        if (p <= x)           return p;
        if (k <= x)           return k;
        return m;
    }


    // -------------------------------------------------------------------------
    // Header / column parsing
    // -------------------------------------------------------------------------

    /**
     * Returns the sum of all column payload lengths for the given hex header string.
     */
    public static int getPayloadLength(String header) {
        int sum = 0;
        List<SqliteElement> cols = toColumns(header);
        for (SqliteElement e : cols) {
            if (e != null) sum += e.getlength();
        }
        return sum;
    }

    /**
     * Converts a hex-encoded header string into a list of {@link SqliteElement}s.
     */
    public static List<SqliteElement> toColumns(String header) {
        return get(decode(header));
    }

    private static SqliteElement[] masterRecordToColumns(String header) {
        if (header.startsWith("07") || header.startsWith("06")) {
            header = header.substring(2);
        }
        return getMaster(decode(header));
    }

    /**
     * Reads {@code headerlength} bytes from {@code buffer} and returns them as a
     * hex string. The buffer position is advanced accordingly.
     */
    public String getHeaderString(int headerlength, ByteBuffer buffer) {
        if (headerlength <= 0) return "";
        byte[] header = new byte[headerlength];
        try {
            buffer.get(header);
        } catch (Exception err) {
            AppLog.debug("getHeaderString error: " + err);
            return "";
        }
        return bytesToHex3(header);
    }

    /**
     * Reads {@code headerlength} bytes from {@code buffer} and parses them into
     * a list of {@link SqliteElement} column descriptors.
     *
     * @param headerlength number of header bytes to read (must be &gt; 0 and &le; 1024)
     * @param buffer       source buffer (position is advanced)
     * @return column list, or {@code null} on error
     * @throws IOException on buffer errors
     */
    public List<SqliteElement> getColumns(int headerlength, ByteBuffer buffer) throws IOException {
        if (headerlength < 0 || headerlength > 1024) return null;

        byte[] header = new byte[headerlength];
        try {
            buffer.get(header);
        } catch (Exception err) {
            AppLog.debug("getColumns error: " + err + " headerlength=" + headerlength
                         + " capacity=" + buffer.capacity());
            return null;
        }
        return get(header);
    }

    private static SqliteElement[] getMaster(byte[] header) {
        int[] columns = readMasterHeaderVarInts(header);
        return (columns == null) ? null : getElements(columns);
    }

    private static List<SqliteElement> get(byte[] header) {
        return getElements(VIntIter.wrap(header, 3));
    }

    private static SqliteElement[] getElements(int[] columns) {
        SqliteElement[] result = new SqliteElement[columns.length];
        for (int i = 0; i < columns.length; i++) {
            result[i] = toSqliteElement(columns[i]);
        }
        return result;
    }

    private static List<SqliteElement> getElements(VIntIter columns) {
        LinkedList<SqliteElement> result = new LinkedList<>();
        while (columns.hasNext()) {
            long type = columns.nextLong();
            if (type > Integer.MAX_VALUE) {
                // BLOB/text of more than ~1 GiB: serial type does not fit into an int
                long len = serialTypeByteLength(type);
                if (len > MAX_PAYLOAD) {
                    columns.setBack();
                    return null;     // impossible length: not a valid record header
                }
                result.add(type % 2 == 0
                        ? new SqliteElement(SerialTypes.BLOB,   StorageClass.BLOB, (int) len)
                        : new SqliteElement(SerialTypes.STRING, StorageClass.TEXT, (int) len));
                continue;
            }
            result.add(toSqliteElement((int) type));
        }
        columns.setBack();
        return result;
    }

    /** Maps a single SQLite serial type code to a (possibly cached) SqliteElement. */
    private static SqliteElement toSqliteElement(int type) {
        switch (type) {
            case 0:  return PRIMKEY;
            case 1:  return INT8;
            case 2:  return INT16;
            case 3:  return INT24;
            case 4:  return INT32;
            case 5:  return INT48;
            case 6:  return INT64;
            case 7:  return FLOAT64;
            case 8:  return CONST0;
            case 9:  return CONST1;
            case 10: case 11: return null;
            default:
                return (type % 2 == 0)
                        ? new SqliteElement(SerialTypes.BLOB,   StorageClass.BLOB, (type - 12) / 2)
                        : new SqliteElement(SerialTypes.STRING, StorageClass.TEXT, (type - 13) / 2);
        }
    }


    // -------------------------------------------------------------------------
    // VarInt reading
    // -------------------------------------------------------------------------

    /**
     * Reads a single unsigned variable-length integer from {@code buffer}.
     * Each byte contributes 7 bits; the MSB signals whether more bytes follow.
     *
     * @param buffer source buffer (position is advanced past the varint)
     * @return decoded integer value
     */
    /**
     * Reads a SQLite varint as a 64-bit value (1-9 bytes; the ninth byte contributes all
     * 8 bits, so negative rowids come out correctly). Use this for rowids and payload
     * lengths - {@link #readUnsignedVarInt} truncates values above 2^31.
     */
    public static long readVarLong(ByteBuffer buffer) {
        long v = 0;
        for (int i = 0; i < 9 && buffer.hasRemaining(); i++) {
            int b = buffer.get() & 0xFF;
            if (i == 8)
                return (v << 8) | b;
            v = (v << 7) | (b & 0x7F);
            if ((b & 0x80) == 0)
                return v;
        }
        return v;
    }

    public static int readUnsignedVarInt(ByteBuffer buffer) {
        byte b     = buffer.get();
        int  value = b & 0x7F;
        int  count = 1;
        while ((b & 0x80) != 0 && count < 9 && buffer.hasRemaining()) {
            b      = buffer.get();
            value  <<= 7;
            value  |= (b & 0x7F);
            count++;
        }
        return value;
    }

    /**
     * Reads all variable-length integers contained in {@code values}.
     *
     * @param values byte array potentially containing multiple packed varints
     * @return array of decoded integer values
     */
    public static int[] readVarInt(byte[] values) {
        int   position  = 0;
        int   limit     = values.length;
        List<Integer> resultlist = new ArrayList<>();

        do {
            if (position < limit) {
                byte b     = values[position++];
                int  value = b & 0x7F;
                int  count = 1;
                while ((b & 0x80) != 0 && position < limit && count < 9) {
                    b      = values[position++];
                    value  <<= 7;
                    value  |= (b & 0x7F);
                    count++;
                }
                resultlist.add(value);
            }
        } while (position < limit);

        return resultlist.stream().mapToInt(Integer::intValue).toArray();
    }

    public static int[] readMasterHeaderVarInts(byte[] values) {
        return Arrays.copyOfRange(readVarInt(values), 0, 5);
    }


    public static int varintHexString2Integer(String s) {
        return readUnsignedVarInt(ByteBuffer.wrap(hexStringToByteArray(s)));
    }

    // -------------------------------------------------------------------------
    // Hex / byte conversion utilities
    // -------------------------------------------------------------------------

    /** Converts a 4-byte integer to a hex string. */
    public static String intToHex(int i) {
        return bytesToHex3(new byte[]{
                (byte) (i >>> 24), (byte) (i >>> 16), (byte) (i >>> 8), (byte) i
        });
    }

    /** @deprecated Use {@link #intToHex(int)} instead. */
    @Deprecated
    public static String Int2Hex(int i) { return intToHex(i); }

    /** Converts a ByteBuffer to its hex-string representation. */
    public static String bytesToHex2(ByteBuffer bb) {
        int limit = bb.limit();
        if (limit <= 0) return null;

        char[] hexChars = new char[limit * 2];
        bb.position(0);
        int counter = 0;
        while (bb.position() < limit) {
            int v = bb.get() & 0xFF;
            hexChars[counter * 2]     = HEX_ARRAY[v >>> 4];
            hexChars[counter * 2 + 1] = HEX_ARRAY[v & 0x0F];
            counter++;
        }
        return new String(hexChars);
    }

    /** Converts a byte array to its hex-string representation. */
    public static String bytesToHex3(byte[] bytes) {
        return bytesToHex2(ByteBuffer.wrap(bytes));
    }

    /** Converts a single byte to a 2-char hex string. */
    public static String byteToHex(byte b) {
        return bytesToHex3(new byte[]{b});
    }

    /**
     * Converts a range of a byte array to a hex string.
     *
     * @param bytes   source array
     * @param fromidx start index (inclusive)
     * @param toidx   end index (exclusive)
     */
    public static String bytesToHex1(byte[] bytes, int fromidx, int toidx) {
        char[] hexChars = new char[(toidx - fromidx) * 2];
        for (int j = fromidx; j < toidx; j++) {
            int v = bytes[j] & 0xFF;
            hexChars[(j - fromidx) * 2]     = HEX_ARRAY[v >>> 4];
            hexChars[(j - fromidx) * 2 + 1] = HEX_ARRAY[v & 0x0F];
        }
        return new String(hexChars);
    }

    /**
     * Decodes a lowercase hex string into a byte array.
     * The string length must be even.
     *
     * @param s even-length hex string
     * @return decoded byte array
     */
    public static byte[] hexStringToByteArray(String s) {
        int    len  = s.length();
        byte[] data = new byte[len / 2];
        for (int i = 0; i < len; i += 2) {
            data[i / 2] = (byte) ((Character.digit(s.charAt(i), 16) << 4)
                                  + Character.digit(s.charAt(i + 1), 16));
        }
        return data;
    }

    /**
     * Decodes a lowercase hex string into a byte array.
     *
     * @deprecated Use {@link #hexStringToByteArray(String)} instead.
     */
    @Deprecated
    public static byte[] decode(String s) {
        return hexStringToByteArray(s);
    }

    /**
     * Converts a 2-character hex string to its integer page-type value.
     * Delegates to {@link #getPageType(String)}.
     */
    public static int twoByteBufferToInt(ByteBuffer b) {
        byte[] ret = new byte[]{0, 0, b.get(), b.get()};
        return ByteBuffer.wrap(ret).getInt();
    }

    /** @deprecated Use {@link #twoByteBufferToInt(ByteBuffer)} instead. */
    @Deprecated
    public static int TwoByteBuffertoInt(ByteBuffer b) { return twoByteBufferToInt(b); }

    // -------------------------------------------------------------------------
    // ASCII / text helpers
    // -------------------------------------------------------------------------

    /**
     * Extracts the printable ASCII portion of a hex dump string, replacing
     * non-printable bytes with '.'.
     */
    public static String hex2ASCII(String hex) {
        hex = hex.replace("..", "");

        int    idx  = hex.indexOf("] ");
        String tail = hex.substring(idx + 2);

        int gtIdx = hex.indexOf(">");
        if (gtIdx > 0) {
            tail = hex.substring(gtIdx + 1);
        }

        return hexToPrintableAscii(tail);
    }

    /** Converts a raw hex string to printable ASCII, replacing non-printables with '.'. */
    public static String hex2ASCII_v2(String hex) {
        return hexToPrintableAscii(hex);
    }

    private static String hexToPrintableAscii(String hex) {
        StringBuilder output = new StringBuilder();
        for (int i = 0; i < hex.length(); i += 2) {
            char next = (char) Integer.parseInt(hex.substring(i, i + 2), 16);
            output.append((next > 31 && next < 127) ? next : '.');
        }
        return output.toString();
    }

    // -------------------------------------------------------------------------
    // OS detection
    // -------------------------------------------------------------------------

    public static boolean isWindowsSystem() {
        return System.getProperty("os.name").contains("Windows");
    }

    public static boolean isMacOS() {
        return System.getProperty("os.name").contains("Mac");
    }

    // -------------------------------------------------------------------------
    // BLOB disk I/O
    // -------------------------------------------------------------------------

    /**
     * Writes a cached BLOB entry to disk at the given path.
     *
     * @param job  current recovery job (provides the binary cache)
     * @param path target file path (also used as cache key)
     * @return {@code true} on success, {@code false} on any error
     */
    public static boolean writeBLOB2Disk(Job job, String path) {
        try {
            BLOBElement e = job.bincache.get(path);
            try (BufferedOutputStream buffer =
                         new BufferedOutputStream(new FileOutputStream(path))) {
                buffer.write(e.binary);
            }
            return true;
        } catch (Exception err) {
            AppLog.debug("writeBLOB2Disk error for " + path + ": " + err.getMessage());
            return false;
        }
    }

    // -------------------------------------------------------------------------
    // Entropy
    // -------------------------------------------------------------------------

    /**
     * Calculates the Shannon entropy (bits per byte) of the given byte array.
     *
     * @param input byte array to measure
     * @return entropy in bits per byte, or 0.0 for empty input
     */
    public static double entropy(byte[] input) {
        if (input.length == 0) return 0.0;

        int[] charCounts = new int[256];
        for (byte b : input) charCounts[b & 0xFF]++;

        double entropy = 0.0;
        for (int count : charCounts) {
            if (count == 0) continue;
            double freq = (double) count / input.length;
            entropy -= freq * (Math.log(freq) / Math.log(2));
        }
        return entropy;
    }

    // -------------------------------------------------------------------------
    // Index pattern helpers
    // -------------------------------------------------------------------------

    /**
     * Creates and attaches a matching {@link HeaderPattern} to the given
     * {@link IndexDescriptor}.
     *
     * @param id the index descriptor to configure
     */
    public static void addHeadPattern2Idx(IndexDescriptor id) {
        HeaderPattern  pattern = new HeaderPattern();
        pattern.addHeaderConstraint(id.columnnames.size() + 1, id.columnnames.size() + 1);

        for (String coltype : id.columntypes) {
            switch (coltype) {
                case "INT":     pattern.add(new IntegerConstraint(false)); break;
                case "TEXT":    pattern.addStringConstraint();             break;
                case "BLOB":    pattern.addBLOBConstraint();               break;
                case "REAL":    pattern.addFloatingConstraint();           break;
                case "NUMERIC": pattern.addNumericConstraint();            break;
                default:
                    AppLog.debug("Unknown column type in index pattern: " + coltype);
            }
        }
        id.hpattern = pattern;
    }

    // -------------------------------------------------------------------------
    // Miscellaneous
    // -------------------------------------------------------------------------

    /** Returns {@code true} if {@code tblname} refers to a virtual-table shadow table. */
    private boolean isVirtualTable(String tblname) {
        int p = tblname.indexOf("_node");
        if (p > 0) {
            return job.virtualTables.containsKey(tblname.substring(0, p));
        }
        return false;
    }

    /** Returns the N-th zero-based occurrence of {@code ch} in {@code str}, or -1. */
    public static int findNthOccur(String str, char ch, int N) {
        int occur = 0;
        for (int i = 0; i < str.length(); i++) {
            if (str.charAt(i) == ch && ++occur == N) return i;
        }
        return -1;
    }

    static boolean contains(ByteBuffer bb, String searchText) {
        return new String(bb.array()).contains(searchText);
    }

    /** Prints the current stack trace to the application log. */
    public static void printStackTrace() {
        StackTraceElement[] elements = Thread.currentThread().getStackTrace();
        StringBuilder sb = new StringBuilder("Stack trace:\n");
        for (int i = 1; i < elements.length; i++) {
            StackTraceElement s = elements[i];
            sb.append("\tat ").append(s.getClassName()).append(".")
                    .append(s.getMethodName()).append("(")
                    .append(s.getFileName()).append(":").append(s.getLineNumber()).append(")\n");
        }
        AppLog.debug(sb.toString());
    }

    // -------------------------------------------------------------------------
    // Private buffer utility
    // -------------------------------------------------------------------------

    /** Copies the entire backing array of a ByteBuffer into a fresh byte[]. */
    private byte[] copyBufferToArray(ByteBuffer buffer) {
        byte[] result = new byte[job.ps];
        for (int i = 0; i < job.ps; i++) {
            result[i] = buffer.get(i);
        }
        return result;
    }

    /**
     * Parst einen Hex-Dump im klassischen Format
     *   "XXXXXXXX  HH HH HH ...  |ASCII|"
     * und gibt die rohen Bytes zurück.
     *
     * Funktioniert mit der Ausgabe von HexDump.dump() sowie
     * mit den meisten anderen Standard-Hex-Dump-Formaten.
     */
    public static byte[] fromHexDump(String hexDump) {
        java.util.List<Byte> bytes = new java.util.ArrayList<>();

        for (String line : hexDump.split("\\R")) {       // \\R = alle Zeilenenden
            // Offset-Teil (bis zum ersten Leerzeichen nach der Adresse) abschneiden
            int hexStart = line.indexOf(' ');
            if (hexStart < 0) continue;

            // Alles ab dem '|' (ASCII-Sidebar) ignorieren
            int sidebarPos = line.indexOf('|');
            String hexPart = sidebarPos >= 0
                    ? line.substring(hexStart, sidebarPos)
                    : line.substring(hexStart);

            // Alle Hex-Paare (genau 2 Hex-Ziffern) extrahieren
            java.util.regex.Matcher m =
                    java.util.regex.Pattern.compile("\\b([0-9A-Fa-f]{2})\\b")
                            .matcher(hexPart);
            while (m.find()) {
                bytes.add((byte) Integer.parseInt(m.group(1), 16));
            }
        }

        // List<Byte> → byte[]
        byte[] result = new byte[bytes.size()];
        for (int i = 0; i < result.length; i++) result[i] = bytes.get(i);
        return result;
    }

}
