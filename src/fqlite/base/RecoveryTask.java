package fqlite.base;

import java.nio.ByteBuffer;
import java.util.*;

import fqlite.descriptor.AbstractDescriptor;
import fqlite.descriptor.IndexDescriptor;
import fqlite.descriptor.TableDescriptor;
import fqlite.log.AppLog;
import fqlite.pattern.SerialTypeMatcher;
import fqlite.types.CarverTypes;
import fqlite.util.Auxiliary;
import fqlite.util.SQLitePageAnalyzer;
import javafx.collections.FXCollections;
import javafx.collections.ObservableList;

/**
 * This class represents a recovery task.
 * Since FQLite supports concurrent search
 * in databases this class implements the interface Runnable.
 *
 * @author pawlaszc
 *
 */
public class RecoveryTask implements Runnable {

	public int pagesize;
	public long offset;
	public ByteBuffer buffer;
	public BitSet visit;
	public static List<AbstractDescriptor> tables = new LinkedList<>();
	public int pagenumber;
	private final Job job;
	private final Auxiliary ct;
	private boolean freeList;
	private boolean orphan = false;
	/** collect mode: only the live cells of this index are read */
	private String collectTable = null;
	private List<DataRow> collect = null;

	/**
	 * Constructor method.
	 *
	 * @param offset the position to start recovery from
	 * @param pagenumber number of the page in the database
	 * @param pagesize size of the page
	 */
	public RecoveryTask(Auxiliary ct, Job job, long offset, int pagenumber, int pagesize, boolean freeList) {


		if (job.size < offset) {
			AppLog.debug("RecoveryTask: offset " + offset + " exceeds file size " + job.size + " — task skipped.");
			throw new IllegalArgumentException("offset " + offset + " exceeds file size " + job.size);
		}

		this.job = job;
		this.pagesize = pagesize;
		this.offset = offset;
		this.pagenumber = pagenumber;
		this.ct = ct;
		this.freeList = freeList;
		visit = new BitSet(pagesize);
	}

	/**
	 * Collect mode: reads only the live cells (cell pointer array) of an index page and adds the
	 * regular records of index {@code table} to {@code sink}. Nothing is carved and nothing is
	 * added to the result lists - used to load the live entries of an index whose loading was
	 * deferred). The records are read by exactly the same code
	 * as in the normal scan.
	 */
	public RecoveryTask(Auxiliary ct, Job job, long offset, int pagenumber, int pagesize, String table, List<DataRow> sink) {
		this(ct, job, offset, pagenumber, pagesize, false);
		this.collectTable = table;
		this.collect = sink;
	}

	/**
	 * This method is called to recover regular data records from the start of a database page.
	 *
	 * @return 0 if successful
	 */
	public int recover() {

		boolean withoutROWID = false;
		int fbstart = -1;
		/* Lighthouse database without carving: freelist pages hold deleted data only */
		if (freeList && job.skipCarving)
			return 0;
		/* page not assigned by any b-tree and not part of the free list -> orphaned page */
		orphan = !freeList && pagenumber > 1 && job.pages[pagenumber] == null;
		if (orphan)
			job.orphanPages.add(pagenumber);

		try {

			AppLog.debug("Offset in recover()::" + offset);

			/* read the db page into buffer */
			buffer = job.readDBPageWithOffset(offset, pagesize);
			/* convert byte array into a string representation */
			if (null == buffer)
				return -1;
			String content = Auxiliary.bytesToHex2(buffer);

			// offset 0
			buffer.position(0);

			/* check type of the page by reading the first two bytes */
			int type = Auxiliary.getPageType(Objects.requireNonNull(content));

			/* mark bytes as visited */
			visit.set(0, 2);

			/* first page -> we need to check from offset 100 */
			if(offset == 0 || offset == 100){

				/* check type of the page by reading the first two bytes */
				type = Auxiliary.getPageType(content);

				/* mark bytes as visited */
				visit.set(0,102);

			}


			/* component page was dropped */

			/*
			 * Tricky thing, since a zero page type has normally two possible reasons:
			 *
			 * reason 1:
			 *
			 * It is a dropped page.
			 * We have to carve for deleted cells, but without cell pointers, cause this list
			 * is dropped too or is damaged.
			 *
			 * reason 2:
			 *
			 * It is an overflow page -> skip it!
			 */
			if (type == 0) {
				if (collect != null)
					return 0;            // collect mode: no live cells on this page

				/* if page was dropped - because of a DROP TABLE command - first 8 Bytes are zero-bytes */
				buffer.position(0);
				int checksum = buffer.getInt();
				/* was page dropped? */
				if (checksum == 0 || job.freelistTrunks.contains(pagenumber))
				{
					/* no overflow page -> carve for data records - we do our best! ;-)*/
					carve(content,null);
				}
				/* Otherwise, it seems to be an overflow page; however, that is not 100% safe. */

				/* we have to leave in any case */
				return 0;
			}

			/* skip unknown page types */

			// no leaf page -> skip this page
			if (type < 0) {
				AppLog.debug("No Data page. " + pagenumber);
				return -1;
			}
			else if(type == 5){
				AppLog.debug("Inner Table page (only references no data). Page:" + pagenumber);


				if(pagenumber == 1)
					return 0;
			}
			else if (type == 10 || type == 2) {
				AppLog.debug("Index page " + pagenumber);
				// note: WITHOUT ROWID tables are saved here.
				withoutROWID=true;
			} else {
				AppLog.debug("Data page " + pagenumber + " Offset: " + offset);

			}

			/* regular leaf page with data */
			// hx8 or hxD
			if (type == 8 || type == 13)
			{
				// offset 1-2 let us find the first free block offset for carving
				byte[] fboffset = new byte[2];
				buffer.position(1);
				buffer.get(fboffset);

				// Note: The two-byte integer at offset 1 of the page gives the start of the first free block
				// on the page, or is zero if there are no free blocks.
				// A free block marks an area between 2 normal cells (that was removed, for example)
				// every byte before the cell content region (on offset 5) is no part of the freeblock!!!

				ByteBuffer firstfb = ByteBuffer.wrap(fboffset);
				fbstart = Auxiliary.TwoByteBuffertoInt(firstfb);

			}

			int columns = 1;
			boolean firstColumnIsROWID = false;

			// found Data-Page - determine number of cell pointers at offset 3-4 of this page
			byte[] cpn = new byte[2];
			buffer.position(3);
			buffer.get(cpn);

			// get start pointer for the cell content region
			byte[] ccr = new byte[2];
			buffer.position(5);
			buffer.get(ccr);

			/* mark as visited */
			visit.set(2, 8);

			ByteBuffer size = ByteBuffer.wrap(cpn);
			int cp = Auxiliary.TwoByteBuffertoInt(size);

			AppLog.debug(" number of cells: " + cp + " type of page " +  type);
			if (collect == null)
				job.numberofcells.addAndGet(cp);
			if (0 == cp)
				AppLog.debug(" Page seems to be dropped. No cell entries.");

			// interior pages (2, 5) have a 12-byte header: + right-most child pointer
			boolean interior = type == 2 || type == 5;
			int pageheaderend = (interior ? 12 : 8) + (cp * 2);
			visit.set(0, pageheaderend);

			boolean celltower_table = false;

			/* first, add component name if known */
			if (null != job.pages[pagenumber]) {

				AbstractDescriptor ad = job.pages[pagenumber];
				if (ad instanceof TableDescriptor) {
					TableDescriptor td = (TableDescriptor) ad;
					columns = td.numberOfColumns();
					if (td.ROWID && td.rowidcolumn != null)
						if (td.rowidcolumn.equals(td.columnnames.get(0))){
							firstColumnIsROWID = true;
						}

					if(td.celltower_analysis){
						celltower_table = true;
					}

				}



			}

			// List, not LinkedList: holds DataRow.line(), which is now
			// ArrayList-backed for the dominant readRecord() path (see
			// DataRow.java) — keep the declared type as the interface so it
			// accepts that without a cast.
			List<String> record;

			/*
			 * scan of Freeblock list
			 */
			if (!job.skipCarving && fbstart > pageheaderend  && fbstart <  job.ps) {
				boolean goon = false;

				do {
					// go to next free block
					buffer.position(fbstart);

					// read the next 2 bytes -> this value represents the length of the
					// freeblock. Remember: The maximum size of a database page is 64kb (2^16 bytes)
					int next = Auxiliary.TwoByteBuffertoInt(buffer);

					// Note: The third and fourth bytes of each freeblock form a big-endian integer, which is the size of the freeblock in bytes.
					// including the 4-byte header
					int freeblocksize = Auxiliary.TwoByteBuffertoInt(buffer);
					freeblocksize-=2;
					int remaining = freeblocksize;
					int pos = 0;

					if(freeblocksize <= 0)
						break;

					byte[] freeblock = new byte[freeblocksize];

					// [  PLL |  ROWID | HeadLength | serialtype col1  | serialtype col2 | serialtype col3 ... | Data
					// all values are varint-values
					// in some rare cases - when ROWID is 1 byte, PLL is one byte, headerlength is 1 byte -> the serialtype info for the first column is overwritten
					// during the removal of the record

					try {

						buffer.get(freeblock);

						boolean go = false;

						// slice from index 0 to index number of columns - 1 - since 1st column is probably overwritten
						byte[] slice = Arrays.copyOfRange(freeblock, 0, (columns - 1));
						int data_length = Auxiliary.computePayloadLengthByte(slice, 0);

						if (data_length == 0) {
							break;
						}

						/*
						 * Which bytes did the freeblock header [next(2)][size(2)] overwrite? Usually
						 * payload length + rowid + header length + the 1st serial type (all 1 byte).
						 * With a 2-byte rowid (>= 128) or payload length only the first three are
						 * lost and the 1st serial type (00 for an INTEGER PRIMARY KEY) survives as
						 * freeblock[0]. Assumed whenever freeblock[0] is 00 and the record fits into the freeblock
						 * (otherwise 00 would have to be a NULL in the 2nd column).
						 */
						boolean firstTypeSurvived = false;
						if (firstColumnIsROWID && freeblock[0] == 0 && freeblock.length >= columns) {
							int dlA = Auxiliary.computePayloadLengthByte(Arrays.copyOfRange(freeblock, 0, columns), 0);
							int fbTotal = freeblocksize + 2;                 // size field (incl. 4-byte header)
							int lenA = 4 + columns + dlA;                    // record if the 1st serial type survived

							// (a freeblock may hold several merged cells, so the record only has to fit)
							if (lenA <= fbTotal) {
								firstTypeSurvived = true;
								data_length = dlA;
							}
						}
						leave:
						do {
							if (!firstColumnIsROWID)
								break leave;

							remaining = remaining - 4 - data_length;

							// reconstruct the original header with the missing 1st column
							final boolean typeSurvived = firstTypeSurvived;
							firstTypeSurvived = false;                       // later rounds: regular case
							// payload length = header (length byte + one byte per column) + content, as varint
							byte[] plv = varint(columns + 1 + data_length);
							ByteBuffer recover = ByteBuffer.allocate(freeblock.length + plv.length + 3);
							int h = pos;
							recover.put(h, plv);                            // payload length
							h += plv.length;
							recover.put(h++, (byte) 0);                      // rowid (overwritten, placeholder)
							recover.put(h++, (byte) (columns + 1));          // header length
							if (!typeSurvived)
								recover.put(h++, (byte) 0);                  // wiped 1st serial type: INTEGER PRIMARY KEY = 00
							recover.put(h, freeblock);                       // the rest of the cell

							DataRow dr = ct.readRecord(pos, recover, pagenumber, null, Integer.MAX_VALUE, withoutROWID, Global.REGULAR_DB_FILE, -1,null);

							if (dr == null) {
								go = false;
								break;
							}
							record = dr.line();

							// update status column -> this is a dropped record
							record.set(3, Global.DELETED_RECORD_IN_PAGE);

							// compute the correct offset for this match
							long match_offset = +(pagenumber - 1) * pagesize + fbstart;
							record.set(4, "" + match_offset);
							// the rowid was overwritten by the freeblock header (00 is only a placeholder)
							if ("0".equals(record.get(2))) {
								record.set(2, "-1");
								if (record.size() > 5 && "0".equals(record.get(5)))
									record.set(5, "");                       // INTEGER PRIMARY KEY = rowid
							}

							/* add record to result set */
							if (!record.isEmpty()) {
								visit.set(fbstart,fbstart + 4 + data_length);
								updateResultSet(dr);
							}

							/* only if there are at least 6 bytes remain -> go for an additional round */
							if (remaining > 5) {
								// Is there another removed record in the remaining bytes?
								go = true;
								byte[] rm = new byte[remaining];
								int savedPos = recover.position();
								next = Auxiliary.TwoByteBuffertoInt(recover);
								recover.position(savedPos);
								int sz = Auxiliary.TwoByteBuffertoInt(recover);
								recover.position(savedPos + 4);
								recover.get(rm, 0, remaining - 4);
								ByteBuffer rest = ByteBuffer.wrap(rm);
								data_length = Auxiliary.computePayloadLengthByte(slice, 0);
								freeblock = rm;
							} else
								go = false;

						}
						while (go) ;

					}catch(Exception error){
						goon = false;
						continue;
					}

					if (next > 0 && next < job.ps) {
						fbstart = next;
						goon = true;
					} else
						goon = false;

				}
				while(goon);


			}



			/*
			 * STEP 2:
			 *
			 * Cell pointer array scan (if possible)
			 *
			 */
			int last = 0;

			// interior index page: only an index or a WITHOUT ROWID table (or a freelist/unassigned page) owns one
			AbstractDescriptor owner = job.pages[pagenumber];
			boolean indexTree = owner == null || owner instanceof IndexDescriptor || !owner.ROWID;

			/* go on with the cell pointer array */
			for (int i = 0; i < cp; i++) {

				// address of the next cell pointer
				byte[] pointer = new byte[2];
				if (interior)
					buffer.position(12+2*i);
				else
					buffer.position(8+2*i);
				buffer.get(pointer);
				ByteBuffer celladdr = ByteBuffer.wrap(pointer);
				int celloff = Auxiliary.TwoByteBuffertoInt(celladdr);

				if (offset == 100){
					celloff-=100;
				}

				if (last > 0) {
					if (celloff == last) {
						continue;
					}
				}
				last = celloff;

				String hls = Auxiliary.Int2Hex(celloff); // Integer.toHexString(celloff);
				AppLog.debug(pagenumber + " -> " + celloff + " " + "0" + hls);



				/*
				 * Anti-forensics: a manipulated cell pointer (0, inside the page header / pointer
				 * array, or at the very end of the page) must not abort the whole page - previously
				 * the resulting exception skipped all following cells AND the carving of the page.
				 * Invalid pointers are skipped; the unreferenced cells are found by carving (STEP 3).
				 */
				int pointerArrayEnd = (interior ? 12 : 8) + 2 * cp;
				if (celloff < pointerArrayEnd || celloff > pagesize - 4) {
					AppLog.info("Possible manipulation: invalid cell pointer " + celloff + " (cell " + i
							+ ") on page " + pagenumber + " - skipped.");
					continue;
				}

				/*
				 * Interior index page: in an index b-tree (index or WITHOUT ROWID table) the
				 * interior cells hold records too, after the 4-byte left child pointer.
				 */
				if (type == 2) {
					if (!indexTree)
						break;   // page assigned to a rowid table (wrong assignment): its cells are carved below
					visit.set(celloff, celloff + 4);
					celloff += 4;
				}

				DataRow row;
				try {
					row = ct.readRecord(celloff, buffer, pagenumber, visit, Integer.MAX_VALUE, withoutROWID,Global.REGULAR_DB_FILE,-1,null);
				} catch (RuntimeException ex) {
					AppLog.info("Possible manipulation: cell at offset " + celloff + " on page " + pagenumber
							+ " could not be read (" + ex.getClass().getSimpleName() + ") - skipped.");
					continue;
				}


				// add new line to output
				if (null != row && row.line().size() > 0) {

					record = row.line();

					/*
					 * An intact cell on a freelist leaf page belongs to a dropped table (or to freed
					 * pages of a live table). It must not be reported as a regular record: the page
					 * was released, so mark it as freelist entry.
					 */
					if (freeList && record.size() > 3 && Global.REGULAR_RECORD.equals(record.get(3)))
						record.set(3, Global.FREELIST_ENTRY);

					/*
					 * Orphaned table leaf page (not reachable via any b-tree, see Job.scan()): the
					 * cells are intact live records - the "unknown page" path of readRecord() would
					 * label them as freelist entries.
					 */
					if (orphan && record.size() > 3 && Global.FREELIST_ENTRY.equals(record.get(3)))
						record.set(3, Global.REGULAR_RECORD);


					int p;

					// check for fts3/4 tables
					if ((p = record.getFirst().indexOf("_content")) > 0)
					{
						String rc = record.getFirst();
						String tbln = rc.substring(0, p);
						if (job.virtualTables.containsKey(tbln))
						{
							TableDescriptor tds = job.virtualTables.get(tbln);
							if (tds.modulname.equals("fts4")|| tds.modulname.equals("fts3"))
							{
								// take the columns and create a record for the virtual table
								LinkedList<String> ftsrecord = new LinkedList<>();

								ftsrecord.add(tbln + "");  // start a new row for the virtual component
								ftsrecord.add("");
								ftsrecord.add("");
								ftsrecord.add("");
								ftsrecord.add("");

								/**
								 * The leftmost column of the "%_content" table is an INTEGER PRIMARY KEY
								 * field named "docid". Following this is one column for each column of
								 * the FTS virtual table as declared by the user, named by prepending the
								 * column name supplied by the user with "cN", where N is the index of the
								 * column within the table, numbered from left to right starting with 0.
								 * Data types supplied as part of the virtual table declaration are not
								 * used as part of the %_content table declaration.
								 */
								for(int ii = 6; ii < record.size(); ii++) {

									ftsrecord.add(record.get(ii));
								}

								DataRow ftsrow = new DataRow(ftsrecord,row.hexdump());
								updateResultSet(ftsrow);

							}
						}
					}

					// rtree virtual table
					if ((p = record.getFirst().indexOf("_node")) > 0)
					{
						String rc = record.getFirst();
						String tbln = rc.substring(0, p);
						if (job.virtualTables.containsKey(tbln))
						{
							TableDescriptor tds = job.virtualTables.get(tbln);

							/* we use the xxx_node shadow component to construct the
							 * virtual component
							 * skip the first information -> go directly to the 5th element
							 * of the data record line, i.e. go to the BLOB with the row data
							 */

							String data = record.get(6);  //rc.substring(pp+1);
							int endofprefix = data.indexOf("] ");
							if (endofprefix > 0)
								data = data.substring(endofprefix+2);

							/* transform String data into a byte array */
							byte[] binary = Auxiliary.decode(data);
							ByteBuffer bf = ByteBuffer.wrap(binary);

							bf.rewind();

							/* Need at least 4 bytes: 2 for the skipped header + 2 for entries count */
							if (bf.remaining() < 4) {
								AppLog.debug("rtree _node BLOB too short (" + bf.remaining() + " bytes) — skipping.");
								continue;
							}

							/* skip the first two bytes */
							bf.getShort();

							/* first get the total number of entries for this rtree branch */
							int entries = bf.getShort();

							AppLog.debug("Virtual Table "+ tbln + " entries: " + entries);

							/* create a new line for every data row */
							while(entries > 0)
							{
								LinkedList<String> rtreerecord = new LinkedList<>();

								rtreerecord.add(tbln + "");
								rtreerecord.add("".intern());
								rtreerecord.add("".intern());
								rtreerecord.add("".intern());
								rtreerecord.add("".intern());

								// The first column is always a 64-bit signed integer primary key.
								try {
									long primarykey = bf.getLong();
									rtreerecord.add(String.valueOf(primarykey));
								}
								catch(Exception err){
									rtreerecord.add("null");
									entries--;
									continue;
								}

								int number = tds.columnnames.size() - 1;

								while (number > 0)
								{
									try {
										if (bf.limit() - bf.position() >= 4)
										{
											float rv = bf.getFloat();
											rtreerecord.add(String.valueOf(rv));
										}
										number--;
									}catch(Exception err){
										AppLog.debug("rtree column read error at number=" + number + ": " + err.getMessage());
										number--;
									}
								}

								entries--;
								DataRow rtreerow = new DataRow(rtreerecord,row.hexdump());
								updateResultSet(rtreerow);

							}


						}

					}


					DataRow freelist = new DataRow(record,row.hexdump());
					updateResultSet(freelist);
				}

			} // end of for - cell pointer

			/* collect mode: only the live cells are needed */
			if (collect != null)
				return 0;

			if(celltower_table) {
				return 0;
			}

			/*
			 * STEP 3:

			 * Scan unallocated space between the header and  the cell
			 * content region
			 *
			 */

			/* before we go to the free blocks and gaps, let us first check the area between the header and
			   the start byte of the cell content region */

			buffer.position(pageheaderend);


			/*
			 * STEP 4:
			 * If there are still gaps, go for it and carve it
			 *
			 */


			if(job.pages[pagenumber]!=null && job.pages[pagenumber].getName().equals("sqlite_master"))
				return 0;

			if(offset != 100)
				carve(content,null);

		} catch (Exception err) {
			err.printStackTrace();
			return -1;
		}

		return 0;
	}


	/**
	 *
	 * @param row
	 */
	private void updateResultSet(DataRow row)
	{
		// called concurrently by all worker threads: the backing lists are plain (non thread-safe)
		// ArrayLists and containsKey()/put() is a check-then-act race → lost rows / corrupt lists
		synchronized (job.resultlist) { updateResultSet0(row); }
	}

	private void updateResultSet0(DataRow row)
	{
		int empty_columns = 0;

		/* collect mode: keep the live entries of the requested index only */
		if (collect != null) {
			List<String> l = row.line();
			if (l.size() > 3 && collectTable.equals(l.getFirst()) && Global.REGULAR_RECORD.equals(l.get(3)))
				collect.add(row);
			return;
		}

		/* live entry of an index whose live entries are loaded on demand: not kept (the
		   table itself is created, so it is shown with its deleted entries) */
		if (job.isLiveIndexRowDeferred(row.line())) {
			String name = row.line().getFirst();
			job.resultlist.computeIfAbsent(name, k -> javafx.collections.FXCollections.observableArrayList());
			job.hexdumplist.computeIfAbsent(name, k -> javafx.collections.FXCollections.observableArrayList());
			job.countDeferredLiveRow(row.line());
			return;
		}

		// entry for table name already exists
		if (job.resultlist.containsKey(row.line().getFirst()))
		{
			ObservableList<ObservableList<String>> tablelist = job.resultlist.get(row.line().getFirst());
			tablelist.add(job.stringPool.row(row.line()));  // add row

			// save the original hex-values of a table row separately to a different list
			ObservableList<ObservableList<byte[]>> hexlist = job.hexdumplist.get(row.line().getFirst());
			hexlist.add(CompactList.hexRow(row.hexdump()));
		}

		// create a new dataset since the table name occurs for the first time
		else {
			ObservableList<ObservableList<String>> tablelist = FXCollections.observableArrayList();
			tablelist.add(job.stringPool.row(row.line()));  // add row
			job.resultlist.put(row.line().getFirst(),tablelist);

			ObservableList<ObservableList<byte[]>> hexlist = FXCollections.observableArrayList();
			hexlist.add(CompactList.hexRow(row.hexdump()));
			job.hexdumplist.put(row.line().getFirst(),hexlist);
		}
	}

	/**
	 * Quick lookup. Does a given hex-string start with Zeros?
	 * @param s the String to check
	 * @return true if zero bytes could be found
	 */
	static boolean allCharactersZero(String s) {
		if (!s.startsWith("0000"))
			return false;

		int n = s.length();
		for (int i = 1; i < n; i++)
			if (s.charAt(i) != s.charAt(0))
				return false;

		return true;
	}

	/**
	 * Check the BitSet for gaps, i.e. regions we still have to carve.
	 *
	 * @return list with gaps inside.
	 */
	/** SQLite varint encoding of a non-negative value */
	private static byte[] varint(long v) {
		if (v < 0x80)
			return new byte[]{(byte) v};
		java.io.ByteArrayOutputStream out = new java.io.ByteArrayOutputStream();
		int n = 0;
		byte[] tmp = new byte[9];
		while (v > 0 && n < 9) {
			tmp[n++] = (byte) (v & 0x7F);
			v >>>= 7;
		}
		for (int i = n - 1; i >= 0; i--)
			out.write(i > 0 ? (tmp[i] | 0x80) : tmp[i]);
		return out.toByteArray();
	}

	public LinkedList<Gap> findGaps() {
		LinkedList <Gap> gaps = new LinkedList<Gap>();

		int from = 0;

		/* Are there any regions left in the page? */
		for (int i = 0; i < pagesize; i++) {

			if (!visit.get(i)) {
				from = i;

				int to = i;

				/* Pre-increment guard: stop before pagesize to avoid out-of-bounds */
				while (i + 1 < pagesize && !visit.get(i + 1)) {
					i++;
					to++;
				}

				if (to - from >= 4) {

					/* check for zero bytes */
					boolean isNull = false;
					if (from < buffer.limit() && buffer.get(from) == 0) {
						isNull = true;
						for (int index = from; index < to && index < buffer.limit(); index++) {
							if (0 != buffer.get(index))
								isNull = false;
						}
					}
					// skip NULL-Byte areas - mark as visited
					if (isNull)
						visit.set(from, to);
					else {
						Gap g = new Gap(from, to);
						if (!gaps.contains(g))
							AppLog.debug("ohne match : " + (job.ps * (pagenumber - 1) + from) + " - "
										 + (job.ps * (pagenumber - 1) + to) + " Bytes");
						gaps.add(g);
					}
				}
				from = i;

			}

		} // end of finding gaps in BitSet


		return gaps;
	}


	/**
	 * This method is called to carve a data page for records.
	 *
	 * @param content page content as a hex-string
	 */
	public void carve(String content, Carver crv) {
		/* Lighthouse database: no search for deleted records (see Job.decideCarving) */
		if (job.skipCarving)
			return;

		Carver c = crv;

		if (null == c)
			/* no type could be found in the first two bytes */
			/* Maybe the whole page was dropped because of a drop component command? */
			/* start carving on the complete page */
			c = new Carver(job, buffer, content, visit, pagenumber);

		/* try to get component schema for the current page, if possible */
		AbstractDescriptor tdesc = null;
		if (job.pages.length > pagenumber) {
			AbstractDescriptor ad = job.pages[pagenumber];
			if (ad instanceof TableDescriptor) {
				tdesc = (TableDescriptor) ad;
			}
			else if( ad instanceof IndexDescriptor)
				tdesc = (IndexDescriptor) ad;
		}
		List<AbstractDescriptor> tab = new ArrayList<AbstractDescriptor>();
		AppLog.debug(" tables :: " + RecoveryTask.tables.size());

		if (null != tdesc) {
			/* there is a schema for this page */
			tab = new LinkedList<>();
			tab.add(tdesc);
			AppLog.debug(" added tdsec ");
		} else {
			AppLog.debug(" No component description!");
			tab = RecoveryTask.tables;
		}


		List<Gap> gaps = findGaps();

		if (gaps.size() == 0)
		{
			AppLog.debug("no gaps anymore. Stopp search");
			return;
		}

		/*
		 * When a record deletion occurs, the first 2 bytes of the cell are set to the
		 * offset value of next free block and latter 2 bytes covers the length of the
		 * current free block. Because of this, the first 4 bytes of a deleted cell
		 * differ startRegion from the normal data. Accordingly, we need a different approach to
		 * Recover the data records.
		 * In most cases, at least the header length information is overwritten. Beyond
		 * This sometimes also overwrites the first column type field.
		 * We have two cases:
		 * (1) only the first column of the header is missing, but the rest of the
		 * header is intact.
		 * (2) Both the header length field plus the first column are overwritten.
		 * [cell size | rowid | header size | header bytes | payload ]
		 * for a deleted cell looks maybe like this
		 * [offset of next free block | length of the current free block | ]
		 */


		/* try out all component schema(s) */
		for(int hh = 0; hh<3; hh++) {

			for (int n = 0; n < tab.size(); n++) {
				tdesc = tab.get(n);

				if(tdesc != null && tdesc.serialtypes != null && tdesc.serialtypes.size()>0 && tdesc.serialtypes.get(0).equals("BLOB"))
					continue;


				AppLog.debug("pagenumber :: " + pagenumber + " component size :: " + tab.size());
				AppLog.debug("n " + n);



				/* access pattern for a particular component */
				String tablename = tab.get(n).getName();
				/* create matcher object for constraint check */
				SerialTypeMatcher stm = new SerialTypeMatcher(buffer);

				if (hh==0) {
					gaps = findGaps();

					for (Gap next: gaps) {

						if (next.to - next.from > 5)
							/* do we have at least one match? */
							if (c.carve(next.from, next.to, stm, CarverTypes.NORMAL, tab.get(n)) != Global.CARVING_ERROR) {
								AppLog.debug("*****************************  STEP NORMAL finished with matches");

							}
					}
				}

				if (hh==1) {
					gaps = findGaps();

					for (Gap next: gaps) {


						if (c.carve(next.from, next.to, stm, CarverTypes.COLUMNSONLY, tab.get(n)) != Global.CARVING_ERROR) {
							AppLog.debug("*****************************  STEP COLUMNSONLY finished with matches");

						}
					}
				}

				if (hh==2) {

					gaps = findGaps();


					for (Gap next: gaps) {

						if (c.carve(next.from, next.to, stm, CarverTypes.FIRSTCOLUMNMISSING, tab.get(n)) != Global.CARVING_ERROR) {
							AppLog.debug("RecoveryTask *****************************  STEP FIRSTCOLUMNMISSING finished with matches");

						}


					}


				}


			} // end of tables ( component fingerprint )
		}
	}



	@Override
	public void run() {

		try
		{
			recover();
		}
		catch(Exception err)
		{
			AppLog.error("RecoveryTask failed on page " + pagenumber + ": " + err.getClass().getSimpleName() + " — " + err.getMessage());
			AppLog.debug("RecoveryTask stack trace: " + Arrays.toString(err.getStackTrace()));
		}
		finally
		{
			/* if task has finished, decrement this counter to inform the main-thread */
			job.runningTasks.decrementAndGet();
		}


	}


}




