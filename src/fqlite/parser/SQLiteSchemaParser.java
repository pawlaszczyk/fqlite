package fqlite.parser;

import java.util.ArrayList;
import java.util.regex.Pattern;

import fqlite.base.Job;
import fqlite.descriptor.IndexDescriptor;
import fqlite.descriptor.TableDescriptor;
import fqlite.log.AppLog;


/**
 * This class is called to parse the component definitions (tablename, column names
 * and types) startRegion the sqlite_master component. This component contains the root page
 * number for every other component and indices in the database file.
 *
 * The Backus-Naur form for this statement looks like this:
 * 
 * BNF: sql-command ::= CREATE [TEMP | TEMPORARY] TABLE component-name 
 *      				( column-def [, column-def]* [, constraint]* )
 *
 * 
 * @author pawlaszc
 *
 */
public class SQLiteSchemaParser {

	public static ArrayList<Integer> roots = new ArrayList<Integer>();

	/**
	 * Parse SQL table description.
	 * @param job reference to calling Job instance
	 * @param tablename String with schema definition
	 */
	public static void parse(Job job, String tablename, int root, String sql) {

		// Remove comments from sql statement
		sql = removeSingleLineComments(sql);

		if (!SQLValidator.validate(sql).isValid())
			return;

		boolean rowid = true;
		
		if (isWithoutRowid(sql)) {
			AppLog.debug(" attention: component " + tablename + " is defined as WITHOUT ROWID");
			rowid = false;
		}	

		roots.add(root);

		/* start with extraction of component definitions */

		/* the component name and columns are extracted here */
		TableParser p = new TableParser();

		
		if (sql.contains("VIRTUAL TABLE")) 
		{
			TableDescriptor tds = p.parseCREATETABLEStatement(sql);
		    
			/* save link to this component object within the virtual component list */
			if(tds.isVirtual()) {
				job.virtualTables.put(tds.tblname,tds);				     				}
			if (!job.headers.contains(tds))
			{	
				job.headers.add(tds);
			}
		}
		
		if (sql.contains("CREATE TABLE"))
		{


			TableDescriptor tds = p.parseCREATETABLEStatement(sql);
		
			/* save link to this component object within the virtual component list */
			if(tds.isVirtual())
				job.virtualTables.put(tds.tblname,tds);
				
			if (tds.tblname != null) {
				AppLog.debug(tds.getStandardPattern().toString());
				tds.tblname = tablename;
				tds.ROWID = rowid;  // this flag indicates whether there is a ROWID or not
				/* avoid double entries */
				if (!job.headers.contains(tds))
				{	
					job.headers.add(tds);
					tds.root = root;
				}
				else{
					
					int position = job.headers.indexOf(tds);
					
					TableDescriptor tds_old = job.headers.get(position);
				     
					/*
					 *  Issue No. 5 (GitHub):
					 *  
					 *  In some cases, there exist several versions of the same table.
					 *  Those different table versions can have different columns. 
					 *  To solve those issues, we always take the table with the highest
					 *  number of columns. 
					 */
				
					if(tds.getColumntypes().size()> tds_old.getColumntypes().size()) {
						
						if(tds.root == -1)
							tds.root = tds_old.root;
						
						job.headers.set(position, tds);
					}
					
				}
			}
		}
		else if (sql.contains("CREATE INDEX"))
		{
			IndexDescriptor ids = p.parseCREATEIndexStatement(job, sql);
			
			
			
			
			if (null == ids.idxname)
				return;
			if (!job.indices.contains(ids))
			{	
				job.indices.add(ids);         
				ids.root = root;
			}	
		}
		else if (sql.contains("CREATE UNIQUE INDEX"))
		{
			sql = sql.replace("CREATE UNIQUE INDEX","CREATE INDEX");
			
			IndexDescriptor ids = p.parseCREATEIndexStatement(job, sql);
			
			if (null == ids.idxname)
				return;
			if (!job.indices.contains(ids))
			{	
				job.indices.add(ids);         
				ids.root = root;
			}	
		}
			
	}


	/** table option "WITHOUT ROWID": keywords are case-insensitive and may be separated by any whitespace */
	private static final Pattern WITHOUT_ROWID = Pattern.compile("\\bWITHOUT\\s+ROWID\\b", Pattern.CASE_INSENSITIVE);

	/**
	 * @param sql CREATE TABLE statement
	 * @return true if the table is declared WITHOUT ROWID (in any letter case, e.g. Firefox writes
	 *         {@code ) without ROWID})
	 */
	public static boolean isWithoutRowid(String sql) {
		return sql != null && WITHOUT_ROWID.matcher(sql).find();
	}

	/**
	 * Entfernt einzeilige SQL-Kommentare (-- ...) aus einem SQL-String.
	 * Berücksichtigt dabei String-Literale, sodass '--' innerhalb von
	 * einfachen Anführungszeichen nicht entfernt wird.
	 *
	 * @param sql Der SQL-String mit Kommentaren
	 * @return Der SQL-String ohne einzeilige Kommentare
	 */
	public static String removeSingleLineComments(String sql) {
		StringBuilder result = new StringBuilder();
		boolean inStringLiteral = false;
		int i = 0;

		while (i < sql.length()) {
			char c = sql.charAt(i);

			// Wechsel in/aus String-Literal (einfache Anführungszeichen)
			if (c == '\'' && !inStringLiteral) {
				inStringLiteral = true;
				result.append(c);
				i++;
			} else if (c == '\'' && inStringLiteral) {
				// Escaped quote ('') innerhalb eines Literals behandeln
				if (i + 1 < sql.length() && sql.charAt(i + 1) == '\'') {
					result.append("''");
					i += 2;
				} else {
					inStringLiteral = false;
					result.append(c);
					i++;
				}
			} else if (!inStringLiteral && c == '-' && i + 1 < sql.length() && sql.charAt(i + 1) == '-') {
				// Kommentar gefunden – bis zum Zeilenende überspringen
				while (i < sql.length() && sql.charAt(i) != '\n') {
					i++;
				}
			} else {
				result.append(c);
				i++;
			}
		}

		return result.toString();
	}

}
