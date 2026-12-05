package fqlite.types;

public class BLOBElement {

	/** the value exactly as stored in the database */
	public byte[] binary;
	public BLOBTYPE type;
	
	public BLOBElement(byte[] content, BLOBTYPE type){
		this.binary = content;
		this.type = type;
	}

	/**
	 * The file content of the value: without the marker byte of a Core Data inline value
	 * ({@link fqlite.blob.CoreData}), otherwise {@link #binary} unchanged. Use it to open or
	 * export the value as a file of its {@link #type}; {@link #binary} stays the forensic original.
	 */
	public byte[] content() {
		return fqlite.blob.CoreData.content(binary);
	}
}
