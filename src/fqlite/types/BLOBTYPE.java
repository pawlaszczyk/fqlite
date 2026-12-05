package fqlite.types;

/** type of a cached BLOB value, with the file extension used to open or export it */
public enum BLOBTYPE {
   UNKOWN(".bin"), PNG(".png"), JPG(".jpg"), GIF(".gif"), TIFF(".tiff"), BMP(".bmp"), PDF(".pdf"), HEIC(".heic"),
   PLIST(".plist"), GZIP(".gz"), AVRO(".avro"), JSONB(".bin"), SENDBIRD(".bin"),
   WEBP(".webp"), AVIF(".avif"), MP4(".mp4"), M4A(".m4a"), MOV(".mov"), THREEGP(".3gp"), AVI(".avi"), MKV(".mkv"),
   WEBM(".webm"), WAV(".wav"), OGG(".ogg"), OPUS(".opus"), AMR(".amr"), MP3(".mp3"), FLAC(".flac"), CAF(".caf"),
   CHROMIUM(".bin"), DPAPI(".bin"), COREDATA_EXT(".bin");

   public final String extension;

   BLOBTYPE(String extension) {
      this.extension = extension;
   }
}
