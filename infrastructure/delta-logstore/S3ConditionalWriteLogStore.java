package lakehouse.delta;

import io.delta.storage.HadoopFileSystemLogStore;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.FileAlreadyExistsException;
import java.util.Arrays;
import java.util.Iterator;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.FSDataInputStream;
import org.apache.hadoop.fs.FSDataOutputStream;
import org.apache.hadoop.fs.FSDataOutputStreamBuilder;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.fs.PathIOException;

/**
 * Delta log store for S3-compatible storage that is safe with several drivers.
 *
 * <p>A Delta commit is the creation of the next numbered log file, which must fail if another
 * writer created it first. Delta's own S3 log store checks this only inside one JVM. This one
 * uploads the file with "If-None-Match: *", so that the object store itself refuses a second
 * creation. MinIO and Amazon S3 both support this.
 */
public class S3ConditionalWriteLogStore extends HadoopFileSystemLogStore {

  private static final String CREATE_ONLY = "fs.option.create.conditional.overwrite";

  public S3ConditionalWriteLogStore(Configuration conf) {
    super(conf);
  }

  @Override
  public void write(Path path, Iterator<String> actions, Boolean overwrite, Configuration conf)
      throws IOException {
    FileSystem fs = path.getFileSystem(conf);
    ByteArrayOutputStream buffer = new ByteArrayOutputStream();
    while (actions.hasNext()) {
      buffer.write((actions.next() + "\n").getBytes(StandardCharsets.UTF_8));
    }
    byte[] content = buffer.toByteArray();

    if (overwrite) {
      try (FSDataOutputStream out = fs.create(path, true)) {
        out.write(content);
      }
      return;
    }
    // must(): a file system without conditional writes fails here instead of ignoring the option.
    FSDataOutputStreamBuilder<?, ?> builder = fs.createFile(path);
    builder.overwrite(false);
    builder.must(CREATE_ONLY, true);
    FSDataOutputStream out = builder.build();
    out.write(content);
    try {
      out.close(); // the object appears here, or not at all
    } catch (PathIOException | org.apache.hadoop.fs.FileAlreadyExistsException error) {
      if (!fs.exists(path)) {
        throw error; // not a lost race
      }
      // The client may have repeated an upload whose first response was lost. Every commit has a
      // unique transaction id, so identical content means that the commit is ours.
      if (!Arrays.equals(content, read(fs, path))) {
        FileAlreadyExistsException conflict = new FileAlreadyExistsException(path.toString());
        conflict.initCause(error);
        throw conflict;
      }
    }
  }

  private static byte[] read(FileSystem fs, Path path) throws IOException {
    try (FSDataInputStream in = fs.open(path)) {
      return in.readAllBytes();
    }
  }

  @Override
  public Boolean isPartialWriteVisible(Path path, Configuration conf) {
    return false;
  }
}
