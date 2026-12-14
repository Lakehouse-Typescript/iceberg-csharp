package puffin;

import java.io.File;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import org.apache.iceberg.puffin.Blob;
import org.apache.iceberg.puffin.Puffin;
import org.apache.iceberg.puffin.PuffinWriter;

/**
 * Puffin files written by iceberg-core 1.12.0's PuffinWriter: blob and file properties with characters that JSON
 * encoders escape differently (quotes, backslashes, control characters, non-ASCII, supplementary characters).
 */
public final class PuffinFixtures {
  private PuffinFixtures() {}

  /** The property value, also used by the C# test. */
  static final String VALUE = "a\"b\\c\td\u0001\u001f/é 🤯\u007f";

  public static void main(String[] args) throws Exception {
    Path out = Path.of(args[0]);
    Files.createDirectories(out);
    File file = out.resolve("special-properties.puffin").toFile();
    file.delete();
    try (PuffinWriter writer = Puffin.write(org.apache.iceberg.Files.localOutput(file))
        .createdBy("Test 1234")
        .set("k\n", VALUE)
        .build()) {
      writer.add(new Blob(
          "some-blob",
          List.of(1, 7),
          2,
          1,
          ByteBuffer.wrap("abcdefghi".getBytes(StandardCharsets.UTF_8)),
          null,
          Map.of("pé", VALUE)));
      writer.finish();
    }
    System.out.println("puffin: special-properties.puffin");
  }
}
