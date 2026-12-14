// Cross-checks C#-written ORC files with Apache ORC Java (compile and run against orc-tools-*-uber.jar):
//
//   javac -cp orc-tools.jar -d out tools/orc/OrcJavaCheck.java
//   java -Duser.timezone=UTC -cp out:orc-tools.jar org.apache.orc.tools.OrcJavaCheck <command> ...
//
// Commands:
//   data <file> [<key name> <key version> <hex master key>]
//       Prints the rows as JSON (ORC's own printer), decrypting with an InMemoryKeystore when a key is given.
//   sarg <file> <column> <long|double|string|decimal|timestamp-micros> <value>
//       Reads with an equality SearchArgument (row-group skipping via row index statistics and bloom
//       filters) and prints the rows ORC Java returned and how many of them match.
//   timestamps <out.orc> <micros>...
//       Writes the timestamps with ORC Java's writer (as Iceberg Java does), reads them back and prints the
//       microseconds ORC Java returns.
//   readts <file> <column index>
//       Prints the microseconds ORC Java reads from a timestamp column.
//   mask <input.orc> <output.orc> <hex master key> <mask description>
//       Rewrites the input with ORC Java's writer, encrypting every top-level column under
//       iceberg-file-key@0 with the given mask (e.g. "redact" or "redact,`Xx9`"), then prints the
//       keyless (masked) rows as JSON. (ORC Java 2.3.1's encryption writer throws a NullPointerException
//       for redact masks on string columns: EncryptionTreeWriter's scratch BytesColumnVector has no buffer.)
//   applymask <input.orc> <output.orc> <mask description>
//       Applies ORC Java's DataMask (e.g. RedactMaskFactory) to every top-level column of the input, writes
//       the masked rows with ORC Java's (unencrypted) writer and prints them as JSON: the values a keyless
//       reader of an encrypted file with that mask sees.
// It lives in org.apache.orc.tools to reuse PrintData's package-private JSON printer.
package org.apache.orc.tools;

import java.math.BigDecimal;
import java.sql.Timestamp;
import java.util.HexFormat;
import java.util.Optional;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.Path;
import org.apache.orc.EncryptionAlgorithm;
import org.apache.orc.InMemoryKeystore;
import org.apache.orc.OrcFile;
import org.apache.orc.Reader;
import org.apache.orc.RecordReader;
import org.apache.orc.TypeDescription;
import org.apache.orc.Writer;
import org.apache.orc.storage.ql.exec.vector.BytesColumnVector;
import org.apache.orc.storage.ql.exec.vector.ColumnVector;
import org.apache.orc.storage.ql.exec.vector.DecimalColumnVector;
import org.apache.orc.storage.ql.exec.vector.DoubleColumnVector;
import org.apache.orc.storage.ql.exec.vector.LongColumnVector;
import org.apache.orc.storage.ql.exec.vector.TimestampColumnVector;
import org.apache.orc.storage.ql.exec.vector.VectorizedRowBatch;
import org.apache.orc.storage.ql.io.sarg.PredicateLeaf;
import org.apache.orc.storage.ql.io.sarg.SearchArgument;
import org.apache.orc.storage.ql.io.sarg.SearchArgumentFactory;
import org.apache.orc.storage.serde2.io.HiveDecimalWritable;

public class OrcJavaCheck {
  public static void main(String[] args) throws Exception {
    Configuration conf = new Configuration();
    switch (args[0]) {
      case "data": {
        OrcFile.ReaderOptions options = OrcFile.readerOptions(conf);
        if (args.length > 2) {
          byte[] key = HexFormat.of().parseHex(args[4]);
          InMemoryKeystore keystore = new InMemoryKeystore();
          keystore.addKey(args[2], Integer.parseInt(args[3]),
              key.length == 16 ? EncryptionAlgorithm.AES_CTR_128 : EncryptionAlgorithm.AES_CTR_256, key);
          options.setKeyProvider(keystore);
        }
        try (Reader reader = OrcFile.createReader(new Path(args[1]), options)) {
          PrintData.printJsonData(System.out, reader, Optional.empty());
        }
        break;
      }
      case "sarg":
        sarg(conf, args[1], args[2], args[3], args[4]);
        break;
      case "timestamps":
        timestamps(conf, args);
        break;
      case "readts":
        readTimestamps(conf, args[1], Integer.parseInt(args[2]));
        break;
      case "mask":
        mask(conf, args[1], args[2], HexFormat.of().parseHex(args[3]), args[4]);
        break;
      case "applymask":
        applyMask(conf, args[1], args[2], args[3]);
        break;
      default:
        throw new IllegalArgumentException("Unknown command " + args[0]);
    }
  }

  private static void mask(Configuration conf, String input, String output, byte[] key, String mask) throws Exception {
    try (Reader reader = OrcFile.createReader(new Path(input), OrcFile.readerOptions(conf).useUTCTimestamp(true))) {
      TypeDescription schema = reader.getSchema();
      String columns = String.join(",", schema.getFieldNames());
      InMemoryKeystore keystore = new InMemoryKeystore();
      keystore.addKey("iceberg-file-key", 0,
          key.length == 16 ? EncryptionAlgorithm.AES_CTR_128 : EncryptionAlgorithm.AES_CTR_256, key);
      Writer writer = OrcFile.createWriter(new Path(output), OrcFile.writerOptions(conf).setSchema(schema)
          .useUTCTimestamp(true).overwrite(true).setKeyProvider(keystore)
          .encrypt("`iceberg-file-key`:" + columns).masks(mask + ":" + columns));
      try (RecordReader records = reader.rows(reader.options().useZeroCopy(false))) {
        VectorizedRowBatch batch = schema.createRowBatch();
        while (records.nextBatch(batch)) {
          writer.addRowBatch(batch);
        }
      }
      writer.close();
    }
    try (Reader masked = OrcFile.createReader(new Path(output), OrcFile.readerOptions(conf).useUTCTimestamp(true))) {
      PrintData.printJsonData(System.out, masked, Optional.empty());
    }
  }

  private static void applyMask(Configuration conf, String input, String output, String mask) throws Exception {
    org.apache.orc.impl.MaskDescriptionImpl description = org.apache.orc.impl.ParserUtils.buildMaskDescription(mask);
    try (Reader reader = OrcFile.createReader(new Path(input), OrcFile.readerOptions(conf).useUTCTimestamp(true))) {
      TypeDescription schema = reader.getSchema();
      org.apache.orc.DataMask[] masks = new org.apache.orc.DataMask[schema.getChildren().size()];
      for (int c = 0; c < masks.length; c++) {
        masks[c] = org.apache.orc.DataMask.Factory.build(description, schema.getChildren().get(c), type -> null);
      }
      Writer writer = OrcFile.createWriter(new Path(output),
          OrcFile.writerOptions(conf).setSchema(schema).useUTCTimestamp(true).overwrite(true));
      try (RecordReader records = reader.rows(reader.options().useZeroCopy(false))) {
        VectorizedRowBatch batch = schema.createRowBatch();
        VectorizedRowBatch masked = schema.createRowBatch();
        while (records.nextBatch(batch)) {
          masked.reset();
          for (int c = 0; c < masks.length; c++) {
            prepare(batch.cols[c], masked.cols[c], batch.size);
            masks[c].maskData(batch.cols[c], masked.cols[c], 0, batch.size);
          }
          masked.size = batch.size;
          writer.addRowBatch(masked);
        }
      }
      writer.close();
    }
    try (Reader masked = OrcFile.createReader(new Path(output), OrcFile.readerOptions(conf).useUTCTimestamp(true))) {
      PrintData.printJsonData(System.out, masked, Optional.empty());
    }
  }

  /** Sizes the (reset) masked vectors like the source: ORC's nested identity masks don't grow children. */
  private static void prepare(ColumnVector source, ColumnVector target, int size) {
    target.ensureSize(size, false);
    target.reset();
    if (source instanceof org.apache.orc.storage.ql.exec.vector.StructColumnVector s) {
      org.apache.orc.storage.ql.exec.vector.StructColumnVector t = (org.apache.orc.storage.ql.exec.vector.StructColumnVector) target;
      for (int f = 0; f < s.fields.length; f++) {
        prepare(s.fields[f], t.fields[f], size);
      }
    } else if (source instanceof org.apache.orc.storage.ql.exec.vector.MapColumnVector m) {
      org.apache.orc.storage.ql.exec.vector.MapColumnVector t = (org.apache.orc.storage.ql.exec.vector.MapColumnVector) target;
      t.childCount = m.childCount;
      prepare(m.keys, t.keys, m.childCount);
      prepare(m.values, t.values, m.childCount);
    } else if (source instanceof org.apache.orc.storage.ql.exec.vector.ListColumnVector l) {
      org.apache.orc.storage.ql.exec.vector.ListColumnVector t = (org.apache.orc.storage.ql.exec.vector.ListColumnVector) target;
      t.childCount = l.childCount;
      prepare(l.child, t.child, l.childCount);
    }
  }

  private static Timestamp timestamp(long micros) {
    Timestamp ts = new Timestamp(Math.floorDiv(micros, 1000));
    ts.setNanos((int) Math.floorMod(micros, 1_000_000) * 1000);
    return ts;
  }

  private static void sarg(Configuration conf, String file, String column, String type, String value) throws Exception {
    PredicateLeaf.Type leafType;
    Object literal;
    switch (type) {
      case "long": leafType = PredicateLeaf.Type.LONG; literal = Long.parseLong(value); break;
      case "double": leafType = PredicateLeaf.Type.FLOAT; literal = Double.parseDouble(value); break;
      case "string": leafType = PredicateLeaf.Type.STRING; literal = value; break;
      case "decimal": leafType = PredicateLeaf.Type.DECIMAL; literal = new HiveDecimalWritable(value); break;
      case "timestamp-micros": leafType = PredicateLeaf.Type.TIMESTAMP; literal = timestamp(Long.parseLong(value)); break;
      default: throw new IllegalArgumentException("Unknown type " + type);
    }
    SearchArgument sarg = SearchArgumentFactory.newBuilder().startAnd().equals(column, leafType, literal).end().build();
    try (Reader reader = OrcFile.createReader(new Path(file), OrcFile.readerOptions(conf).useUTCTimestamp(true))) {
      TypeDescription schema = reader.getSchema();
      int index = schema.getFieldNames().indexOf(column);
      Reader.Options options = reader.options().searchArgument(sarg, new String[]{column}).useSelected(false)
          .allowSARGToFilter(false).useZeroCopy(false);
      long rows = 0;
      long matches = 0;
      try (RecordReader records = reader.rows(options)) {
        VectorizedRowBatch batch = schema.createRowBatch();
        while (records.nextBatch(batch)) {
          rows += batch.size;
          ColumnVector vector = batch.cols[index];
          for (int r = 0; r < batch.size; r++) {
            int row = vector.isRepeating ? 0 : r;
            if (!vector.noNulls && vector.isNull[row]) {
              continue;
            }
            boolean match;
            switch (type) {
              case "long": match = ((LongColumnVector) vector).vector[row] == (Long) literal; break;
              case "double": match = ((DoubleColumnVector) vector).vector[row] == (Double) literal; break;
              case "string": match = ((BytesColumnVector) vector).toString(row).equals(literal); break;
              case "decimal": match = ((DecimalColumnVector) vector).vector[row].compareTo((HiveDecimalWritable) literal) == 0; break;
              default: {
                TimestampColumnVector ts = (TimestampColumnVector) vector;
                match = ts.time[row] == ((Timestamp) literal).getTime() && ts.nanos[row] == ((Timestamp) literal).getNanos();
              }
            }
            if (match) {
              matches++;
            }
          }
        }
      }
      System.out.println("rows=" + rows + " matches=" + matches + " of " + reader.getNumberOfRows());
    }
  }

  private static void timestamps(Configuration conf, String[] args) throws Exception {
    TypeDescription schema = TypeDescription.fromString("struct<ts:timestamp>");
    Writer writer = OrcFile.createWriter(new Path(args[1]),
        OrcFile.writerOptions(conf).setSchema(schema).useUTCTimestamp(true).overwrite(true));
    VectorizedRowBatch batch = schema.createRowBatch();
    TimestampColumnVector vector = (TimestampColumnVector) batch.cols[0];
    vector.setIsUTC(true);
    for (int i = 2; i < args.length; i++) {
      long micros = Long.parseLong(args[i]);
      // Iceberg Java's GenericOrcWriters.timestamps()
      vector.time[batch.size] = Math.floorDiv(micros, 1_000);
      vector.nanos[batch.size] = (int) Math.floorMod(micros, 1_000_000) * 1_000;
      batch.size++;
    }
    writer.addRowBatch(batch);
    writer.close();
    readTimestamps(conf, args[1], 0);
  }

  private static void readTimestamps(Configuration conf, String file, int column) throws Exception {
    try (Reader reader = OrcFile.createReader(new Path(file), OrcFile.readerOptions(conf).useUTCTimestamp(true))) {
      try (RecordReader records = reader.rows(reader.options().useZeroCopy(false))) {
        VectorizedRowBatch batch = reader.getSchema().createRowBatch();
        while (records.nextBatch(batch)) {
          TimestampColumnVector vector = (TimestampColumnVector) batch.cols[column];
          for (int r = 0; r < batch.size; r++) {
            // Iceberg Java's GenericOrcReaders.timestamps()
            long micros = Math.floorDiv(vector.time[r], 1_000) * 1_000_000 + Math.floorDiv(vector.nanos[r], 1_000);
            System.out.println(micros);
          }
        }
      }
    }
  }
}
