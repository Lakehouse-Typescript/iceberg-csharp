package org.apache.iceberg.deletes;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Random;

/**
 * Deletion-vector fixtures written by iceberg-core 1.12.0 (BitmapPositionDeleteIndex over RoaringPositionBitmap,
 * RoaringBitmap 1.6.23). Each case is a list of operations that the C# tests replay; the expected output is the DV
 * blob Java's serialize() produces (run-length encoded, every bucket from key 0 written).
 *
 * <p>Operations: ["set", pos], ["range", start, end], ["merge", [ops...]] (setAll of a bitmap built from ops),
 * ["rle"] (run-length encode in place, as serialize() does), ["reload"] (serialize and deserialize the bitmap).
 * Lives in org.apache.iceberg.deletes to reach the package-private classes.
 */
public final class RoaringFixtures {
  private RoaringFixtures() {}

  interface Op {
    void apply(BitmapPositionDeleteIndex[] index);

    String json();
  }

  static Op set(long pos) {
    return new Op() {
      public void apply(BitmapPositionDeleteIndex[] index) {
        index[0].delete(pos);
      }

      public String json() {
        return "[\"set\"," + pos + "]";
      }
    };
  }

  static Op range(long start, long end) {
    return new Op() {
      public void apply(BitmapPositionDeleteIndex[] index) {
        index[0].delete(start, end);
      }

      public String json() {
        return "[\"range\"," + start + "," + end + "]";
      }
    };
  }

  static Op merge(List<Op> ops) {
    return new Op() {
      public void apply(BitmapPositionDeleteIndex[] index) {
        BitmapPositionDeleteIndex[] other = {new BitmapPositionDeleteIndex()};
        for (Op op : ops) {
          op.apply(other);
        }
        index[0].merge(other[0]);
      }

      public String json() {
        List<String> parts = new ArrayList<>();
        for (Op op : ops) {
          parts.add(op.json());
        }
        return "[\"merge\",[" + String.join(",", parts) + "]]";
      }
    };
  }

  static final Op RLE = new Op() {
    public void apply(BitmapPositionDeleteIndex[] index) {
      index[0].serialize(); // run-length encodes the bitmap in place
    }

    public String json() {
      return "[\"rle\"]";
    }
  };

  static final Op RELOAD = new Op() {
    public void apply(BitmapPositionDeleteIndex[] index) {
      RoaringPositionBitmap bitmap = bitmapOf(index[0]);
      ByteBuffer buffer = ByteBuffer.allocate((int) bitmap.serializedSizeInBytes()).order(ByteOrder.LITTLE_ENDIAN);
      bitmap.serialize(buffer);
      buffer.flip();
      index[0] = new BitmapPositionDeleteIndex(RoaringPositionBitmap.deserialize(buffer), null);
    }

    public String json() {
      return "[\"reload\"]";
    }
  };

  static RoaringPositionBitmap bitmapOf(BitmapPositionDeleteIndex index) {
    try {
      java.lang.reflect.Field f = BitmapPositionDeleteIndex.class.getDeclaredField("bitmap");
      f.setAccessible(true);
      return (RoaringPositionBitmap) f.get(index);
    } catch (ReflectiveOperationException e) {
      throw new IllegalStateException(e);
    }
  }

  static long position(Random random, int keys) {
    long key = random.nextInt(8) == 0 ? random.nextInt(keys) : 0;
    long container = random.nextInt(6);
    return (key << 32) | (container << 16) | random.nextInt(65536);
  }

  static Op randomOp(Random random, int keys, boolean allowNested) {
    int kind = random.nextInt(allowNested ? 20 : 17);
    long pos = position(random, keys);
    if (kind < 7) {
      return set(pos);
    } else if (kind < 9) {
      // runs of single sets
      List<Op> ops = new ArrayList<>();
      int len = 1 + random.nextInt(40);
      for (int i = 0; i < len; i++) {
        ops.add(set(pos + i));
      }
      return merge(ops);
    } else if (kind < 15) {
      int[] lengths = {1, 2, 3, 4, 7, 50, 300, 2000, 4097, 9000, 70000, 140000};
      long len = lengths[random.nextInt(lengths.length)];
      return range(pos, pos + len);
    } else if (kind < 16) {
      return RLE;
    } else if (kind < 17) {
      return RELOAD;
    } else {
      List<Op> ops = new ArrayList<>();
      int len = 1 + random.nextInt(25);
      for (int i = 0; i < len; i++) {
        ops.add(randomOp(random, keys, false));
      }
      return merge(ops);
    }
  }

  static List<Op> sets(long... positions) {
    List<Op> ops = new ArrayList<>();
    for (long p : positions) {
      ops.add(set(p));
    }
    return ops;
  }

  public static void main(String[] args) throws IOException {
    Path out = Path.of(args[0]);
    Files.createDirectories(out);
    List<String> cases = new ArrayList<>();

    List<Object[]> named = new ArrayList<>();
    named.add(new Object[] {"empty", List.of()});
    named.add(new Object[] {"alternating", sets(1, 3, 5, 7, 9)});
    named.add(new Object[] {"set-3-consecutive", sets(10, 11, 12)});
    named.add(new Object[] {"range-3", List.of(range(10, 13))});
    named.add(new Object[] {"range-2", List.of(range(10, 12))});
    named.add(new Object[] {"set-4-consecutive", sets(10, 11, 12, 13)});
    named.add(new Object[] {"range-5-plus-gap", List.of(range(10, 14), set(15))});
    named.add(new Object[] {"second-key-only", sets((1L << 32) + 5)});
    named.add(new Object[] {"fourth-key", List.of(set(3), range((3L << 32) - 10, (3L << 32) + 10))});
    named.add(new Object[] {"full-container", List.of(range(65536, 131072))});
    named.add(new Object[] {"full-container-by-sets", List.of(range(0, 65535), set(65535))});
    List<Op> arrayToBitmap = new ArrayList<>();
    for (int i = 0; i < 4097; i++) {
      arrayToBitmap.add(set(i * 3L));
    }
    named.add(new Object[] {"array-to-bitmap", arrayToBitmap});
    named.add(new Object[] {"range-over-array", List.of(set(5), set(9), range(0, 100))});
    named.add(new Object[] {"array-overflow-by-range", List.of(range(0, 4000), set(5000), range(6000, 6200))});
    named.add(new Object[] {"merge-into-run", List.of(range(0, 1000), merge(sets(2000, 2001, 5)))});
    named.add(new Object[] {"merge-run-into-array", List.of(set(1), set(3), merge(List.of(range(10, 20))))});
    named.add(new Object[] {"reload-then-set", List.of(range(0, 1000), RELOAD, set(1000), set(5000))});
    named.add(new Object[] {"rle-then-set", List.of(set(1), set(2), set(3), set(4), RLE, set(6))});

    Random random = new Random(20261124L);
    for (int c = 0; c < 60; c++) {
      List<Op> ops = new ArrayList<>();
      int count = 1 + random.nextInt(c < 20 ? 10 : 60);
      int keys = c % 5 == 0 ? 3 : 1;
      for (int i = 0; i < count; i++) {
        ops.add(randomOp(random, keys, true));
      }
      named.add(new Object[] {"random-" + c, ops});
    }

    for (Object[] spec : named) {
      String name = (String) spec[0];
      @SuppressWarnings("unchecked")
      List<Op> ops = (List<Op>) spec[1];
      BitmapPositionDeleteIndex[] index = {new BitmapPositionDeleteIndex()};
      List<String> opsJson = new ArrayList<>();
      for (Op op : ops) {
        op.apply(index);
        opsJson.add(op.json());
      }
      ByteBuffer dv = index[0].serialize();
      byte[] bytes = new byte[dv.remaining()];
      dv.get(bytes);
      Files.write(out.resolve(name + ".bin"), bytes);
      cases.add(String.format("{\"name\":\"%s\",\"cardinality\":%d,\"ops\":[%s]}",
          name, index[0].cardinality(), String.join(",", opsJson)));
    }

    Files.writeString(out.resolve("cases.json"), "[\n" + String.join(",\n", cases) + "\n]\n");
    System.out.println("roaring: " + cases.size() + " deletion vectors");
    writeDvFile(out.resolve("dv-file.puffin").toFile());
  }

  /** A whole DV Puffin file built the way BaseDVFileWriter builds one (with a fixed created-by). */
  static void writeDvFile(java.io.File file) throws IOException {
    file.delete();
    BitmapPositionDeleteIndex a = new BitmapPositionDeleteIndex();
    a.delete(0, 1000);
    a.delete(5000);
    BitmapPositionDeleteIndex b = new BitmapPositionDeleteIndex();
    b.delete(1);
    b.delete(3);
    b.delete(5);
    b.delete((1L << 32) + 7);
    try (org.apache.iceberg.puffin.PuffinWriter writer =
        org.apache.iceberg.puffin.Puffin.write(org.apache.iceberg.Files.localOutput(file))
            .createdBy("Apache Iceberg 1.12.0 (fixture)")
            .build()) {
      for (Object[] dv : new Object[][] {{"s3://bucket/data/a.parquet", a}, {"s3://bucket/data/b.parquet", b}}) {
        BitmapPositionDeleteIndex index = (BitmapPositionDeleteIndex) dv[1];
        java.util.Map<String, String> properties = new java.util.LinkedHashMap<>();
        properties.put("referenced-data-file", (String) dv[0]);
        properties.put("cardinality", String.valueOf(index.cardinality()));
        writer.write(new org.apache.iceberg.puffin.Blob(
            "deletion-vector-v1",
            List.of(org.apache.iceberg.MetadataColumns.ROW_POSITION.fieldId()),
            -1,
            -1,
            index.serialize(),
            null,
            properties));
      }
    }
    System.out.println("roaring: dv-file.puffin");
  }
}
