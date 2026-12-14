package puffin;

import java.io.IOException;
import java.lang.reflect.Field;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import org.apache.datasketches.common.Family;
import org.apache.datasketches.memory.Memory;
import org.apache.datasketches.theta.CompactSketch;
import org.apache.datasketches.theta.SetOperationBuilder;
import org.apache.datasketches.theta.Sketch;
import org.apache.datasketches.theta.Union;
import org.apache.datasketches.theta.UpdateSketch;
import org.apache.datasketches.thetacommon.BinomialBoundsN;

/**
 * Theta sketch fixtures from datasketches-java 6.2.0 (the version Apache Iceberg uses): QuickSelect and Alpha update
 * sketches with and without sampling, their estimates and bounds, compact (v3) and compressed (v4) serializations,
 * the union that Iceberg's Spark ThetaSketchAgg applies when merging partial sketches, and the binomial bound tables.
 *
 * <p>Inputs mirror tools/puffin/generate_fixtures.py: strings as UTF-8, longs as 8-byte little-endian (Iceberg's
 * single-value serialization).
 */
public final class ThetaFixtures {
  private ThetaFixtures() {}

  static List<byte[]> inputs(String kind, String prefix, long step, int count) {
    List<byte[]> out = new ArrayList<>(count);
    for (int i = 0; i < count; i++) {
      switch (kind) {
        case "strings":
          out.add((prefix + i).getBytes(StandardCharsets.UTF_8));
          break;
        case "longs":
          long v = i * step;
          byte[] b = new byte[8];
          for (int j = 0; j < 8; j++) {
            b[j] = (byte) (v >>> (8 * j));
          }
          out.add(b);
          break;
        default:
          throw new IllegalArgumentException(kind);
      }
    }
    return out;
  }

  static String input(String kind, String prefix, long step, int count) {
    return kind.equals("strings")
        ? String.format("{\"kind\":\"strings\",\"prefix\":\"%s\",\"count\":%d}", prefix, count)
        : String.format("{\"kind\":\"longs\",\"step\":%d,\"count\":%d}", step, count);
  }

  static String num(double d) {
    return Double.isFinite(d) ? Double.toString(d) : "\"" + d + "\"";
  }

  static String stats(Sketch s) {
    StringBuilder sb = new StringBuilder("{");
    sb.append("\"estimate\":").append(num(s.getEstimate()));
    sb.append(",\"theta64\":").append(s.getThetaLong());
    sb.append(",\"retained\":").append(s.getRetainedEntries(true));
    sb.append(",\"empty\":").append(s.isEmpty());
    sb.append(",\"estimation_mode\":").append(s.isEstimationMode());
    for (int sd = 1; sd <= 3; sd++) {
      sb.append(",\"lb").append(sd).append("\":").append(num(s.getLowerBound(sd)));
      sb.append(",\"ub").append(sd).append("\":").append(num(s.getUpperBound(sd)));
    }
    return sb.append("}").toString();
  }

  public static void main(String[] args) throws IOException {
    Path out = Path.of(args[0]);
    Files.createDirectories(out);
    List<String> cases = new ArrayList<>();

    // name, family, lgK, p, kind, prefix, step, count
    Object[][] specs = {
      {"qs-empty", "QUICKSELECT", 12, 1.0f, "strings", "v-", 0L, 0},
      {"qs-single", "QUICKSELECT", 12, 1.0f, "strings", "v-", 0L, 1},
      {"qs-strings-1000", "QUICKSELECT", 12, 1.0f, "strings", "value-", 0L, 1000},
      {"qs-longs-7681", "QUICKSELECT", 12, 1.0f, "longs", "", 7919L, 7681},
      {"qs-strings-100000", "QUICKSELECT", 12, 1.0f, "strings", "value-", 0L, 100000},
      {"qs-p05-empty", "QUICKSELECT", 12, 0.5f, "strings", "v-", 0L, 0},
      {"qs-p05-strings-1", "QUICKSELECT", 12, 0.5f, "strings", "only-", 0L, 1},
      {"qs-p05-strings-50", "QUICKSELECT", 12, 0.5f, "strings", "s-", 0L, 50},
      {"qs-p05-strings-1000", "QUICKSELECT", 12, 0.5f, "strings", "value-", 0L, 1000},
      {"qs-p001-longs-100000", "QUICKSELECT", 12, 0.01f, "longs", "", -3L, 100000},
      {"qs-p01-strings-200", "QUICKSELECT", 12, 0.1f, "strings", "x-", 0L, 200},
      {"qs-lgk5-strings-1000", "QUICKSELECT", 5, 1.0f, "strings", "k5-", 0L, 1000},
      {"alpha-empty", "ALPHA", 12, 1.0f, "strings", "v-", 0L, 0},
      {"alpha-single", "ALPHA", 12, 1.0f, "strings", "v-", 0L, 1},
      {"alpha-strings-1000", "ALPHA", 12, 1.0f, "strings", "value-", 0L, 1000},
      {"alpha-longs-4096", "ALPHA", 12, 1.0f, "longs", "", 7919L, 4096},
      {"alpha-longs-4097", "ALPHA", 12, 1.0f, "longs", "", 7919L, 4097},
      {"alpha-strings-4200", "ALPHA", 12, 1.0f, "strings", "value-", 0L, 4200},
      {"alpha-longs-7681", "ALPHA", 12, 1.0f, "longs", "", 7919L, 7681},
      {"alpha-strings-20000", "ALPHA", 12, 1.0f, "strings", "value-", 0L, 20000},
      {"alpha-longs-200000", "ALPHA", 12, 1.0f, "longs", "", -3L, 200000},
      {"alpha-p05-strings-1000", "ALPHA", 12, 0.5f, "strings", "value-", 0L, 1000},
      {"alpha-p05-strings-100000", "ALPHA", 12, 0.5f, "strings", "value-", 0L, 100000},
      {"alpha-p01-longs-50000", "ALPHA", 12, 0.1f, "longs", "", 13L, 50000},
      {"alpha-lgk9-strings-600", "ALPHA", 9, 1.0f, "strings", "k9-", 0L, 600},
      {"alpha-lgk9-strings-10000", "ALPHA", 9, 1.0f, "strings", "k9-", 0L, 10000},
    };

    for (Object[] spec : specs) {
      String name = (String) spec[0];
      String family = (String) spec[1];
      int lgK = (Integer) spec[2];
      float p = (Float) spec[3];
      String kind = (String) spec[4];
      String prefix = (String) spec[5];
      long step = (Long) spec[6];
      int count = (Integer) spec[7];
      UpdateSketch sketch = UpdateSketch.builder()
          .setFamily(Family.valueOf(family))
          .setNominalEntries(1 << lgK)
          .setP(p)
          .build();
      for (byte[] value : inputs(kind, prefix, step, count)) {
        sketch.update(value);
      }
      CompactSketch compact = sketch.compact();
      Files.write(out.resolve(name + ".bin"), compact.toByteArray());
      Files.write(out.resolve(name + ".v4.bin"), compact.toByteArrayCompressed());
      CompactSketch reread = CompactSketch.wrap(Memory.wrap(compact.toByteArrayCompressed()));
      if (reread.getRetainedEntries(true) != compact.getRetainedEntries(true)) {
        throw new IllegalStateException("v4 round trip failed for " + name);
      }
      cases.add(String.format(
          "{\"name\":\"%s\",\"family\":\"%s\",\"lg_k\":%d,\"p\":%s,\"input\":%s,\"update\":%s,\"compact\":%s}",
          name, family, lgK, Float.toString(p), input(kind, prefix, step, count), stats(sketch), stats(compact)));
    }

    // Iceberg's Spark ThetaSketchAgg: per-partition Alpha sketches, merged with
    // new SetOperationBuilder().buildUnion.union(buffer, input), starting from an empty Alpha buffer.
    Object[][] ndvSpecs = {
      {"ndv-empty", new Object[][] {{"strings", "v-", 0L, 0}}},
      {"ndv-strings-1", new Object[][] {{"strings", "one-", 0L, 1}}},
      {"ndv-strings-3000", new Object[][] {{"strings", "value-", 0L, 3000}}},
      {"ndv-longs-4097", new Object[][] {{"longs", "", 7919L, 4097}}},
      {"ndv-strings-5000", new Object[][] {{"strings", "value-", 0L, 5000}}},
      {"ndv-longs-100000", new Object[][] {{"longs", "", 1L, 100000}}},
      {"ndv-strings-1000000", new Object[][] {{"strings", "value-", 0L, 1000000}}},
      {"ndv-three-partitions", new Object[][] {
          {"strings", "a-", 0L, 30000}, {"strings", "b-", 0L, 2000}, {"longs", "", 5L, 60000}}},
    };
    List<String> ndv = new ArrayList<>();
    for (Object[] spec : ndvSpecs) {
      String name = (String) spec[0];
      Object[][] partitions = (Object[][]) spec[1];
      Sketch buffer = UpdateSketch.builder().setFamily(Family.ALPHA).build();
      List<String> inputsJson = new ArrayList<>();
      for (Object[] part : partitions) {
        UpdateSketch partial = UpdateSketch.builder().setFamily(Family.ALPHA).build();
        for (byte[] value : inputs((String) part[0], (String) part[1], (Long) part[2], (Integer) part[3])) {
          partial.update(value);
        }
        CompactSketch serialized = CompactSketch.wrap(Memory.wrap(partial.compact().toByteArray()));
        Union union = new SetOperationBuilder().buildUnion();
        buffer = union.union(buffer, serialized);
        inputsJson.add(input((String) part[0], (String) part[1], (Long) part[2], (Integer) part[3]));
      }
      CompactSketch result = buffer.compact();
      Files.write(out.resolve(name + ".bin"), result.toByteArray());
      ndv.add(String.format("{\"name\":\"%s\",\"partitions\":[%s],\"ndv\":%d,\"result\":%s}",
          name, String.join(",", inputsJson), (long) result.getEstimate(), stats(result)));
    }

    // Raw binomial bounds over a grid that reaches every branch.
    List<String> grid = new ArrayList<>();
    long[] counts = {0, 1, 2, 3, 5, 10, 50, 100, 119, 120, 121, 500, 4096, 100000};
    double[] thetas = {1.0, 0.999995, 0.9, 0.5, 0.3, 0.1, 0.01, 0.001, 1e-6};
    for (long n : counts) {
      for (double theta : thetas) {
        for (int sd = 1; sd <= 3; sd++) {
          grid.add(String.format("[%d,%s,%d,%s,%s]", n, num(theta), sd,
              num(BinomialBoundsN.getLowerBound(n, theta, sd, false)),
              num(BinomialBoundsN.getUpperBound(n, theta, sd, false))));
        }
      }
    }

    String json = "{\"sketches\":[\n" + String.join(",\n", cases) + "\n],\"ndv\":[\n" + String.join(",\n", ndv)
        + "\n],\"binomial\":[\n" + String.join(",\n", grid) + "\n],\"lb_equiv\":" + table("lbEquivTable")
        + ",\"ub_equiv\":" + table("ubEquivTable") + "}\n";
    Files.writeString(out.resolve("cases.json"), json);
    System.out.println("theta: " + cases.size() + " sketches, " + ndv.size() + " ndv merges, " + grid.size() + " bounds");
  }

  static String table(String field) {
    try {
      Class<?> cls = Class.forName("org.apache.datasketches.thetacommon.EquivTables");
      Field f = cls.getDeclaredField(field);
      f.setAccessible(true);
      double[] values = (double[]) f.get(null);
      StringBuilder sb = new StringBuilder("[");
      for (int i = 0; i < values.length; i++) {
        sb.append(i == 0 ? "" : ",").append(num(values[i]));
      }
      return sb.append("]").toString();
    } catch (ReflectiveOperationException e) {
      throw new IllegalStateException(e);
    }
  }
}
