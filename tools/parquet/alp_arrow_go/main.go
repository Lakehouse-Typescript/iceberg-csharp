// Cross-checks the C# ALP (Adaptive Lossless floating-Point) encoding against arrow-go.
//
//	read <file.parquet> <out.json>   reads every FLOAT/DOUBLE column with arrow-go and writes the bits it decoded
//	write <dir>                      writes arrow_go_alp_*.parquet files with arrow-go's ALP writer, each with an
//	                                 .expected.json holding the bits that were written
//
// The JSON form is {"rows": N, "columns": {"<name>": {"encodings": [...], "sha256": "<hex>", "bits": ["<hex>" | null, ...]}}}
// (see column.finish).
// Run it through tools/parquet/alp_arrow_go.sh, which builds it against a local arrow-go checkout offline.
package main

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"math"
	"math/rand"
	"os"
	"path/filepath"
	"sort"
	"strconv"

	"github.com/apache/arrow-go/v18/parquet"
	"github.com/apache/arrow-go/v18/parquet/compress"
	"github.com/apache/arrow-go/v18/parquet/file"
	"github.com/apache/arrow-go/v18/parquet/schema"
)

type column struct {
	Encodings []string `json:"encodings,omitempty"`
	// SHA256 is the hex SHA-256 of the column's values in row order: 0x00 for a null, otherwise 0x01 and the
	// little-endian bits of the value. Bits lists the values themselves for files of up to maxListedRows rows.
	SHA256 string    `json:"sha256"`
	Bits   []*string `json:"bits,omitempty"`
}

const maxListedRows = 2000

// finish computes the digest of the listed bits and drops the list for large files.
func (c *column) finish(rows int64) {
	h := sha256.New()
	for _, b := range c.Bits {
		if b == nil {
			h.Write([]byte{0})
			continue
		}
		v, err := strconv.ParseUint(*b, 16, 64)
		if err != nil {
			panic(err)
		}
		h.Write([]byte{1})
		var buf [8]byte
		binary.LittleEndian.PutUint64(buf[:], v)
		h.Write(buf[:len(*b)/2])
	}
	c.SHA256 = hex.EncodeToString(h.Sum(nil))
	if rows > maxListedRows {
		c.Bits = nil
	}
}

type dump struct {
	Rows    int64              `json:"rows"`
	Columns map[string]*column `json:"columns"`
}

func main() {
	if len(os.Args) < 3 {
		fmt.Fprintln(os.Stderr, "usage: alp_arrow_go read <file> <out.json> | write <dir>")
		os.Exit(2)
	}
	var err error
	switch os.Args[1] {
	case "read":
		err = read(os.Args[2], os.Args[3])
	case "write":
		err = writeAll(os.Args[2])
	default:
		err = fmt.Errorf("unknown command %q", os.Args[1])
	}
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

func hex32(v float32) *string { s := fmt.Sprintf("%08x", math.Float32bits(v)); return &s }
func hex64(v float64) *string { s := fmt.Sprintf("%016x", math.Float64bits(v)); return &s }

func read(path, out string) error {
	reader, err := file.OpenParquetFile(path, false)
	if err != nil {
		return err
	}
	defer reader.Close()

	result := dump{Rows: reader.NumRows(), Columns: map[string]*column{}}
	sc := reader.MetaData().Schema
	for c := 0; c < sc.NumColumns(); c++ {
		desc := sc.Column(c)
		if desc.PhysicalType() != parquet.Types.Float && desc.PhysicalType() != parquet.Types.Double {
			continue
		}
		col := &column{}
		encodings := map[string]bool{}
		for g := 0; g < reader.NumRowGroups(); g++ {
			rg := reader.RowGroup(g)
			meta, err := rg.MetaData().ColumnChunk(c)
			if err != nil {
				return err
			}
			for _, e := range meta.Encodings() {
				encodings[e.String()] = true
			}
			bits, err := readColumn(rg, c, int(rg.NumRows()))
			if err != nil {
				return fmt.Errorf("%s row group %d: %w", desc.Path(), g, err)
			}
			col.Bits = append(col.Bits, bits...)
		}
		for e := range encodings {
			col.Encodings = append(col.Encodings, e)
		}
		sort.Strings(col.Encodings)
		col.finish(result.Rows)
		result.Columns[desc.Path()] = col
	}
	return writeJSON(out, result)
}

// readColumn reads one column chunk with the low-level column reader (packed values plus definition levels).
func readColumn(rg *file.RowGroupReader, c, rows int) ([]*string, error) {
	cr, err := rg.Column(c)
	if err != nil {
		return nil, err
	}
	defer cr.Close()
	maxDef := cr.Descriptor().MaxDefinitionLevel()
	defs := make([]int16, rows)
	var values []*string
	switch r := cr.(type) {
	case *file.Float32ColumnChunkReader:
		buf := make([]float32, rows)
		total, n, err := readAll(rows, func(off, nvals int) (int64, int, error) {
			return r.ReadBatch(int64(rows-off), buf[nvals:], defs[off:], nil)
		})
		if err != nil {
			return nil, err
		}
		values = assemble(total, n, defs, maxDef, func(i int) *string { return hex32(buf[i]) })
	case *file.Float64ColumnChunkReader:
		buf := make([]float64, rows)
		total, n, err := readAll(rows, func(off, nvals int) (int64, int, error) {
			return r.ReadBatch(int64(rows-off), buf[nvals:], defs[off:], nil)
		})
		if err != nil {
			return nil, err
		}
		values = assemble(total, n, defs, maxDef, func(i int) *string { return hex64(buf[i]) })
	default:
		return nil, fmt.Errorf("unexpected reader %T", cr)
	}
	return values, nil
}

func readAll(rows int, batch func(off, nvals int) (int64, int, error)) (int, int, error) {
	off, nvals := 0, 0
	for off < rows {
		total, n, err := batch(off, nvals)
		if err != nil {
			return 0, 0, err
		}
		if total == 0 {
			return 0, 0, fmt.Errorf("read stalled at row %d of %d", off, rows)
		}
		off += int(total)
		nvals += n
	}
	return off, nvals, nil
}

func assemble(total, n int, defs []int16, maxDef int16, value func(int) *string) []*string {
	out := make([]*string, total)
	v := 0
	for i := 0; i < total; i++ {
		if maxDef == 0 || defs[i] == maxDef {
			out[i] = value(v)
			v++
		}
	}
	if v != n {
		panic(fmt.Sprintf("assembled %d values, reader returned %d", v, n))
	}
	return out
}

func writeJSON(path string, v any) error {
	data, err := json.Marshal(v)
	if err != nil {
		return err
	}
	return os.WriteFile(path, append(data, '\n'), 0o644)
}

// ---------------------------------------------------------------- writing

// sample returns row i of a deterministic mix covering ALP's cases: 2-digit decimals, special values
// (NaN payloads, infinities, signed zero, subnormals), full-mantissa values, large magnitudes, constants.
func sample(rnd *rand.Rand, i int) float64 {
	base := math.Round((rnd.Float64()*20-10)*100) / 100
	switch {
	case i%1000 == 1:
		return math.Float64frombits(0x7ff800deadbeef00)
	case i%1000 == 2:
		return math.Float64frombits(0xfff8000000000001)
	case i%1000 == 3:
		return math.Inf(1)
	case i%1000 == 4:
		return math.Inf(-1)
	case i%1000 == 5:
		return math.Copysign(0, -1)
	case i%1000 == 6:
		return math.SmallestNonzeroFloat64
	}
	switch (i / 256) % 6 {
	case 1:
		return rnd.Float64() * 1000
	case 2:
		v := rnd.Int63n(8e18)
		if rnd.Intn(2) == 0 {
			v = -v
		}
		return float64(v)
	case 3:
		return 7.77
	case 4:
		return math.Round((rnd.Float64()*20-10)*10000) / 10000
	default:
		return base
	}
}

func floatSample(rnd *rand.Rand, i int) float32 {
	switch i % 1000 {
	case 1:
		return math.Float32frombits(0x7fc0dead)
	case 2:
		return math.Float32frombits(0xffc00001)
	case 6:
		return math.SmallestNonzeroFloat32
	}
	return float32(sample(rnd, i))
}

func writeAll(dir string) error {
	for _, cfg := range []struct {
		name       string
		vectorSize int
		pageSize   int64
	}{
		{"arrow_go_alp_1024", 1024, 1 << 20},
		{"arrow_go_alp_64_small_pages", 64, 4096},
	} {
		if err := writeFile(filepath.Join(dir, cfg.name+".parquet"), cfg.vectorSize, cfg.pageSize); err != nil {
			return fmt.Errorf("%s: %w", cfg.name, err)
		}
	}
	return nil
}

func writeFile(path string, vectorSize int, pageSize int64) error {
	const rows = 5000
	rnd := rand.New(rand.NewSource(42))
	f := make([]float32, 0, rows)
	d := make([]float64, 0, rows)
	r := make([]float64, rows)
	fDefs := make([]int16, rows)
	dDefs := make([]int16, rows)
	expected := dump{Rows: rows, Columns: map[string]*column{
		"f": {}, "d": {}, "r": {},
	}}
	for i := 0; i < rows; i++ {
		if i%97 == 0 {
			expected.Columns["f"].Bits = append(expected.Columns["f"].Bits, nil)
		} else {
			v := floatSample(rnd, i)
			f = append(f, v)
			fDefs[i] = 1
			expected.Columns["f"].Bits = append(expected.Columns["f"].Bits, hex32(v))
		}
		if i%89 == 0 {
			expected.Columns["d"].Bits = append(expected.Columns["d"].Bits, nil)
		} else {
			v := sample(rnd, i)
			d = append(d, v)
			dDefs[i] = 1
			expected.Columns["d"].Bits = append(expected.Columns["d"].Bits, hex64(v))
		}
		r[i] = sample(rnd, i)
		expected.Columns["r"].Bits = append(expected.Columns["r"].Bits, hex64(r[i]))
	}

	sc, err := schema.NewGroupNode("schema", parquet.Repetitions.Required, schema.FieldList{
		schema.NewFloat32Node("f", parquet.Repetitions.Optional, 1),
		schema.NewFloat64Node("d", parquet.Repetitions.Optional, 2),
		schema.NewFloat64Node("r", parquet.Repetitions.Required, 3),
	}, -1)
	if err != nil {
		return err
	}
	props := parquet.NewWriterProperties(
		parquet.WithEncoding(parquet.Encodings.ALP),
		parquet.WithALPEncoding(true),
		parquet.WithALPVectorSize(vectorSize),
		parquet.WithDictionaryDefault(false),
		parquet.WithDataPageSize(pageSize),
		parquet.WithCompression(compress.Codecs.Zstd),
		parquet.WithStats(true),
	)
	var sink bytes.Buffer
	writer := file.NewParquetWriter(&sink, sc, file.WithWriterProps(props))
	rgw := writer.AppendRowGroup()
	for c := 0; c < 3; c++ {
		cw, err := rgw.NextColumn()
		if err != nil {
			return err
		}
		switch c {
		case 0:
			_, err = cw.(*file.Float32ColumnChunkWriter).WriteBatch(f, fDefs, nil)
		case 1:
			_, err = cw.(*file.Float64ColumnChunkWriter).WriteBatch(d, dDefs, nil)
		default:
			_, err = cw.(*file.Float64ColumnChunkWriter).WriteBatch(r, nil, nil)
		}
		if err != nil {
			return err
		}
		if err := cw.Close(); err != nil {
			return err
		}
	}
	if err := rgw.Close(); err != nil {
		return err
	}
	if err := writer.Close(); err != nil {
		return err
	}
	for _, c := range expected.Columns {
		c.finish(rows)
	}
	if err := os.WriteFile(path, sink.Bytes(), 0o644); err != nil {
		return err
	}
	return writeJSON(path+".expected.json", expected)
}
