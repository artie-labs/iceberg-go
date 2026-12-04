// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

//go:build integration

package table_test

import (
	"encoding/json"
	"fmt"
	"maps"
	"math/big"
	"math/rand"
	"os"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/decimal128"
	"github.com/artie-labs/iceberg-go"
	"github.com/artie-labs/iceberg-go/catalog"
	"github.com/artie-labs/iceberg-go/internal/recipe"
	"github.com/artie-labs/iceberg-go/table"
)

// The partition oracle writes a randomly partitioned (bucket, truncate, optional identity) merge-on-read table from Go
// with appends, deletes and merges. It checks a Go scan after every op and a Go scan filtered on a partition source
// column at the end, then asks Spark for the rows and for every row whose _partition differs from Spark's own
// bucket/truncate/identity of the row.
// Opt-in: PARTITION_ORACLE_SEEDS=1,2,3,4 make integration-oracle-partition. Replay a failure with its seed.

var (
	partDecimal = iceberg.MustDecimalTypeOf(10, 2)
	partTypes   = []iceberg.PrimitiveType{
		iceberg.PrimitiveTypes.Int32, iceberg.PrimitiveTypes.Int64, iceberg.PrimitiveTypes.String,
		iceberg.PrimitiveTypes.Date, iceberg.PrimitiveTypes.TimestampTz, partDecimal,
	}
	// Seed k buckets c0 of partBucketTypes[k%5] and truncates c1 of partTruncTypes[k%4]; id is always bucketed too.
	partBucketTypes = []iceberg.PrimitiveType{
		partDecimal, iceberg.PrimitiveTypes.Int32, iceberg.PrimitiveTypes.Date,
		iceberg.PrimitiveTypes.TimestampTz, iceberg.PrimitiveTypes.String,
	}
	partTruncTypes = []iceberg.PrimitiveType{
		partDecimal, iceberg.PrimitiveTypes.Int64, iceberg.PrimitiveTypes.String, iceberg.PrimitiveTypes.Int32,
	}
	partStrings = []string{"", "a", "it's", "ünïcødé", "abcdef", strings.Repeat("x", 40)}
)

// partValue returns a model value: dates as strings, timestamps as int64 micros, decimals as json.Number.
func partValue(rng *rand.Rand, t iceberg.PrimitiveType) any {
	if rng.Intn(5) == 0 {
		return nil
	}
	switch t {
	case iceberg.PrimitiveTypes.Int32:
		return int32(rng.Intn(21) - 10)
	case iceberg.PrimitiveTypes.Int64:
		return int64(rng.Intn(61) - 10)
	case iceberg.PrimitiveTypes.String:
		return partStrings[rng.Intn(len(partStrings))]
	case iceberg.PrimitiveTypes.Date:
		return time.Date(1969, 12, 20+rng.Intn(60), 0, 0, 0, 0, time.UTC).Format(time.DateOnly)
	case iceberg.PrimitiveTypes.TimestampTz:
		return -int64(time.Hour/time.Microsecond)*24 + int64(rng.Intn(16))*int64(5*time.Hour/time.Microsecond) + int64(rng.Intn(3))
	default:
		return json.Number(big.NewRat(int64(rng.Intn(41)-20)*25, 100).FloatString(2))
	}
}

func partNewRows(o *oracle, n int) []map[string]any {
	out := make([]map[string]any, n)
	for i := range out {
		o.nextID++
		row := map[string]any{"id": o.nextID}
		for _, c := range o.cols[1:] {
			row[c.name] = partValue(o.rng, c.typ)
		}
		out[i] = row
		o.rows[o.nextID] = row
	}

	return out
}

// partNorm rewrites Go scan values into model form.
func partNorm(cols []oracleCol, rows []map[string]any) ([]map[string]any, error) {
	for _, r := range rows {
		for _, c := range cols {
			s, ok := r[c.name].(string)
			switch {
			case !ok:
			case c.typ == iceberg.PrimitiveTypes.TimestampTz:
				ts, err := time.Parse(time.RFC3339Nano, s)
				if err != nil {
					return nil, err
				}
				r[c.name] = ts.UnixMicro()
			case c.typ == partDecimal:
				r[c.name] = json.Number(s)
			}
		}
	}

	return rows, nil
}

func partLit(c oracleCol, v any) iceberg.Literal {
	switch c.typ {
	case iceberg.PrimitiveTypes.Int32:
		return iceberg.NewLiteral(v.(int32))
	case iceberg.PrimitiveTypes.Int64:
		return iceberg.NewLiteral(v.(int64))
	case iceberg.PrimitiveTypes.String:
		return iceberg.NewLiteral(v.(string))
	case iceberg.PrimitiveTypes.Date:
		d, _ := time.Parse(time.DateOnly, v.(string))

		return iceberg.NewLiteral(iceberg.Date(d.Unix() / 86400))
	case iceberg.PrimitiveTypes.TimestampTz:
		return iceberg.NewLiteral(iceberg.Timestamp(v.(int64)))
	default:
		n, _ := decimal128.FromString(string(v.(json.Number)), 10, 2)

		return iceberg.NewLiteral(iceberg.Decimal{Val: n, Scale: 2})
	}
}

// partFilter returns c IS NULL or c = v for a random column, or id < x, and the same predicate on a model row.
func partFilter(o *oracle, c oracleCol) (iceberg.BooleanExpression, func(map[string]any) bool, string) {
	if c.name == "id" {
		x := 1 + o.rng.Int63n(o.nextID)

		return iceberg.LessThan(iceberg.Reference("id"), x),
			func(r map[string]any) bool { return r["id"].(int64) < x }, fmt.Sprintf("id < %d", x)
	}
	v := partValue(o.rng, c.typ)
	if v == nil {
		return iceberg.IsNull(iceberg.Reference(c.name)),
			func(r map[string]any) bool { return r[c.name] == nil }, c.name + " IS NULL"
	}

	return iceberg.LiteralPredicate(iceberg.OpEQ, iceberg.Reference(c.name), partLit(c, v)),
		func(r map[string]any) bool { return r[c.name] != nil && canon(r[c.name]) == canon(v) },
		fmt.Sprintf("%s = %v", c.name, v)
}

func (s *SparkIntegrationTestSuite) TestPartitionOracle() {
	env := os.Getenv("PARTITION_ORACLE_SEEDS")
	if env == "" {
		s.T().Skip("set PARTITION_ORACLE_SEEDS (e.g. 1,2,3,4) to run the partition oracle")
	}
	for str := range strings.SplitSeq(env, ",") {
		seed, err := strconv.ParseInt(strings.TrimSpace(str), 10, 64)
		s.Require().NoError(err)
		s.Run(fmt.Sprintf("seed=%d", seed), func() {
			e := &oracleEnv{t: s.T(), ctx: s.ctx, cat: s.cat, ns: "default"}
			if msg := e.runPartitionOracle(seed); msg != "" {
				s.Failf("partition oracle mismatch", "replay with PARTITION_ORACLE_SEEDS=%d\n%s", seed, msg)
			}
		})
	}
}

func (e *oracleEnv) runPartitionOracle(seed int64) string {
	o := &oracle{rng: rand.New(rand.NewSource(seed)), rows: map[int64]map[string]any{}}
	fail := func(format string, args ...any) string {
		return "ops:\n  " + strings.Join(o.ops, "\n  ") + "\n" + fmt.Sprintf(format, args...)
	}
	check := func(got []map[string]any, err error, what string) string {
		if err == nil {
			got, err = partNorm(o.cols, got)
		}
		if err != nil {
			return fail("%s: %v", what, err)
		}
		if d := o.diff(got); d != "" {
			return fail("%s differs from model:\n%s", what, d)
		}

		return ""
	}

	o.cols = []oracleCol{
		{"id", iceberg.PrimitiveTypes.Int64},
		{"c0", partBucketTypes[seed%5]},
		{"c1", partTruncTypes[seed%4]},
	}
	for i := range o.rng.Intn(3) {
		o.cols = append(o.cols, oracleCol{fmt.Sprintf("c%d", i+2), partTypes[o.rng.Intn(len(partTypes))]})
	}
	fields := make([]iceberg.NestedField, len(o.cols))
	for i, c := range o.cols {
		fields[i] = iceberg.NestedField{ID: i + 1, Name: c.name, Type: c.typ, Required: i == 0}
	}
	width := 1 + o.rng.Intn(10)
	if o.cols[2].typ == iceberg.PrimitiveTypes.String {
		width = 1 + o.rng.Intn(4)
	}
	parts := []iceberg.PartitionField{
		{SourceIDs: []int{1}, Transform: iceberg.BucketTransform{NumBuckets: 1 + o.rng.Intn(4)}},
		{SourceIDs: []int{2}, Transform: iceberg.BucketTransform{NumBuckets: 1 + o.rng.Intn(16)}},
		{SourceIDs: []int{3}, Transform: iceberg.TruncateTransform{Width: width}},
	}
	if i := 1 + o.rng.Intn(len(o.cols)-1); o.cols[i].typ != iceberg.PrimitiveTypes.TimestampTz && o.rng.Intn(2) == 0 {
		parts = append(parts, iceberg.PartitionField{SourceIDs: []int{i + 1}, Transform: iceberg.IdentityTransform{}})
	}
	var conds []string
	for i := range parts {
		p := &parts[i]
		p.FieldID, p.Name = 1000+i, fmt.Sprintf("p%d", i)
		col := "`" + o.cols[p.SourceIDs[0]-1].name + "`"
		expr := col
		switch t := p.Transform.(type) {
		case iceberg.BucketTransform:
			expr = fmt.Sprintf("ice.system.bucket(%d, %s)", t.NumBuckets, col)
		case iceberg.TruncateTransform:
			expr = fmt.Sprintf("ice.system.truncate(%d, %s)", t.Width, col)
		}
		conds = append(conds, fmt.Sprintf("NOT (_partition.%s <=> %s)", p.Name, expr))
	}
	spec := iceberg.NewPartitionSpec(parts...)

	name := fmt.Sprintf("go_poracle_%d_%d", seed, os.Getpid())
	ident := catalog.ToIdentifier(e.ns, name)
	_ = e.cat.DropTable(e.ctx, ident)
	version := strconv.Itoa(2 + o.rng.Intn(2))
	props := iceberg.Properties{
		table.PropertyFormatVersion:   version,
		table.WriteDeleteModeKey:      table.WriteModeMergeOnRead,
		table.ParquetRowGroupLimitKey: "5",
	}
	tbl, err := e.cat.CreateTable(e.ctx, ident, iceberg.NewSchema(0, fields...),
		catalog.WithPartitionSpec(&spec), catalog.WithProperties(props))
	if err != nil {
		return fail("create: %v", err)
	}
	o.ops = append(o.ops, fmt.Sprintf("create %s v%s cols=%v spec=%s", name, version, o.cols, spec))
	e.t.Log(o.ops[0])

	for step := range 8 {
		switch op := o.rng.Intn(100); {
		case step == 0 || op < 35:
			rows := partNewRows(o, 10+o.rng.Intn(31))
			o.ops = append(o.ops, fmt.Sprintf("go append %d rows", len(rows)))
			if tbl, err = goAppend(e.ctx, tbl, rows); err != nil {
				return fail("go append: %v", err)
			}
		case op < 60:
			filter, match, desc := partFilter(o, o.cols[o.rng.Intn(len(o.cols))])
			o.ops = append(o.ops, "go delete where "+desc)
			if tbl, err = tbl.Delete(e.ctx, filter, nil); err != nil {
				return fail("go delete: %v", err)
			}
			maps.DeleteFunc(o.rows, func(_ int64, r map[string]any) bool { return match(r) })
		default:
			ids := slices.Sorted(maps.Keys(o.rows))
			o.rng.Shuffle(len(ids), func(i, j int) { ids[i], ids[j] = ids[j], ids[i] })
			ids = ids[:min(len(ids), 1+o.rng.Intn(5))]
			rows := partNewRows(o, 1+o.rng.Intn(5))
			for _, id := range ids {
				row := map[string]any{"id": id}
				for _, c := range o.cols[1:] {
					row[c.name] = partValue(o.rng, c.typ)
				}
				o.rows[id] = row
				rows = append(rows, row)
			}
			o.ops = append(o.ops, fmt.Sprintf("go merge %d new rows, replace ids %v", len(rows)-len(ids), ids))
			arrTbl, err := arrowRows(tbl, rows)
			if err != nil {
				return fail("build arrow: %v", err)
			}
			tx := tbl.NewTransaction()
			if len(ids) > 0 {
				err = mergeDelete(e.ctx, tx, version, iceberg.IsIn(iceberg.Reference("id"), ids...), nil)
			}
			if err == nil {
				err = tx.AppendTable(e.ctx, arrTbl, 1000, nil)
			}
			if err == nil {
				tbl, err = tx.Commit(e.ctx)
			}
			arrTbl.Release()
			if err != nil {
				return fail("go merge: %v", err)
			}
		}
		got, err := goScan(e.ctx, tbl)
		if msg := check(got, err, "go scan"); msg != "" {
			return msg
		}
	}

	// A scan filtered on a partition source column prunes by the partition values Go wrote.
	filter, match, desc := partFilter(o, o.cols[1+o.rng.Intn(2)])
	o.ops = append(o.ops, "go scan where "+desc)
	full := o.rows
	o.rows = maps.Clone(full)
	maps.DeleteFunc(o.rows, func(_ int64, r map[string]any) bool { return !match(r) })
	got, err := partScan(e, tbl, filter)
	if msg := check(got, err, "filtered go scan"); msg != "" {
		return msg
	}
	o.rows = full

	cols := make([]string, len(o.cols))
	for i, c := range o.cols {
		col := "`" + c.name + "`"
		switch c.typ {
		case iceberg.PrimitiveTypes.Date, partDecimal:
			col = fmt.Sprintf("CAST(%s AS STRING) AS %s", col, col)
		case iceberg.PrimitiveTypes.TimestampTz:
			col = fmt.Sprintf("unix_micros(%s) AS %s", col, col)
		}
		cols[i] = col
	}
	tbl2 := "ice.default." + name
	sql := fmt.Sprintf("SELECT to_json(named_struct('rows', (SELECT array_sort(collect_list(struct(%s))) FROM %s), "+
		"'bad', (SELECT collect_list(id) FROM %s WHERE %s))) AS j",
		strings.Join(cols, ", "), tbl2, tbl2, strings.Join(conds, " OR "))
	args := append([]string{"--sql", sql}, iceCatalogArgs()...)
	out, err := recipe.ExecuteSpark(e.t, "./validation.py", args...)
	if err != nil {
		return fail("spark read: %v", err)
	}
	var res struct {
		Rows []map[string]any `json:"rows"`
		Bad  []json.Number    `json:"bad"`
	}
	for line := range strings.SplitSeq(out, "\n") {
		if strings.HasPrefix(line, "|{") {
			dec := json.NewDecoder(strings.NewReader(strings.TrimRight(strings.TrimPrefix(line, "|"), " |")))
			dec.UseNumber()
			err = dec.Decode(&res)
			if err == nil && res.Rows == nil {
				res.Rows = []map[string]any{}
			}
		}
	}
	if res.Rows == nil {
		return fail("no JSON row in spark output (%v):\n%s", err, out)
	}
	if msg := check(res.Rows, nil, "spark read"); msg != "" {
		return msg
	}
	if len(res.Bad) > 0 {
		return fail("spark finds _partition differs from the spec's transforms for ids %v", res.Bad)
	}
	_ = e.cat.DropTable(e.ctx, ident)

	return ""
}

func partScan(e *oracleEnv, tbl *table.Table, filter iceberg.BooleanExpression) ([]map[string]any, error) {
	arrTbl, err := tbl.Scan(table.WithRowFilter(filter)).ToArrowTable(e.ctx)
	if err != nil {
		return nil, err
	}
	defer arrTbl.Release()
	rdr := array.NewTableReader(arrTbl, -1)
	defer rdr.Release()
	var rows []map[string]any
	for rdr.Next() {
		b, err := rdr.RecordBatch().MarshalJSON()
		if err != nil {
			return nil, err
		}
		batch, err := decodeRows(b)
		if err != nil {
			return nil, err
		}
		rows = append(rows, batch...)
	}

	return rows, rdr.Err()
}
