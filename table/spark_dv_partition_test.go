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
	"os"
	"slices"
	"strings"

	"github.com/artie-labs/iceberg-go"
	"github.com/artie-labs/iceberg-go/catalog"
	"github.com/artie-labs/iceberg-go/internal/recipe"
	"github.com/artie-labs/iceberg-go/table"
)

// iceCatalogArgs adds a SparkCatalog "ice" on the REST catalog. The session catalog does not resolve Iceberg system
// functions or every metadata column, so checks read through ice.
func iceCatalogArgs() []string {
	confs := []string{
		"spark.sql.catalog.ice=org.apache.iceberg.spark.SparkCatalog",
		"spark.sql.catalog.ice.type=rest",
		"spark.sql.catalog.ice.uri=http://rest:8181",
		"spark.sql.catalog.ice.io-impl=org.apache.iceberg.aws.s3.S3FileIO",
		"spark.sql.catalog.ice.s3.endpoint=http://object-store:9000",
		"spark.sql.catalog.ice.s3.path-style-access=true",
		"spark.sql.catalog.ice.warehouse=s3://warehouse",
	}
	args := make([]string, 0, 2*len(confs))
	for _, c := range confs {
		args = append(args, "--conf", c)
	}

	return args
}

type sparkDVState struct {
	DVs           int              `json:"dvs"`
	PosDeletes    int              `json:"pos_deletes"`
	NullRegionDVs int              `json:"null_region_dvs"`
	OrphanDVs     []string         `json:"orphan_dvs"`
	BadDV         []string         `json:"bad_dv"`
	Dup           []string         `json:"dup"`
	DVPaths       []sparkDVPath    `json:"dv_paths"`
	Rows          []map[string]any `json:"rows"`
}

type sparkDVPath struct {
	Data string `json:"data"`
	DV   string `json:"dv"`
}

// dvByDataFile maps each data file to the Puffin file that holds its DV.
func (st sparkDVState) dvByDataFile() map[string]string {
	out := make(map[string]string, len(st.DVPaths))
	for _, p := range st.DVPaths {
		out[p.Data] = p.DV
	}

	return out
}

// sparkDVs reads the rows and the deletion vectors of default.<name> in one Spark statement. orphan_dvs lists DVs
// whose data file is gone; bad_dv lists DVs whose partition differs from their data file's partition; dup lists
// data files with more than one DV.
func (s *SparkIntegrationTestSuite) sparkDVs(name string) (sparkDVState, string) {
	t := "ice.default." + name
	sql := fmt.Sprintf(`SELECT to_json(named_struct(
  'dvs', (SELECT count(*) FROM %[1]s.delete_files WHERE content = 1 AND upper(file_format) = 'PUFFIN'),
  'pos_deletes', (SELECT count(*) FROM %[1]s.delete_files WHERE content = 1 AND upper(file_format) <> 'PUFFIN'),
  'null_region_dvs', (SELECT count(*) FROM %[1]s.delete_files d JOIN %[1]s.data_files f
    ON d.referenced_data_file = f.file_path WHERE f.`+"`partition`"+`.region IS NULL),
  'orphan_dvs', (SELECT collect_list(d.file_path) FROM %[1]s.delete_files d LEFT ANTI JOIN %[1]s.data_files f
    ON d.referenced_data_file = f.file_path WHERE d.content = 1),
  'bad_dv', (SELECT collect_list(d.file_path) FROM %[1]s.delete_files d JOIN %[1]s.data_files f
    ON d.referenced_data_file = f.file_path WHERE NOT (to_json(d.`+"`partition`"+`) <=> to_json(f.`+"`partition`"+`))),
  'dup', (SELECT collect_list(referenced_data_file) FROM (SELECT referenced_data_file FROM %[1]s.delete_files
    WHERE referenced_data_file IS NOT NULL GROUP BY referenced_data_file HAVING count(*) > 1)),
  'dv_paths', (SELECT collect_list(named_struct('data', referenced_data_file, 'dv', file_path))
    FROM %[1]s.delete_files WHERE content = 1),
  'rows', (SELECT array_sort(collect_list(named_struct('id', id, 'region', region, 'name', name,
    'amount', CAST(amount AS STRING)))) FROM %[1]s))) AS j`, t)
	out, err := recipe.ExecuteSpark(s.T(), "./validation.py", append([]string{"--sql", sql}, iceCatalogArgs()...)...)
	s.Require().NoError(err)
	for line := range strings.SplitSeq(out, "\n") {
		if strings.HasPrefix(line, "|{") {
			j := strings.TrimRight(strings.TrimPrefix(line, "|"), " |")
			dec := json.NewDecoder(strings.NewReader(j))
			dec.UseNumber()
			var st sparkDVState
			s.Require().NoError(dec.Decode(&st), j)

			return st, j
		}
	}
	s.FailNow("no JSON row in spark output", out)

	return sparkDVState{}, ""
}

func dvRowKeys(rows []map[string]any) []string {
	out := make([]string, 0, len(rows))
	for _, r := range rows {
		amount := r["amount"]
		if a, ok := amount.(string); ok {
			amount = json.Number(a) // Go scans and Spark print decimals differently
		}
		out = append(out, strings.Join([]string{canon(r["id"]), canon(r["region"]), canon(r["name"]), canon(amount)}, " "))
	}
	slices.Sort(out)

	return out
}

func (s *SparkIntegrationTestSuite) TestSparkDeletionVectorsPartitionedV3() {
	s.requireSpark4()

	name := fmt.Sprintf("go_spark_dv_part_%d", os.Getpid())
	ident := catalog.ToIdentifier("default", name)
	_ = s.cat.DropTable(s.ctx, ident)
	defer func() { _ = s.cat.DropTable(s.ctx, ident) }()

	sc := iceberg.NewSchema(0,
		iceberg.NestedField{ID: 1, Name: "id", Type: iceberg.PrimitiveTypes.Int64, Required: true},
		iceberg.NestedField{ID: 2, Name: "region", Type: iceberg.PrimitiveTypes.String},
		iceberg.NestedField{ID: 3, Name: "name", Type: iceberg.PrimitiveTypes.String},
		iceberg.NestedField{ID: 4, Name: "amount", Type: iceberg.MustDecimalTypeOf(10, 2)},
	)
	spec := iceberg.NewPartitionSpec(
		iceberg.PartitionField{SourceIDs: []int{2}, FieldID: 1000, Name: "region", Transform: iceberg.IdentityTransform{}},
		iceberg.PartitionField{SourceIDs: []int{1}, FieldID: 1001, Name: "id_bucket", Transform: iceberg.BucketTransform{NumBuckets: 4}},
		iceberg.PartitionField{SourceIDs: []int{3}, FieldID: 1002, Name: "name_trunc", Transform: iceberg.TruncateTransform{Width: 2}},
	)
	tbl, err := s.cat.CreateTable(s.ctx, ident, sc, catalog.WithPartitionSpec(&spec), catalog.WithProperties(iceberg.Properties{
		table.PropertyFormatVersion: "3",
		table.WriteDeleteModeKey:    table.WriteModeMergeOnRead,
	}))
	s.Require().NoError(err)

	expected := map[int64]map[string]any{}
	regions := []any{"us", "eu", nil}
	names := []any{nil, "", "ab", "abc", "ünïcødé"}
	newRows := func(from, to int64) []map[string]any {
		var rows []map[string]any
		for i := from; i <= to; i++ {
			r := map[string]any{"id": i, "region": regions[(i/3)%3], "name": names[(i/2)%5], "amount": nil}
			if i%7 != 0 {
				r["amount"] = fmt.Sprintf("%d.%02d", i-100, i%100)
			}
			expected[i] = r
			rows = append(rows, r)
		}

		return rows
	}
	deleteWhere := func(pred func(r map[string]any) bool) {
		for id, r := range expected {
			if pred(r) {
				delete(expected, id)
			}
		}
	}
	want := func() []string { return dvRowKeys(slices.Collect(maps.Values(expected))) }
	goRows := func() []string {
		tbl, err = s.cat.LoadTable(s.ctx, ident)
		s.Require().NoError(err)
		rows, err := goScan(s.ctx, tbl)
		s.Require().NoError(err)

		return dvRowKeys(rows)
	}
	checkSpark := func(stage string) sparkDVState {
		st, j := s.sparkDVs(name)
		s.Require().Positive(st.DVs, "%s: no deletion vectors, so nothing is checked: %s", stage, j)
		s.Require().Zero(st.PosDeletes, "%s: position delete files that are not DVs on a v3 table", stage)
		s.Require().Empty(st.OrphanDVs, "%s: DVs whose data file is gone", stage)
		s.Require().Empty(st.BadDV, "%s: DV partition differs from its data file's partition", stage)
		s.Require().Empty(st.Dup, "%s: data files with more than one DV", stage)
		s.Require().Equal(want(), dvRowKeys(st.Rows), "%s: spark rows", stage)

		return st
	}

	// Two appends so most partitions hold two files.
	for _, r := range [][2]int64{{1, 100}, {101, 200}} {
		tbl, err = goAppend(s.ctx, tbl, newRows(r[0], r[1]))
		s.Require().NoError(err)
	}

	// The id predicate splits files, so Spark writes DVs instead of dropping whole files.
	_, err = recipe.ExecuteSpark(s.T(), "./validation.py", "--sql",
		fmt.Sprintf("DELETE FROM default.%s WHERE id %% 3 = 0 OR name IS NULL", name))
	s.Require().NoError(err)
	deleteWhere(func(r map[string]any) bool { return r["id"].(int64)%3 == 0 || r["name"] == nil })

	st := checkSpark("spark delete")
	s.Require().Positive(st.NullRegionDVs, "no DV on a data file with a null region partition")
	s.Require().Equal(want(), goRows(), "go scan after spark delete")

	sparkDV := st.dvByDataFile()

	// A Go delete on files that already carry Spark DVs must merge them.
	tbl, err = tbl.Delete(s.ctx, iceberg.NewOr(
		iceberg.EqualTo(iceberg.Reference("name"), "abc"),
		iceberg.LessThan(iceberg.Reference("id"), int64(40))), nil)
	s.Require().NoError(err)
	deleteWhere(func(r map[string]any) bool { return r["name"] == "abc" || r["id"].(int64) < 40 })
	tbl, err = goAppend(s.ctx, tbl, newRows(201, 210))
	s.Require().NoError(err)
	s.Require().Equal(want(), goRows(), "go scan after go delete")
	goDV := map[string]string{}
	merged := 0
	for data, dv := range checkSpark("go delete").dvByDataFile() {
		old, ok := sparkDV[data]
		if ok && old == dv {
			continue
		}
		if ok {
			merged++
		}
		goDV[data] = dv
	}
	s.Require().Positive(merged, "the go delete replaced no spark DV")

	// Spark must merge the Go DVs. id % 4 = 1 hits live rows in files whose DV Go wrote.
	_, err = recipe.ExecuteSpark(s.T(), "./validation.py", "--sql",
		fmt.Sprintf("DELETE FROM default.%s WHERE id %% 4 = 1", name))
	s.Require().NoError(err)
	deleteWhere(func(r map[string]any) bool { return r["id"].(int64)%4 == 1 })

	merged = 0
	for data, dv := range checkSpark("second spark delete").dvByDataFile() {
		if old, ok := goDV[data]; ok && old != dv {
			merged++
		}
	}
	s.Require().Positive(merged, "the second spark delete replaced no go DV")
	s.Require().Equal(want(), goRows(), "final go scan")
}

func (s *SparkIntegrationTestSuite) TestSparkConvertPositionDeletesToDeletionVectors() {
	s.requireSpark4()

	name := fmt.Sprintf("go_spark_pos_to_dv_%d", os.Getpid())
	ident := catalog.ToIdentifier("default", name)
	_ = s.cat.DropTable(s.ctx, ident)
	defer func() { _ = s.cat.DropTable(s.ctx, ident) }()

	sc := iceberg.NewSchema(0,
		iceberg.NestedField{ID: 1, Name: "id", Type: iceberg.PrimitiveTypes.Int64, Required: true},
		iceberg.NestedField{ID: 2, Name: "region", Type: iceberg.PrimitiveTypes.String},
		iceberg.NestedField{ID: 3, Name: "name", Type: iceberg.PrimitiveTypes.String},
		iceberg.NestedField{ID: 4, Name: "amount", Type: iceberg.MustDecimalTypeOf(10, 2)},
	)
	spec := iceberg.NewPartitionSpec(
		iceberg.PartitionField{SourceIDs: []int{2}, FieldID: 1000, Name: "region", Transform: iceberg.IdentityTransform{}},
	)
	tbl, err := s.cat.CreateTable(s.ctx, ident, sc, catalog.WithPartitionSpec(&spec), catalog.WithProperties(iceberg.Properties{
		table.PropertyFormatVersion: "2",
		table.WriteDeleteModeKey:    table.WriteModeMergeOnRead,
	}))
	s.Require().NoError(err)

	regions := []any{"us", "eu", nil}
	var expected []map[string]any
	var deleted []int64
	for _, r := range [][2]int64{{1, 60}, {61, 120}} {
		var rows []map[string]any
		for i := r[0]; i <= r[1]; i++ {
			row := map[string]any{
				"id": i, "region": regions[(i/3)%3], "name": fmt.Sprintf("n%d", i),
				"amount": fmt.Sprintf("%d.%02d", i, i%100),
			}
			rows = append(rows, row)
			if i%3 == 0 {
				deleted = append(deleted, i)
			} else {
				expected = append(expected, row)
			}
		}
		tbl, err = goAppend(s.ctx, tbl, rows)
		s.Require().NoError(err)
	}

	// On v2 a merge-on-read delete that splits files writes Parquet position deletes.
	tbl, err = tbl.Delete(s.ctx, iceberg.IsIn(iceberg.Reference("id"), deleted...), nil)
	s.Require().NoError(err)
	tx := tbl.NewTransaction()
	s.Require().NoError(tx.UpgradeFormatVersion(3))
	tbl, err = tx.Commit(s.ctx)
	s.Require().NoError(err)

	want := dvRowKeys(expected)
	check := func(stage string) (sparkDVState, string) {
		st, j := s.sparkDVs(name)
		s.Require().Equal(want, dvRowKeys(st.Rows), "%s: spark rows", stage)
		loaded, err := s.cat.LoadTable(s.ctx, ident)
		s.Require().NoError(err)
		rows, err := goScan(s.ctx, loaded)
		s.Require().NoError(err)
		s.Require().Equal(want, dvRowKeys(rows), "%s: go rows", stage)

		return st, j
	}

	st, j := check("before conversion")
	s.Require().Positive(st.PosDeletes, "no position delete files to convert: %s", j)
	s.Require().Zero(st.DVs, j)

	result, err := tbl.ConvertPositionDeletesToDeletionVectors(s.ctx)
	s.Require().NoError(err)
	s.Require().Positive(result.AddedDeletionVectors)

	st, j = check("after conversion")
	s.Require().Zero(st.PosDeletes, "position delete files left after conversion: %s", j)
	s.Require().Equal(result.AddedDeletionVectors, st.DVs, j)
	s.Require().Positive(st.NullRegionDVs, "no DV on a data file with a null region partition: %s", j)
	s.Require().Empty(st.OrphanDVs, "DVs whose data file is gone")
	s.Require().Empty(st.BadDV, "DV partition differs from its data file's partition")
	s.Require().Empty(st.Dup, "data files with more than one DV")
}
