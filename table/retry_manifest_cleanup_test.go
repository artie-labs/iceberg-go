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

package table

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"

	"github.com/artie-labs/iceberg-go"
	iceio "github.com/artie-labs/iceberg-go/io"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const retryCleanupLocation = "mem://default/table-location"

// peerHeadsCatalog serves heads in order, one per LoadTable, and stays on the
// last. CommitTable returns errs[n] for its nth call and otherwise applies the
// updates to the head it last served.
type peerHeadsCatalog struct {
	heads    []Metadata
	loads    int
	current  Metadata
	errs     []error
	attempts int
}

func (c *peerHeadsCatalog) LoadTable(_ context.Context, ident Identifier) (*Table, error) {
	c.current = c.heads[min(c.loads, len(c.heads)-1)]
	c.loads++

	return New(ident, c.current, "", nil, c), nil
}

func (c *peerHeadsCatalog) CommitTable(_ context.Context, _ Identifier, _ []Requirement, updates []Update) (Metadata, string, error) {
	n := c.attempts
	c.attempts++
	if n < len(c.errs) && c.errs[n] != nil {
		return nil, "", c.errs[n]
	}
	meta, err := UpdateTableMetadata(c.current, updates, "")
	if err != nil {
		return nil, "", err
	}
	c.current = meta

	return meta, "", nil
}

// landingCatalog calls landed with the updates of the commit it accepts.
type landingCatalog struct {
	*peerHeadsCatalog
	landed func([]Update)
}

func (c *landingCatalog) CommitTable(ctx context.Context, ident Identifier, reqs []Requirement, updates []Update) (Metadata, string, error) {
	meta, loc, err := c.peerHeadsCatalog.CommitTable(ctx, ident, reqs, updates)
	if err == nil {
		c.landed(updates)
	}

	return meta, loc, err
}

// unreadableListIO fails Open for the path in unreadable and records every
// Remove.
type unreadableListIO struct {
	*memIO
	mu         sync.Mutex
	unreadable string
	removed    []string
}

func (u *unreadableListIO) Open(ctx context.Context, name string) (iceio.File, error) {
	u.mu.Lock()
	unreadable := u.unreadable
	u.mu.Unlock()
	if name == unreadable {
		return nil, errors.New("simulated read failure")
	}

	return u.memIO.Open(ctx, name)
}

func (u *unreadableListIO) Remove(ctx context.Context, name string) error {
	u.mu.Lock()
	u.removed = append(u.removed, name)
	u.mu.Unlock()

	return u.memIO.Remove(ctx, name)
}

// retryCleanupFixture is a table on memIO whose base head h0 holds f1 and f2
// in one manifest. Peers then appended f3 (h1) and f5 (h2).
type retryCleanupFixture struct {
	wfs         *memIO
	h0, h1, h2  Metadata
	preExisting []string
}

func newRetryCleanupFixture(t *testing.T, numRetries string, props iceberg.Properties) retryCleanupFixture {
	t.Helper()
	spec := iceberg.NewPartitionSpec()
	all := iceberg.Properties{
		PropertyFormatVersion:        "2",
		CommitNumRetriesKey:          numRetries,
		CommitMinRetryWaitMsKey:      "1",
		CommitMaxRetryWaitMsKey:      "2",
		CommitTotalRetryTimeoutMsKey: "60000",
	}
	maps.Copy(all, props)
	meta, err := NewMetadata(simpleSchema(), &spec, UnsortedSortOrder, retryCleanupLocation, all)
	require.NoError(t, err)

	f := retryCleanupFixture{wfs: newMemIO(1<<20, nil)}
	tbl := newOCCTable(t, meta, f.wfs, &sequentialCatalog{metadata: meta})
	tbl = appendRetryCleanupFiles(t, tbl, "f1", "f2")
	f.h0 = tbl.Metadata()
	tbl = appendRetryCleanupFiles(t, tbl, "f3")
	f.h1 = tbl.Metadata()
	f.h2 = appendRetryCleanupFiles(t, tbl, "f5").Metadata()
	f.preExisting = slices.Sorted(maps.Keys(f.wfs.files))

	return f
}

func retryCleanupFile(t *testing.T, name string) iceberg.DataFile {
	t.Helper()

	return newTestDataFile(t, iceberg.NewPartitionSpec(), retryCleanupLocation+"/data/"+name+".parquet", nil)
}

func appendRetryCleanupFiles(t *testing.T, tbl *Table, names ...string) *Table {
	t.Helper()
	files := make([]iceberg.DataFile, 0, len(names))
	for _, name := range names {
		files = append(files, retryCleanupFile(t, name))
	}
	tx := tbl.NewTransaction()
	require.NoError(t, tx.AddDataFiles(t.Context(), files, nil))
	out, err := tx.Commit(t.Context())
	require.NoError(t, err)

	return out
}

func (f retryCleanupFixture) newTable(t *testing.T, heads []Metadata, errs ...error) (*Table, *peerHeadsCatalog) {
	t.Helper()
	cat := &peerHeadsCatalog{current: f.h0, heads: heads, errs: errs}

	return newOCCTable(t, f.h0, f.wfs, cat), cat
}

func (f retryCleanupFixture) newFiles() []string {
	files := make([]string, 0, len(f.wfs.files))
	for path := range f.wfs.files {
		if !slices.Contains(f.preExisting, path) {
			files = append(files, path)
		}
	}
	slices.Sort(files)

	return files
}

// assertOnlyCommittedFilesAdded checks that the files written since the
// fixture was built are exactly the manifest lists and manifests of the
// snapshots committed on top of the peers, and that each of them is readable.
func (f retryCleanupFixture) assertOnlyCommittedFilesAdded(t *testing.T, committed *Table) {
	t.Helper()
	prior := make(map[int64]struct{})
	for _, s := range f.h2.Snapshots() {
		prior[s.SnapshotID] = struct{}{}
	}

	want := make(map[string]struct{})
	for _, path := range f.preExisting {
		want[path] = struct{}{}
	}
	var added int
	for _, s := range committed.Metadata().Snapshots() {
		if _, ok := prior[s.SnapshotID]; ok {
			continue
		}
		added++
		want[s.ManifestList] = struct{}{}
		manifests, err := s.Manifests(t.Context(), f.wfs)
		require.NoError(t, err, "committed manifest list %s must be readable", s.ManifestList)
		for _, m := range manifests {
			want[m.FilePath()] = struct{}{}
			for _, err := range m.Entries(t.Context(), f.wfs, false) {
				require.NoError(t, err, "committed manifest %s must be readable", m.FilePath())
			}
		}
	}
	require.NotZero(t, added, "the commit must add a snapshot")
	assert.Equal(t, slices.Sorted(maps.Keys(want)), slices.Sorted(maps.Keys(f.wfs.files)),
		"storage must hold the pre-existing files and the committed snapshots' files, nothing else")
}

func headManifests(t *testing.T, tbl *Table, fs *memIO) (*Snapshot, []iceberg.ManifestFile) {
	t.Helper()
	head := tbl.CurrentSnapshot()
	require.NotNil(t, head)
	manifests, err := head.Manifests(t.Context(), fs)
	require.NoError(t, err)

	return head, manifests
}

var retryCleanupProducers = []struct {
	name  string
	props iceberg.Properties
	// mergedOverwrite removes the manifests its merge consumed.
	mergedOverwrite bool
	stage           func(*testing.T, *Transaction)
	checkHead       func(*testing.T, *Snapshot, []iceberg.ManifestFile)
}{
	{
		name:  "merge append",
		props: iceberg.Properties{ManifestMergeEnabledKey: "true", ManifestMinMergeCountKey: "2"},
		stage: func(t *testing.T, tx *Transaction) {
			require.NoError(t, tx.AddDataFiles(t.Context(), []iceberg.DataFile{retryCleanupFile(t, "f4")}, nil))
		},
		checkHead: func(t *testing.T, head *Snapshot, manifests []iceberg.ManifestFile) {
			require.Len(t, manifests, 1, "every manifest must merge into one")
			assert.Equal(t, head.SnapshotID, manifests[0].SnapshotID())
			assert.EqualValues(t, 1, manifests[0].AddedDataFiles())
		},
	},
	{
		name: "overwrite with deletes",
		props: iceberg.Properties{
			ManifestMergeEnabledKey:      "false",
			WriteUpdateIsolationLevelKey: string(IsolationSnapshot),
		},
		stage: func(t *testing.T, tx *Transaction) {
			require.NoError(t, tx.ReplaceDataFiles(t.Context(),
				[]iceberg.DataFile{retryCleanupFile(t, "f1")}, []iceberg.DataFile{retryCleanupFile(t, "f4")}, nil))
		},
		checkHead: func(t *testing.T, head *Snapshot, manifests []iceberg.ManifestFile) {
			var tombstones, rewritten int
			for _, m := range manifests {
				if m.SnapshotID() != head.SnapshotID {
					continue
				}
				if m.DeletedDataFiles() > 0 {
					tombstones++
				}
				if m.ExistingDataFiles() > 0 {
					rewritten++
				}
			}
			assert.Equal(t, 1, tombstones, "the removal of f1 must be written as a tombstone manifest")
			assert.Equal(t, 1, rewritten, "the manifest holding f1 must be rewritten to keep f2")
		},
	},
	{
		name:            "merged overwrite with deletes",
		mergedOverwrite: true,
		props: iceberg.Properties{
			ManifestMergeEnabledKey:      "true",
			ManifestMinMergeCountKey:     "2",
			WriteUpdateIsolationLevelKey: string(IsolationSnapshot),
		},
		stage: func(t *testing.T, tx *Transaction) {
			require.NoError(t, tx.ReplaceDataFiles(t.Context(),
				[]iceberg.DataFile{retryCleanupFile(t, "f1")}, []iceberg.DataFile{retryCleanupFile(t, "f4")}, nil))
		},
		checkHead: func(t *testing.T, head *Snapshot, manifests []iceberg.ManifestFile) {
			require.Len(t, manifests, 1, "the tombstone, the rewritten and the inherited manifests must merge into one")
			assert.Equal(t, head.SnapshotID, manifests[0].SnapshotID())
			assert.EqualValues(t, 1, manifests[0].DeletedDataFiles())
			assert.EqualValues(t, 1, manifests[0].AddedDataFiles())
		},
	},
	{
		name:  "merged row delta",
		props: iceberg.Properties{ManifestMergeEnabledKey: "true", ManifestMinMergeCountKey: "2"},
		stage: func(t *testing.T, tx *Transaction) {
			require.NoError(t, tx.NewRowDelta(nil).AddRows(retryCleanupFile(t, "f4")).Commit(t.Context()))
		},
		checkHead: func(t *testing.T, head *Snapshot, manifests []iceberg.ManifestFile) {
			require.Len(t, manifests, 1, "every manifest must merge into one")
			assert.Equal(t, head.SnapshotID, manifests[0].SnapshotID())
			assert.EqualValues(t, 1, manifests[0].AddedDataFiles())
		},
	},
}

func TestCommitLeavesOnlyCommittedFiles(t *testing.T) {
	runs := []struct {
		name string
		errs []error
	}{
		{name: "first attempt"},
		{name: "after two conflicts", errs: []error{ErrCommitFailed, ErrCommitFailed}},
	}
	for _, p := range retryCleanupProducers {
		for _, run := range runs {
			t.Run(p.name+"/"+run.name, func(t *testing.T) {
				f := newRetryCleanupFixture(t, "2", p.props)
				tbl, cat := f.newTable(t, []Metadata{f.h1, f.h2}, run.errs...)
				tx := tbl.NewTransaction()
				p.stage(t, tx)

				committed, err := tx.Commit(t.Context())
				require.NoError(t, err)
				require.Equal(t, len(run.errs)+1, cat.attempts)
				head, manifests := headManifests(t, committed, f.wfs)
				p.checkHead(t, head, manifests)
				f.assertOnlyCommittedFilesAdded(t, committed)
			})
		}
	}
}

func TestFailedCommitKeepsOnlyStagedFilesUntilResumeLands(t *testing.T) {
	for _, p := range retryCleanupProducers {
		t.Run(p.name, func(t *testing.T) {
			f := newRetryCleanupFixture(t, "2", p.props)
			tbl, cat := f.newTable(t, []Metadata{f.h1, f.h2}, ErrCommitFailed, ErrCommitFailed, ErrCommitFailed)
			tx := tbl.NewTransaction()
			p.stage(t, tx)
			staged := f.newFiles()

			_, err := tx.Commit(t.Context())
			require.ErrorIs(t, err, ErrCommitFailed)
			require.NotErrorIs(t, err, ErrTransactionUnusable)
			require.Equal(t, 3, cat.attempts)
			assert.Equal(t, staged, f.newFiles(), "only the staged files may remain, and all of them")

			committed, err := tx.Commit(t.Context())
			require.NoError(t, err)
			head, manifests := headManifests(t, committed, f.wfs)
			p.checkHead(t, head, manifests)
			f.assertOnlyCommittedFilesAdded(t, committed)
		})
	}
}

func TestRejectedCommitDeletesItsRebuildsAndStaysResumable(t *testing.T) {
	for _, p := range retryCleanupProducers {
		t.Run(p.name, func(t *testing.T) {
			f := newRetryCleanupFixture(t, "2", p.props)
			fs := &unreadableListIO{memIO: f.wfs}
			rejected := fmt.Errorf("%w: simulated metadata update failure", ErrCommitRejected)
			cat := &peerHeadsCatalog{current: f.h0, heads: []Metadata{f.h1, f.h2}, errs: []error{ErrCommitFailed, rejected}}
			tx := newOCCTable(t, f.h0, fs, cat).NewTransaction()
			p.stage(t, tx)
			staged := f.newFiles()

			_, err := tx.Commit(t.Context())
			require.ErrorIs(t, err, ErrCommitRejected)
			require.NotErrorIs(t, err, ErrTransactionUnusable)
			var unknown *commitStateUnknownError
			require.NotErrorAs(t, err, &unknown)
			require.Equal(t, 2, cat.attempts, "a rejection must not be retried")
			assert.Equal(t, staged, f.newFiles(), "only the staged files may remain, and all of them")
			var lists, manifests int
			for _, path := range fs.removed {
				if strings.HasPrefix(filepath.Base(path), "snap-") {
					lists++
				} else {
					manifests++
				}
			}
			assert.NotZero(t, lists, "the rebuilt manifest list must be deleted")
			assert.NotZero(t, manifests, "the rebuilt manifests must be deleted")

			committed, err := tx.Commit(t.Context())
			require.NoError(t, err)
			require.Equal(t, 3, cat.attempts)
			head, headManifestFiles := headManifests(t, committed, f.wfs)
			p.checkHead(t, head, headManifestFiles)
			f.assertOnlyCommittedFilesAdded(t, committed)
		})
	}
}

func TestRejectedExpiryDeletesNothing(t *testing.T) {
	f := newRetryCleanupFixture(t, "2", nil)
	rejected := fmt.Errorf("%w: simulated metadata update failure", ErrCommitRejected)
	cat := &peerHeadsCatalog{current: f.h2, heads: []Metadata{f.h2}, errs: []error{rejected}}
	tx := newOCCTable(t, f.h2, f.wfs, cat).NewTransaction()
	expired := f.h0.CurrentSnapshot()
	require.NoError(t, tx.apply([]Update{NewRemoveSnapshotsUpdate([]int64{expired.SnapshotID}, true)}, nil))
	before := slices.Sorted(maps.Keys(f.wfs.files))

	_, err := tx.Commit(t.Context())
	require.ErrorIs(t, err, ErrCommitRejected)
	assert.Equal(t, before, slices.Sorted(maps.Keys(f.wfs.files)), "a rejected expiry must not run its post-commit deletion")

	_, err = tx.Commit(t.Context())
	require.NoError(t, err)
	assert.NotContains(t, f.wfs.files, expired.ManifestList, "the expiry deletes once its commit lands")
}

// Cleanup must not guess which files a landed commit references when it
// cannot read a committed manifest list.
func TestCommitCleanupSkippedWhenCommittedListUnreadable(t *testing.T) {
	for _, p := range retryCleanupProducers {
		t.Run(p.name, func(t *testing.T) {
			f := newRetryCleanupFixture(t, "2", p.props)
			fs := &unreadableListIO{memIO: f.wfs}
			cat := &landingCatalog{
				peerHeadsCatalog: &peerHeadsCatalog{
					current: f.h0,
					heads:   []Metadata{f.h1, f.h2},
					errs:    []error{ErrCommitFailed, ErrCommitFailed},
				},
				landed: func(updates []Update) {
					for _, u := range updates {
						if su, ok := u.(*addSnapshotUpdate); ok {
							fs.mu.Lock()
							fs.unreadable = su.Snapshot.ManifestList
							fs.mu.Unlock()
						}
					}
				},
			}
			tx := newOCCTable(t, f.h0, fs, cat).NewTransaction()
			p.stage(t, tx)
			staged := f.newFiles()

			committed, err := tx.Commit(t.Context())
			require.NoError(t, err)
			require.Equal(t, 3, cat.attempts)
			require.NotNil(t, committed.CurrentSnapshot())
			require.NotEmpty(t, fs.unreadable)
			after := f.newFiles()
			for _, path := range staged {
				assert.Contains(t, after, path, "superseded staged files must be kept too")
			}
			if !p.mergedOverwrite {
				assert.Empty(t, fs.removed, "nothing may be deleted without reading what the commit references")

				return
			}
			// No manifest list references the consumed manifests, so every
			// list written must stay complete.
			for _, path := range fs.removed {
				assert.False(t, strings.HasPrefix(filepath.Base(path), "snap-"), "manifest list %s must be kept", path)
			}
			for _, path := range after {
				if !strings.HasPrefix(filepath.Base(path), "snap-") {
					continue
				}
				manifests, err := (&Snapshot{ManifestList: path}).Manifests(t.Context(), f.wfs)
				require.NoError(t, err)
				for _, m := range manifests {
					assert.NotContains(t, fs.removed, m.FilePath(), "nothing may be deleted without reading what the commit references")
				}
			}
		})
	}
}

func TestUnknownCommitStateDeletesNoManifests(t *testing.T) {
	for _, p := range retryCleanupProducers {
		t.Run(p.name, func(t *testing.T) {
			f := newRetryCleanupFixture(t, "2", p.props)
			unknown := errors.New("simulated 5xx: internal server error")
			tbl, _ := f.newTable(t, []Metadata{f.h1}, ErrCommitFailed, unknown)
			tx := tbl.NewTransaction()
			p.stage(t, tx)
			before := f.newFiles()

			_, err := tx.Commit(t.Context())
			require.ErrorIs(t, err, unknown)

			after := f.newFiles()
			for _, path := range before {
				assert.Contains(t, after, path, "nothing may be deleted when the commit state is unknown")
			}
			var rebuiltManifests int
			for _, path := range after {
				if !slices.Contains(before, path) && !strings.HasPrefix(filepath.Base(path), "snap-") {
					rebuiltManifests++
				}
			}
			assert.NotZero(t, rebuiltManifests, "the rebuild must have written manifests, all of them kept")
		})
	}
}

// A transaction staging a fast append and then a merging append commits both
// snapshots. The merge consumes the first snapshot's added manifest, which only
// the first committed snapshot still references.
func TestChainedSnapshotsKeepEveryCommittedManifest(t *testing.T) {
	f := newRetryCleanupFixture(t, "1", iceberg.Properties{
		ManifestMergeEnabledKey:  "true",
		ManifestMinMergeCountKey: "2",
	})
	tbl, cat := f.newTable(t, []Metadata{f.h1}, ErrCommitFailed)
	tx := tbl.NewTransaction()

	fastAppend := newFastAppendFilesProducer(OpAppend, tx, f.wfs, nil, nil)
	fastAppend.appendDataFile(retryCleanupFile(t, "f4"))
	updates, reqs, err := fastAppend.commit(t.Context())
	require.NoError(t, err)
	require.NoError(t, tx.apply(updates, reqs))
	require.NoError(t, tx.AddDataFiles(t.Context(), []iceberg.DataFile{retryCleanupFile(t, "f6")}, nil))

	committed, err := tx.Commit(t.Context())
	require.NoError(t, err)
	require.Equal(t, 2, cat.attempts)

	head, manifests := headManifests(t, committed, f.wfs)
	require.Len(t, manifests, 1, "the merging append must merge every manifest")
	require.NotNil(t, head.ParentSnapshotID)
	first := committed.Metadata().SnapshotByID(*head.ParentSnapshotID)
	require.NotNil(t, first)
	firstManifests, err := first.Manifests(t.Context(), f.wfs)
	require.NoError(t, err)
	var firstAdded int
	for _, m := range firstManifests {
		if m.SnapshotID() == first.SnapshotID {
			firstAdded++
		}
	}
	require.Equal(t, 1, firstAdded, "the first snapshot must reference its own added manifest")
	f.assertOnlyCommittedFilesAdded(t, committed)
}

func TestOverwriteMergeOffKeepsManifestOrder(t *testing.T) {
	t.Run("data and delete manifests pass through", func(t *testing.T) {
		mem := newMemIO(1<<20, nil)
		txn := createTestTransaction(t, mem, *iceberg.UnpartitionedSpec)
		sp := newOverwriteFilesProducer(OpOverwrite, txn, mem, nil, nil)
		manifests := []iceberg.ManifestFile{
			iceberg.NewManifestBuilder(2, "data-1.avro", 1, 0, 1).Build(),
			iceberg.NewManifestBuilder(2, "deletes-1.avro", 1, 0, 1).Content(iceberg.ManifestContentDeletes).Build(),
			iceberg.NewManifestBuilder(2, "data-2.avro", 1, 0, 1).Build(),
		}

		got, err := sp.processManifests(t.Context(), manifests)
		require.NoError(t, err)
		assert.Equal(t, manifests, got)
	})
}

// failCreateIO fails every Create after the first ok ones.
type failCreateIO struct {
	*unreadableListIO
	ok int
}

func (f *failCreateIO) Create(ctx context.Context, name string) (iceio.FileWriter, error) {
	if f.ok == 0 {
		return nil, errors.New("simulated create failure")
	}
	f.ok--

	return f.memIO.Create(ctx, name)
}

func TestMergedOverwriteFailureRemovesConsumedManifests(t *testing.T) {
	t.Run("replace data files with a failing merge", func(t *testing.T) {
		f := newRetryCleanupFixture(t, "0", iceberg.Properties{
			ManifestMergeEnabledKey:  "true",
			ManifestMinMergeCountKey: "2",
		})
		// The rewritten, tombstone and added manifests are written; the merge fails.
		fs := &failCreateIO{unreadableListIO: &unreadableListIO{memIO: f.wfs}, ok: 3}
		tx := newOCCTable(t, f.h0, fs, &peerHeadsCatalog{current: f.h0, heads: []Metadata{f.h0}}).NewTransaction()

		err := tx.ReplaceDataFiles(t.Context(),
			[]iceberg.DataFile{retryCleanupFile(t, "f1")}, []iceberg.DataFile{retryCleanupFile(t, "f4")}, nil)
		require.ErrorContains(t, err, "simulated create failure")
		require.Len(t, fs.removed, 2, "the tombstone and the rewritten manifest must be removed")
		for _, path := range f.newFiles() {
			for entry, err := range iceberg.NewManifestBuilder(2, path, 0, 0, 0).Build().Entries(t.Context(), f.wfs, false) {
				require.NoError(t, err)
				assert.Equal(t, iceberg.EntryStatusADDED, entry.Status(), "%s must hold only added entries", path)
			}
		}
	})
}

// landedButConflictCatalog applies the first commit and still reports a
// conflict, as a client retry after a lost response would see.
type landedButConflictCatalog struct {
	current Metadata
	commits int
}

func (c *landedButConflictCatalog) LoadTable(_ context.Context, ident Identifier) (*Table, error) {
	return New(ident, c.current, "", nil, c), nil
}

func (c *landedButConflictCatalog) CommitTable(_ context.Context, _ Identifier, _ []Requirement, updates []Update) (Metadata, string, error) {
	c.commits++
	meta, err := UpdateTableMetadata(c.current, updates, "")
	if err != nil {
		return nil, "", err
	}
	c.current = meta
	if c.commits == 1 {
		return nil, "", ErrCommitFailed
	}

	return meta, "", nil
}

// A retry whose refreshed parent is its own landed snapshot must not delete
// that snapshot's manifests.
func TestLandedCommitRetryKeepsHeadManifests(t *testing.T) {
	for _, tc := range []struct{ name, merge string }{{"merge on", "true"}, {"merge off", "false"}} {
		t.Run(tc.name, func(t *testing.T) {
			f := newRetryCleanupFixture(t, "2", iceberg.Properties{
				ManifestMergeEnabledKey:      tc.merge,
				ManifestMinMergeCountKey:     "2",
				WriteUpdateIsolationLevelKey: string(IsolationSnapshot),
			})
			cat := &landedButConflictCatalog{current: f.h0}
			tx := newOCCTable(t, f.h0, f.wfs, cat).NewTransaction()

			producer := newOverwriteFilesProducer(OpOverwrite, tx, f.wfs, nil, nil)
			producer.appendDataFile(retryCleanupFile(t, "f4"))
			updates, reqs, err := producer.commit(t.Context())
			require.NoError(t, err)
			require.NoError(t, tx.apply(updates, reqs))

			_, err = tx.Commit(t.Context())
			require.Error(t, err)

			head := cat.current.CurrentSnapshot()
			require.NotNil(t, head)
			manifests, err := head.Manifests(t.Context(), f.wfs)
			require.NoError(t, err)
			for _, m := range manifests {
				_, ok := f.wfs.files[m.FilePath()]
				assert.True(t, ok, "manifest %s of the landed snapshot must be kept", m.FilePath())
			}
		})
	}
}

// A retried merged overwrite must keep every peer and existing entry with its
// sequence numbers.
func TestMergedOverwriteRetryKeepsEntries(t *testing.T) {
	type entry struct {
		status            iceberg.ManifestEntryStatus
		dataSeq, fileSeq  int64
		writtenBySnapshot bool
	}
	headEntries := func(t *testing.T, opts ...WriteOption) (map[string]entry, int) {
		// Peers fast-append, so the retry inherits their manifests unmerged.
		f := newRetryCleanupFixture(t, "2", nil)
		tbl, cat := f.newTable(t, []Metadata{f.h1, f.h2}, ErrCommitFailed, ErrCommitFailed)
		tx := tbl.NewTransaction()
		require.NoError(t, tx.SetProperties(iceberg.Properties{
			ManifestMergeEnabledKey:      "true",
			ManifestMinMergeCountKey:     "2",
			WriteUpdateIsolationLevelKey: string(IsolationSnapshot),
		}))
		require.NoError(t, tx.ReplaceDataFiles(t.Context(),
			[]iceberg.DataFile{retryCleanupFile(t, "f1")}, []iceberg.DataFile{retryCleanupFile(t, "f4")}, nil, opts...))
		committed, err := tx.Commit(t.Context())
		require.NoError(t, err)
		require.Equal(t, 3, cat.attempts)
		head, manifests := headManifests(t, committed, f.wfs)
		got := make(map[string]entry)
		for _, m := range manifests {
			for e, err := range m.Entries(t.Context(), f.wfs, false) {
				require.NoError(t, err)
				got[filepath.Base(e.DataFile().FilePath())] = entry{e.Status(), e.DataSequenceNumber(), *e.FileSequenceNumber(), e.SnapshotID() == head.SnapshotID}
			}
		}

		return got, len(manifests)
	}
	for _, tc := range []struct {
		name  string
		opts  []WriteOption
		f4Seq int64
	}{{"inherited data sequence number", nil, 4}, {"explicit data sequence number", []WriteOption{withDataSequenceNumber(1)}, 1}} {
		t.Run(tc.name, func(t *testing.T) {
			got, manifests := headEntries(t, tc.opts...)
			assert.Equal(t, 1, manifests)
			assert.Equal(t, map[string]entry{
				"f1.parquet": {iceberg.EntryStatusDELETED, 1, 1, true},
				"f2.parquet": {iceberg.EntryStatusEXISTING, 1, 1, false},
				"f3.parquet": {iceberg.EntryStatusEXISTING, 2, 2, false},
				"f5.parquet": {iceberg.EntryStatusEXISTING, 3, 3, false},
				"f4.parquet": {iceberg.EntryStatusADDED, tc.f4Seq, 4, true},
			}, got)
		})
	}
}

// conflictThenLandedCatalog loses the first commit to peer, applies the second
// and still reports a conflict, then applies every later one. afterLanding,
// if set, replaces the table once the second commit has landed.
type conflictThenLandedCatalog struct {
	current, peer Metadata
	commits       int
	loadErrAfter  int
	afterLanding  func(Metadata) Metadata
}

func (c *conflictThenLandedCatalog) LoadTable(_ context.Context, ident Identifier) (*Table, error) {
	if c.loadErrAfter > 0 && c.commits >= c.loadErrAfter {
		return nil, errors.New("simulated refresh failure")
	}

	return New(ident, c.current, "", nil, c), nil
}

func (c *conflictThenLandedCatalog) CommitTable(_ context.Context, _ Identifier, reqs []Requirement, updates []Update) (Metadata, string, error) {
	c.commits++
	if c.commits == 1 {
		c.current = c.peer

		return nil, "", ErrCommitFailed
	}
	for _, r := range reqs {
		if err := r.Validate(c.current); err != nil {
			return nil, "", fmt.Errorf("%w: %w", ErrCommitFailed, err)
		}
	}
	meta, err := UpdateTableMetadata(c.current, updates, "")
	if err != nil {
		return nil, "", err
	}
	c.current = meta
	if c.commits == 2 {
		if c.afterLanding != nil {
			c.current = c.afterLanding(meta)
		}

		return nil, "", ErrCommitFailed
	}

	return meta, "", nil
}

// assertSnapshotsReadable checks that the manifest list and manifests of every
// snapshot in meta exist.
func assertSnapshotsReadable(t *testing.T, meta Metadata, fs *memIO) {
	t.Helper()
	for _, s := range meta.Snapshots() {
		if !assert.Contains(t, slices.Collect(maps.Keys(fs.files)), s.ManifestList, "manifest list of snapshot %d was deleted", s.SnapshotID) {
			continue
		}
		manifests, err := s.Manifests(t.Context(), fs)
		require.NoError(t, err)
		for _, m := range manifests {
			assert.Contains(t, slices.Collect(maps.Keys(fs.files)), m.FilePath(), "manifest of snapshot %d was deleted", s.SnapshotID)
		}
	}
}

func TestConflictedCommitThatLandedKeepsItsFiles(t *testing.T) {
	rewriteManifests := func(t *testing.T, tx *Transaction) {
		_, err := tx.RewriteManifests(t.Context())
		require.NoError(t, err)
	}
	producers := []struct {
		name  string
		stage func(*testing.T, *Transaction)
	}{
		{name: "rewrite", stage: func(t *testing.T, tx *Transaction) {
			require.NoError(t, tx.NewRewrite(nil).DeleteFile(retryCleanupFile(t, "f1")).
				AddDataFile(retryCleanupFile(t, "f4")).Commit(t.Context()))
		}},
		{name: "manifest rewrite", stage: rewriteManifests},
	}
	// Two manifests, so that a manifest rewrite has work to do.
	setup := func(t *testing.T, retries string, stage func(*testing.T, *Transaction)) (*Transaction, *conflictThenLandedCatalog, *memIO) {
		f := newRetryCleanupFixture(t, retries, nil)
		cat := &conflictThenLandedCatalog{current: f.h1, peer: f.h2}
		tx := newOCCTable(t, f.h1, f.wfs, cat).NewTransaction()
		stage(t, tx)

		return tx, cat, f.wfs
	}

	for _, p := range producers {
		for _, run := range []struct{ name, retries string }{{"retried", "2"}, {"last attempt", "1"}} {
			t.Run(p.name+"/"+run.name, func(t *testing.T) {
				tx, cat, wfs := setup(t, run.retries, p.stage)

				_, err := tx.Commit(t.Context())
				assertSnapshotsReadable(t, cat.current, wfs)
				require.ErrorIs(t, err, ErrCommitLanded)
				assert.NotErrorIs(t, err, ErrCommitFailed)
				assert.NotErrorIs(t, err, ErrTransactionUnusable)
				assert.Equal(t, 2, cat.commits, "a landed commit must not be submitted again")

				require.NoError(t, tx.CleanupStagedFiles(t.Context()))
				assertSnapshotsReadable(t, cat.current, wfs)
			})
		}

		t.Run(p.name+"/refresh fails", func(t *testing.T) {
			for _, retries := range []string{"2", "1"} {
				tx, cat, wfs := setup(t, retries, p.stage)
				cat.loadErrAfter = 2

				for range 2 {
					_, err := tx.Commit(t.Context())
					require.Error(t, err)
					assertSnapshotsReadable(t, cat.current, wfs)
				}

				cat.loadErrAfter = 0
				_, err := tx.Commit(t.Context())
				require.ErrorIs(t, err, ErrCommitLanded)
				assertSnapshotsReadable(t, cat.current, wfs)
			}
		})
	}

	// Two peers commit on top of the landed snapshot and it is expired, so the
	// refreshed table no longer shows that it landed, but the last peer still
	// uses its manifest. The next attempt then succeeds.
	for _, rollback := range []bool{false, true} {
		t.Run(fmt.Sprintf("landed then expired, next attempt succeeds, rollback=%t", rollback), func(t *testing.T) {
			tx, cat, wfs := setup(t, "2", rewriteManifests)
			var peerHead int64
			cat.afterLanding = func(meta Metadata) Metadata {
				var out Metadata
				out, peerHead = expireUnderPeers(t, meta, wfs, rollback)

				return out
			}

			_, err := tx.Commit(t.Context())
			require.NoError(t, err)
			require.Equal(t, 3, cat.commits)
			require.NotNil(t, cat.current.SnapshotByID(peerHead))
			assertSnapshotsReadable(t, cat.current, wfs)
		})
	}

	// landsFirst makes the next commit the one that lands.
	landsFirst := func(t *testing.T, stage func(*testing.T, *Transaction)) (*Transaction, *conflictThenLandedCatalog, *memIO) {
		tx, cat, wfs := setup(t, "0", stage)
		cat.commits = 1
		_, err := tx.Commit(t.Context())
		require.ErrorIs(t, err, ErrCommitFailed)

		return tx, cat, wfs
	}

	for _, p := range producers {
		t.Run(p.name+"/CleanupStagedFiles without retries", func(t *testing.T) {
			tx, cat, wfs := landsFirst(t, p.stage)
			before := slices.Sorted(maps.Keys(wfs.files))

			cat.loadErrAfter = 1
			require.ErrorContains(t, tx.CleanupStagedFiles(t.Context()), "simulated refresh failure")
			assert.Equal(t, before, slices.Sorted(maps.Keys(wfs.files)))

			cat.loadErrAfter = 0
			require.NoError(t, tx.CleanupStagedFiles(t.Context()))
			assert.Equal(t, before, slices.Sorted(maps.Keys(wfs.files)))
			assertSnapshotsReadable(t, cat.current, wfs)
		})
	}

	t.Run("CleanupStagedFiles when the table can't tell", func(t *testing.T) {
		tx, cat, wfs := landsFirst(t, rewriteManifests)
		cat.current, _ = expireUnderPeers(t, cat.current, wfs, false)
		before := slices.Sorted(maps.Keys(wfs.files))
		require.NoError(t, tx.CleanupStagedFiles(t.Context()))
		assert.Equal(t, before, slices.Sorted(maps.Keys(wfs.files)))
	})

	t.Run("CleanupStagedFiles after a genuine conflict", func(t *testing.T) {
		f := newRetryCleanupFixture(t, "0", nil)
		tx := newOCCTable(t, f.h1, f.wfs, &conflictThenLandedCatalog{current: f.h1, peer: f.h2}).NewTransaction()
		rewriteManifests(t, tx)
		require.NotEmpty(t, f.newFiles())
		_, err := tx.Commit(t.Context())
		require.ErrorIs(t, err, ErrCommitFailed)
		require.NoError(t, tx.CleanupStagedFiles(t.Context()))
		assert.Empty(t, f.newFiles())
	})

	t.Run("Commit says when it can't tell", func(t *testing.T) {
		tx, cat, _ := setup(t, "1", rewriteManifests)
		cat.loadErrAfter = 2
		_, err := tx.Commit(t.Context())
		require.ErrorIs(t, err, ErrCommitFailed)
		require.ErrorIs(t, err, errConflictedCommitUnknown)
		assert.ErrorContains(t, err, "simulated refresh failure")

		tx, cat, wfs := setup(t, "1", rewriteManifests)
		cat.afterLanding = func(meta Metadata) Metadata {
			out, _ := expireUnderPeers(t, meta, wfs, false)

			return out
		}
		_, err = tx.Commit(t.Context())
		require.ErrorIs(t, err, ErrCommitFailed)
		require.ErrorIs(t, err, errConflictedCommitUnknown)
	})

	t.Run("last attempt landed without a rebuild", func(t *testing.T) {
		f := newRetryCleanupFixture(t, "1", nil)
		cat := &conflictThenLandedCatalog{current: f.h1, peer: f.h1}
		tx := newOCCTable(t, f.h1, f.wfs, cat).NewTransaction()
		producers[0].stage(t, tx)
		_, err := tx.Commit(t.Context())
		require.Equal(t, 2, cat.commits)
		require.ErrorIs(t, err, ErrCommitLanded)
		assertSnapshotsReadable(t, cat.current, f.wfs)
	})

	t.Run("changes staged after the failure are reported", func(t *testing.T) {
		tx, _, _ := landsFirst(t, rewriteManifests)
		require.NoError(t, tx.SetProperties(iceberg.Properties{"k": "v"}))
		_, err := tx.Commit(t.Context())
		require.ErrorIs(t, err, ErrCommitLanded)
		assert.ErrorContains(t, err, "without the changes staged after it failed")
	})

	t.Run("changes staged after the failure are reported after a failed resume", func(t *testing.T) {
		tx, cat, _ := landsFirst(t, rewriteManifests)
		require.NoError(t, tx.SetProperties(iceberg.Properties{"k": "v"}))
		cat.loadErrAfter = 1
		_, err := tx.Commit(t.Context())
		require.ErrorContains(t, err, "simulated refresh failure")

		cat.loadErrAfter = 0
		_, err = tx.Commit(t.Context())
		require.ErrorIs(t, err, ErrCommitLanded)
		assert.NotContains(t, cat.current.Properties(), "k")
		assert.ErrorContains(t, err, "without the changes staged after it failed")
	})

	t.Run("changes that landed are not reported as missing", func(t *testing.T) {
		tx, cat, _ := setup(t, "0", rewriteManifests)
		_, err := tx.Commit(t.Context())
		require.ErrorIs(t, err, ErrCommitFailed)
		require.NoError(t, tx.SetProperties(iceberg.Properties{"k": "v"}))

		_, err = tx.Commit(t.Context())
		require.ErrorIs(t, err, ErrCommitLanded)
		assert.Equal(t, "v", cat.current.Properties()["k"])
		assert.NotContains(t, err.Error(), "staged after")
	})

	t.Run("failed full history load does not stop the retry", func(t *testing.T) {
		f := newRetryCleanupFixture(t, "1", nil)
		peer := newOCCTable(t, f.h2, f.wfs, &sequentialCatalog{metadata: f.h2})
		cat := &failedFullHistoryCatalog{conflictThenLandedCatalog{
			current: f.h1, peer: appendRetryCleanupFiles(t, peer, "f6").Metadata(),
		}}
		tx := newOCCTable(t, f.h1, f.wfs, cat).NewTransaction()
		rewriteManifests(t, tx)
		before := f.newFiles()

		_, err := tx.Commit(t.Context())
		require.ErrorIs(t, err, ErrCommitLanded)
		require.Equal(t, 2, cat.commits, "the retry must be submitted")
		assert.Subset(t, f.newFiles(), before)
		assertSnapshotsReadable(t, cat.current, f.wfs)
	})

	t.Run("refs-only refresh loads the full history", func(t *testing.T) {
		tx, cat, wfs := landsFirst(t, rewriteManifests)
		full := &landedThenThrottledFullHistoryCatalog{landedThenThrottledCatalog: &landedThenThrottledCatalog{refsOnly: true}}
		tbl := newOCCTable(t, cat.current, wfs, &sequentialCatalog{metadata: cat.current})
		tbl = appendRetryCleanupFiles(t, tbl, "f6")
		full.metadata = appendRetryCleanupFiles(t, tbl, "f7").Metadata()
		tx.tbl.cat = full

		_, err := tx.Commit(t.Context())
		require.ErrorIs(t, err, ErrCommitLanded)
		assert.Equal(t, 1, full.fullLoads)
		assertSnapshotsReadable(t, full.metadata, wfs)
	})
}

// failedFullHistoryCatalog loads only refs and can't load the full history.
type failedFullHistoryCatalog struct{ conflictThenLandedCatalog }

func (c *failedFullHistoryCatalog) LoadTable(_ context.Context, ident Identifier) (*Table, error) {
	return loadRefsOnly(ident, c.current, nil, c)
}

func (c *failedFullHistoryCatalog) LoadTableWithFullSnapshotHistory(context.Context, Identifier) (*Table, error) {
	return nil, errors.New("simulated full history failure")
}

// expireUnderPeers commits two peers on top of meta's head and expires that
// head and the first peer. With rollback, a tag keeps the last peer and main
// goes back to the head's parent. It returns the last peer's snapshot ID.
func expireUnderPeers(t *testing.T, meta Metadata, fs *memIO, rollback bool) (Metadata, int64) {
	t.Helper()
	landed := meta.CurrentSnapshot()
	tbl := newOCCTable(t, meta, fs, &sequentialCatalog{metadata: meta})
	tbl = appendRetryCleanupFiles(t, tbl, "f6")
	between := tbl.CurrentSnapshot().SnapshotID
	tbl = appendRetryCleanupFiles(t, tbl, "f7")
	peerHead := tbl.CurrentSnapshot().SnapshotID
	b, err := MetadataBuilderFromBase(tbl.Metadata(), "")
	require.NoError(t, err)
	if rollback {
		require.NoError(t, b.SetSnapshotRef("keep", peerHead, TagRef))
		require.NoError(t, b.SetSnapshotRef(MainBranch, *landed.ParentSnapshotID, BranchRef))
	}
	require.NoError(t, b.RemoveSnapshots([]int64{landed.SnapshotID, between}, false))
	out, err := b.Build()
	require.NoError(t, err)

	return out, peerHead
}

func TestConflictedCommitLandedWithOneSnapshotExpired(t *testing.T) {
	f := newRetryCleanupFixture(t, "0", nil)
	var updates []Update
	for _, s := range f.h2.Snapshots()[1:] {
		updates = append(updates, NewAddSnapshotUpdate(&s))
	}
	b, err := MetadataBuilderFromBase(f.h2, "")
	require.NoError(t, err)
	require.NoError(t, b.RemoveSnapshots([]int64{f.h1.CurrentSnapshot().SnapshotID}, false))
	meta, err := b.Build()
	require.NoError(t, err)

	landed, known := conflictedCommitLanded(meta, updates)
	assert.True(t, landed, "a commit is atomic, so one of its snapshots proves it landed")
	assert.True(t, known)
}

func TestLandedConflictMissingChanges(t *testing.T) {
	for _, tt := range []struct {
		name   string
		staged []int
		want   string
	}{
		{"all submissions had the changes", []int{3, 3}, ""},
		{"no submission had the changes", []int{2, 2}, "without the changes staged after it failed"},
		{"can't tell which submission landed", []int{2, 3}, "may lack the changes"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			landed := &landedConflictError{}
			for _, n := range tt.staged {
				landed.commits = append(landed.commits, uncheckedCommit{staged: n})
			}
			err := landed.missingChanges(landed, 3)
			require.ErrorIs(t, err, ErrCommitLanded)
			if tt.want == "" {
				assert.Equal(t, landed.Error(), err.Error())
			} else {
				assert.ErrorContains(t, err, tt.want)
			}
		})
	}
}

func TestConflictedCommitLandedSharedSequenceNumber(t *testing.T) {
	meta := newRetryCleanupFixture(t, "0", nil).h1
	first, second := meta.Snapshots()[0], meta.Snapshots()[1]
	require.Nil(t, first.ParentSnapshotID)
	require.NotNil(t, second.ParentSnapshotID)
	parent := int64(1)
	for _, tt := range []struct {
		name   string
		seq    int64
		parent *int64
		known  bool
	}{
		{"both have a parent", second.SequenceNumber, &parent, true},
		{"ours has no parent", second.SequenceNumber, nil, false},
		{"theirs has no parent", first.SequenceNumber, &parent, false},
		{"never reached", meta.LastSequenceNumber() + 1, nil, true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			landed, known := conflictedCommitLanded(meta, []Update{NewAddSnapshotUpdate(
				&Snapshot{SnapshotID: 2, SequenceNumber: tt.seq, ParentSnapshotID: tt.parent})})
			assert.False(t, landed)
			assert.Equal(t, tt.known, known)
		})
	}
}

func TestMarkConflictedIgnoresAppendedUpdates(t *testing.T) {
	f := newRetryCleanupFixture(t, "0", nil)
	tx := newOCCTable(t, f.h1, f.wfs, nil).NewTransaction()
	_, err := tx.RewriteManifests(t.Context())
	require.NoError(t, err)
	tc, err := tx.TableCommit()
	require.NoError(t, err)

	tx.MarkConflicted(tc.AppendUpdates(NewSetPropertiesUpdate(iceberg.Properties{"extra": "v"})))
	require.Len(t, tx.unchecked, 1)
	assert.Equal(t, len(tc.Updates), tx.unchecked[0].staged)
}

func TestConflictedCommitLandedV1IsUnknown(t *testing.T) {
	meta := newRetryCleanupFixture(t, "0", nil).h1
	landed, known := conflictedCommitLanded(meta, []Update{NewAddSnapshotUpdate(&Snapshot{SnapshotID: 1})})
	assert.False(t, landed)
	assert.False(t, known, "without a sequence number, absence proves nothing")
}
