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

type upsertDeleteKind int

const (
	upsertDeleteEquality upsertDeleteKind = iota
	upsertDeleteNone
	upsertDeletePosition
	upsertDeleteDV
	// upsertDeleteCopyOnWrite rewrites the data files that hold a batch key.
	// It is the only choice on v1, which has no delete files.
	upsertDeleteCopyOnWrite
)

const (
	upsertPositionMaxFiles    = 32
	upsertPositionMaxScanRows = 4_000_000
)

type upsertBatchStats struct {
	formatVersion int
	// keys is the number of distinct keys in the batch.
	keys int64
	// candidatesKnown is true when candidateFiles and candidateRows bound
	// every live data file that may hold a batch key.
	candidatesKnown bool
	candidateFiles  int
	candidateRows   int64
}

// chooseUpsertDeletes picks how to delete the old rows of an upsert batch.
// Unset candidate stats choose equality deletes, the choice that needs none.
// The batch must be deduplicated by key: an equality delete does not remove a
// row added in the same commit.
//
// An equality delete gets its sequence number at commit, so it also removes a
// matching row that a concurrent commit added. None, position deletes and DVs
// cover only the files known at write time: the caller must fail the commit
// when a concurrent commit added data files that may hold a batch key.
//
// Position deletes and DVs cost one key-column scan of candidateRows now but
// save equality-delete work on every later read. They assume the table is
// merge-on-read; on a copy-on-write table Transaction.Delete rewrites the
// files instead.
func chooseUpsertDeletes(s upsertBatchStats) upsertDeleteKind {
	switch {
	case s.keys == 0:
		return upsertDeleteNone
	case s.formatVersion < 2:
		return upsertDeleteCopyOnWrite
	case s.keys < 0, !s.candidatesKnown, s.candidateFiles < 0, s.candidateRows < 0:
		return upsertDeleteEquality
	case s.candidateFiles == 0:
		return upsertDeleteNone
	case s.candidateFiles > upsertPositionMaxFiles, s.candidateRows > upsertPositionMaxScanRows:
		return upsertDeleteEquality
	case s.formatVersion >= 3:
		return upsertDeleteDV
	default:
		return upsertDeletePosition
	}
}
