#!/usr/bin/env bash
# Licensed to the Apache Software Foundation (ASF) under one
# or more contributor license agreements.  See the NOTICE file
# distributed with this work for additional information
# regarding copyright ownership.  The ASF licenses this file
# to you under the Apache License, Version 2.0 (the
# "License"); you may not use this file except in compliance
# with the License.  You may obtain a copy of the License at
#
#   http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing,
# software distributed under the License is distributed on an
# "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
# KIND, either express or implied.  See the License for the
# specific language governing permissions and limitations
# under the License.

# Applies the next unsynced apache/iceberg-go main commit onto BASE as one
# branch. Import paths are rewritten to this fork's module path first.
#
# The last synced commit is the newest "Upstream-Commit:" trailer on BASE,
# or START if there is none.
#
# Prints key=value lines: commit, branch, conflict (true/false), or nothing
# when there is no new commit.
set -euo pipefail

: "${BASE:?}" "${START:?}"
UPSTREAM_REF=${UPSTREAM_REF:-upstream/main}

last=$(git log "origin/$BASE" -1 --format='%(trailers:key=Upstream-Commit,valueonly)' --grep='^Upstream-Commit:' | tr -d '[:space:]')
last=${last:-$START}

next=$(git rev-list --reverse --first-parent "$last..$UPSTREAM_REF" | sed -n 1p)
[ -z "$next" ] && exit 0

branch="artie/upstream-$(git rev-parse --short=12 "$next")"
git switch -q -C "$branch" "origin/$BASE"

conflict=false
if ! git format-patch -1 --stdout "$next" |
	perl -pe 's{(?<!://)github\.com/apache/iceberg-go(?!/(?:issues|pull|blob|tree|releases))}{github.com/artie-labs/iceberg-go}g' |
	git am -3 -q; then
	if git diff --quiet --diff-filter=U && git diff --cached --quiet; then
		# Nothing left to apply: the change is already on BASE. Record it so the next run moves on.
		git am --skip
		git commit -q --allow-empty -F - <<MSG
chore: sync upstream $(git rev-parse --short=12 "$next") (already applied)

Upstream-Commit: $next
MSG
	else
		conflict=true
		git add -A
		GIT_EDITOR=true git am --continue
	fi
fi

# Keep the upstream message and add the trailer.
git commit -q --amend --no-edit --trailer "Upstream-Commit: $next"

echo "commit=$next"
echo "branch=$branch"
echo "conflict=$conflict"
