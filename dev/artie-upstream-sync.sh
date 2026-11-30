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

# Applies the next unsynced apache/iceberg-go main commit onto origin/BASE
# as a new local branch.
#
# The upstream commit and its parent are first copied into a synthetic
# commit pair with .github/ removed and the module path rewritten to BASE's,
# then cherry-picked, so the 3-way merge sees real blobs on both sides.
#
# The last synced commit is the newest "Upstream-Commit:" line on BASE, or
# START if there is none. SKIP lists upstream commits (12-char prefixes) to
# pass over.
#
# Prints key=value lines on stdout: commit, branch, conflict, empty. Prints
# nothing when there is no new commit. Everything else goes to stderr.
set -euo pipefail
exec 3>&1 1>&2

: "${BASE:?}" "${START:?}"
UPSTREAM_REF=${UPSTREAM_REF:-upstream/main}
SKIP=${SKIP:-}

mod=$(git show "origin/$BASE:go.mod" | awk '$1 == "module" { print $2; exit }')

last=$(git log "origin/$BASE" -1 --format=%B --grep='^Upstream-Commit: ' |
	sed -n 's/^Upstream-Commit: *\([0-9a-f]\{40\}\).*/\1/p' | tail -1)
last=${last:-$START}

next=
for c in $(git rev-list --reverse --first-parent "$last..$UPSTREAM_REF"); do
	case " $SKIP " in *" ${c:0:12} "*) continue ;; esac
	next=$c
	break
done
[ -z "$next" ] && exit 0

tmp=$(mktemp -d)
trap 'git worktree remove --force "$tmp" 2>/dev/null || true' EXIT
git worktree add -q --detach "$tmp" "$next^"

prepare() {
	git -C "$tmp" rm -rq --cached --ignore-unmatch .github
	rm -rf "$tmp/.github"
	if [ "$mod" != github.com/apache/iceberg-go ]; then
		(cd "$tmp" && { git grep -lz 'github.com/apache/iceberg-go' -- '*.go' go.mod || true; } |
			xargs -0 perl -pi -e "s{(?<!://)github\.com/apache/iceberg-go(?!/(?:issues|pull|blob|tree|releases))}{$mod}g")
	fi
	git -C "$tmp" add -A
}

prepare
git -C "$tmp" commit -q --allow-empty --no-verify -m parent
git -C "$tmp" read-tree -u --reset "$next"
prepare
git -C "$tmp" commit -q --allow-empty --no-verify -C "$next"
git -C "$tmp" commit -q --allow-empty --no-verify --amend --no-edit --trailer "Upstream-Commit: $next"
synth=$(git -C "$tmp" rev-parse HEAD)

branch="artie/upstream-${next:0:12}"
git switch -q -C "$branch" "origin/$BASE"

conflict=false
if ! git cherry-pick --allow-empty --empty=keep "$synth"; then
	conflict=true
	git add -A
	git commit -q --allow-empty --no-verify -C "$synth"
fi

empty=false
git diff --quiet "origin/$BASE" HEAD && empty=true

echo "commit=$next" >&3
echo "branch=$branch" >&3
echo "conflict=$conflict" >&3
echo "empty=$empty" >&3
