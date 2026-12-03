#!/usr/bin/env python3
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

"""Reads `benchstat -format csv` on stdin and decides whether head is a perf
regression against base. Prints a markdown verdict; exits 1 on a regression.

A regression is any of:
  - one time benchmark significantly slower by more than TIME_ONE,
  - the geomean of all time benchmarks slower by more than TIME_ALL,
  - one B/op or allocs/op benchmark significantly larger by more than MEM_ONE.

With no code change, shared runners move single benchmarks by up to ~10% and
the geomean by up to ~3%, so the limits sit above that. A noisy runner can
still push one benchmark past its limit, so when only single benchmarks fail,
their top-level names go to the file named by $RECHECK (one per line) for a
rerun on a fresh runner. --recheck judges that rerun: single limits only, since
the geomean of a few flagged benchmarks says nothing about the whole set.
"""

import csv
import math
import os
import re
import sys

# Significant time changes past this are listed, but don't fail the job.
NOTABLE = 0.10
TIME_ONE = 0.25
TIME_ALL = 0.05
MEM_ONE = 0.10
LIMITS = {"sec/op": TIME_ONE, "B/op": MEM_ONE, "allocs/op": MEM_ONE}


def top_level(name):
    """Maps a benchstat row name like "Foo/rows=10-4" to "BenchmarkFoo"."""
    top = name.split("/")[0]
    if "/" not in name:
        top = re.sub(r"-\d+$", "", top)
    return "Benchmark" + top


def main():
    recheck_mode = "--recheck" in sys.argv[1:]
    unit = None
    worse, faster, slower, ratios, flagged = [], [], [], [], set()
    for row in csv.reader(sys.stdin):
        if len(row) < 7:
            continue
        if row[0] == "" and row[5] == "vs base":
            unit = row[1]
            continue
        if unit not in LIMITS or row[0] in ("", "geomean"):
            continue
        try:
            base, head = float(row[1]), float(row[3])
        except ValueError:
            continue  # benchmark on one side only
        if base <= 0 or head <= 0:
            continue
        ratio = head / base
        if unit == "sec/op":
            ratios.append(ratio)
        if row[5] == "~":
            continue  # not significant
        change = f"{row[0]} {unit} {ratio - 1:+.1%}"
        if ratio - 1 > LIMITS[unit]:
            worse.append(change)
            flagged.add(top_level(row[0]))
        elif unit == "sec/op" and ratio - 1 > NOTABLE:
            slower.append(change)
        elif 1 - ratio > (NOTABLE if unit == "sec/op" else LIMITS[unit]):
            faster.append(change)

    if not ratios:
        print("### Perf verdict: OK (no time benchmarks to compare)")
        return 0
    geo = math.exp(sum(map(math.log, ratios)) / len(ratios)) - 1
    geo_worse = geo > TIME_ALL and not recheck_mode
    if geo_worse:
        worse.append(f"geomean sec/op {geo:+.1%}")
    if worse and not geo_worse and os.environ.get("RECHECK"):
        with open(os.environ["RECHECK"], "w") as f:
            f.write("".join(f"{name}\n" for name in sorted(flagged)))

    title = "Perf recheck" if recheck_mode else "Perf verdict"
    print(f"### {title}: {'REGRESSION' if worse else 'OK'}")
    print()
    print(f"Geomean sec/op over {len(ratios)} benchmarks: {geo:+.1%} (limit +{TIME_ALL:.0%}).")
    for title, items in (
        ("Regressions", worse),
        (f"Faster by more than {NOTABLE:.0%}", faster),
        (f"Slower by {NOTABLE:.0%} to {TIME_ONE:.0%} (under the limit, often noise)", slower),
    ):
        if items:
            print(f"\n{title}:")
            print("\n".join(f"- {item}" for item in items))
    return 1 if worse else 0


if __name__ == "__main__":
    sys.exit(main())
