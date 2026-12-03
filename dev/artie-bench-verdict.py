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
the geomean by up to ~3%, so the limits sit above that.
"""

import csv
import math
import sys

TIME_ONE = 0.25
TIME_ALL = 0.05
MEM_ONE = 0.10
LIMITS = {"sec/op": TIME_ONE, "B/op": MEM_ONE, "allocs/op": MEM_ONE}


def main():
    unit = None
    worse, better, ratios = [], [], []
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
        if ratio - 1 > LIMITS[unit]:
            worse.append(f"{row[0]} {unit} {ratio - 1:+.1%}")
        elif 1 - ratio > LIMITS[unit]:
            better.append(f"{row[0]} {unit} {ratio - 1:+.1%}")

    if not ratios:
        print("### Perf verdict: OK (no time benchmarks to compare)")
        return 0
    geo = math.exp(sum(map(math.log, ratios)) / len(ratios)) - 1
    if geo > TIME_ALL:
        worse.append(f"geomean sec/op {geo:+.1%}")

    print(f"### Perf verdict: {'REGRESSION' if worse else 'OK'}")
    print()
    print(f"Geomean sec/op over {len(ratios)} benchmarks: {geo:+.1%} (limit +{TIME_ALL:.0%}).")
    for title, items in (("Regressions", worse), ("Improvements", better)):
        if items:
            print(f"\n{title}:")
            print("\n".join(f"- {item}" for item in items))
    return 1 if worse else 0


if __name__ == "__main__":
    sys.exit(main())
