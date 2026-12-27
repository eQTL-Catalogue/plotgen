#!/usr/bin/env python3
"""Count plotted credible sets whose boxplot has no beta/SE/p for the credible set's own phenotype.

Why
---
The browser prints beta, SE and p above each boxplot panel. The R plot generators in bin/ take them
from the nominal summary statistics at the plot variant, via read_and_filter_parquet(). That
function filters the summary statistic files on variant + gene_id and returns the FIRST file with
any match. The files overlap by position, so for a gene with several phenotypes (leafcutter
clusters, majiq junctions, transcripts) the first file can hold other phenotypes of the gene but
not the plotted one. Those panels then get NA and the browser shows dashes.
Example: QTD000094 X:31261016:31266810:clu_202_+ (DMD), stats are only in the second file.

What it reports, per plot row (one row per credible set) of every plot file:
  empty_boxplot   - no boxplot data at all (ge outside GTEx: by design, its stats are never read)
  own_missing     - the credible set's own phenotype is not among the boxplot panels
  own_na          - the own phenotype's panel has NA beta  <- the bug above
  other_na        - own panel is fine, but another panel of the same plot has NA beta

Read only: plot files are opened with mode=ro, nothing is written next to them.

Usage
-----
  python3 scripts/check_boxplot_stats.py <plot_data_dir> --out-dir <dir> --jobs 16
  python3 scripts/check_boxplot_stats.py <plot_data_dir> --out-dir <dir> --datasets QTD000094 QTD000089

Outputs in --out-dir:
  summary.txt              totals, per quantification method
  summary_by_dataset.tsv   counts per dataset
  flagged_credible_sets.tsv  one line per credible set with own_missing or own_na
"""
from __future__ import annotations

import argparse
import csv
import io
import os
import sqlite3
import sys
import time
from collections import defaultdict
from multiprocessing import Pool
from pathlib import Path
from typing import Dict, List, Optional, Sequence

import pyarrow.compute as pc
import pyarrow.parquet as pq

FLAGS = ("empty_boxplot", "own_missing", "own_na", "other_na")


def log(message: str) -> None:
    print(f"[{time.strftime('%H:%M:%S')}] {message}", flush=True)


def check_file(path: Path) -> Dict[str, object]:
    started = time.time()
    counts = {"dataset_id": path.stem, "credible_sets": 0, **{f: 0 for f in FLAGS}, "error": ""}
    flagged: List[List[object]] = []
    try:
        conn = sqlite3.connect(f"file:{path}?mode=ro", uri=True)
        try:
            cursor = conn.execute(
                "SELECT credible_set_id, molecular_trait_id, variant, box_plot_df_serialized FROM main")
            for credible_set, trait, variant, blob in cursor:
                counts["credible_sets"] += 1
                if blob is None:
                    counts["empty_boxplot"] += 1
                    continue
                parquet = pq.ParquetFile(io.BytesIO(blob))
                # Check the row count first: materialising a zero-row table can make pyarrow 21
                # abort the interpreter at shutdown.
                if parquet.metadata.num_rows == 0:
                    counts["empty_boxplot"] += 1
                    continue
                table = parquet.read(columns=["molecular_trait_id", "beta"])
                ids = table.column("molecular_trait_id")
                beta_na = pc.is_null(table.column("beta"), nan_is_null=True)
                # phenotype -> True if every row of its panel has NA beta
                panel_na: Dict[str, bool] = {}
                for pid, na in zip(ids.to_pylist(), beta_na.to_pylist()):
                    panel_na[pid] = panel_na.get(pid, True) and na
                n_na = sum(panel_na.values())
                if trait not in panel_na:
                    flag = "own_missing"
                elif panel_na[trait]:
                    flag = "own_na"
                elif n_na:
                    flag = "other_na"
                else:
                    flag = ""
                if flag:
                    counts[flag] += 1
                if flag in ("own_missing", "own_na"):
                    flagged.append([path.stem, credible_set, trait, variant, flag,
                                    len(panel_na), n_na])
        finally:
            conn.close()
    except Exception as error:  # report and go on with the other files
        counts["error"] = f"{type(error).__name__}: {error}"
    counts["seconds"] = round(time.time() - started, 1)
    return {"counts": counts, "flagged": flagged}


def read_quant_methods(manifest: Optional[Path]) -> Dict[str, str]:
    if not manifest or not manifest.is_file():
        return {}
    with open(manifest, newline="", encoding="utf-8") as handle:
        return {r["dataset_id"]: r.get("quantification_method", "")
                for r in csv.DictReader(handle, delimiter="\t")}


def parse_args(argv: Optional[Sequence[str]] = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    parser.add_argument("plot_dir", help="plot_data/ directory of a merged version")
    parser.add_argument("--out-dir", required=True, help="Directory for the reports (created).")
    parser.add_argument("--manifest", help="manifest.tsv for the quantification method "
                                           "(default: <plot_dir>/../manifest.tsv).")
    parser.add_argument("--jobs", type=int, default=1, help="Files to read at once (default 1).")
    parser.add_argument("--datasets", nargs="+", help="Only these dataset ids.")
    parser.add_argument("--limit-files", type=int, help="Only the first N files, for testing.")
    return parser.parse_args(argv)


def main(argv: Optional[Sequence[str]] = None) -> int:
    args = parse_args(argv)
    plot_dir = Path(args.plot_dir)
    files = sorted(plot_dir.glob("*.sqlite"))
    if args.datasets:
        files = [f for f in files if f.stem in set(args.datasets)]
    if args.limit_files:
        files = files[: args.limit_files]
    if not files:
        raise SystemExit(f"No matching .sqlite files in {plot_dir}")
    quant = read_quant_methods(Path(args.manifest) if args.manifest else plot_dir.parent / "manifest.tsv")
    out_dir = Path(args.out_dir)
    out_dir.mkdir(parents=True, exist_ok=True)

    # Largest first, so the big files do not end up running alone at the end
    files.sort(key=lambda f: f.stat().st_size, reverse=True)
    log(f"{len(files)} plot file(s), {args.jobs} job(s)")
    started = time.time()
    results = []
    with Pool(max(args.jobs, 1)) as pool:
        for number, result in enumerate(pool.imap_unordered(check_file, files), 1):
            results.append(result)
            c = result["counts"]
            log(f"  [{number}/{len(files)}] {c['dataset_id']}: {c['credible_sets']} credible sets, "
                f"own_na {c['own_na']}, own_missing {c['own_missing']}, "
                f"empty {c['empty_boxplot']} ({c['seconds']}s){' ERROR ' + c['error'] if c['error'] else ''}")

    rows = sorted((r["counts"] for r in results), key=lambda c: c["dataset_id"])
    for row in rows:
        row["quantification_method"] = quant.get(row["dataset_id"], "")
    columns = ["dataset_id", "quantification_method", "credible_sets", *FLAGS, "error", "seconds"]
    with open(out_dir / "summary_by_dataset.tsv", "w", encoding="utf-8") as handle:
        handle.write("\t".join(columns) + "\n")
        for row in rows:
            handle.write("\t".join(str(row[c]) for c in columns) + "\n")

    flagged = sorted((f for r in results for f in r["flagged"]), key=lambda f: (f[0], f[1]))
    with open(out_dir / "flagged_credible_sets.tsv", "w", encoding="utf-8") as handle:
        handle.write("dataset_id\tcredible_set_id\tmolecular_trait_id\tvariant\tflag\t"
                     "n_panels\tn_panels_na\n")
        for f in flagged:
            handle.write("\t".join(str(x) for x in f) + "\n")

    totals: Dict[str, Dict[str, int]] = defaultdict(lambda: defaultdict(int))
    for row in rows:
        for key in ("credible_sets", *FLAGS):
            totals[row["quantification_method"] or "?"][key] += row[key]
            totals["ALL"][key] += row[key]
    chrx = sum(1 for f in flagged if str(f[3]).startswith("chrX_"))
    errors = [r for r in rows if r["error"]]
    lines = [
        "check_boxplot_stats report",
        f"Generated: {time.strftime('%Y-%m-%dT%H:%M:%S')}",
        f"Plot dir: {plot_dir.resolve()}",
        f"Files: {len(rows)}, runtime {(time.time() - started) / 60:.1f} min",
        "",
        "Per quantification method (credible sets):",
        "quant\t" + "\t".join(("credible_sets", *FLAGS)),
        *(f"{q}\t" + "\t".join(str(t[k]) for k in ("credible_sets", *FLAGS))
          for q, t in sorted(totals.items(), key=lambda x: (x[0] == "ALL", x[0]))),
        "",
        f"Flagged (own_na + own_missing): {len(flagged)}, of which on chrX: {chrx}",
        f"Datasets with any own_na: {sum(1 for r in rows if r['own_na'])}",
        "",
        "Errors:" if errors else "Errors: none",
        *(f"  {r['dataset_id']}: {r['error']}" for r in errors),
    ]
    (out_dir / "summary.txt").write_text("\n".join(lines) + "\n", encoding="utf-8")
    print("\n".join(lines), flush=True)
    return 1 if errors else 0


if __name__ == "__main__":
    code = main()
    # Skip interpreter teardown: pyarrow 21 can abort there after all work is done.
    sys.stdout.flush()
    sys.stderr.flush()
    os._exit(code)
