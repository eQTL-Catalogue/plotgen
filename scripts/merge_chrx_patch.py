#!/usr/bin/env python3
"""Insert the plot rows of a patch run (e.g. the chrX fill-in) into existing plot sqlite files.

For every <patch-dir>/<QTD>_<suffix>/<QTD>.sqlite the rows of table main are inserted into
<target-dir>/<QTD>_<suffix>/<QTD>.sqlite, or, with --manifest (a release manifest.tsv), into the dataset's
plot_file there (datasets of one study can sit in different run folders). Existing rows are never changed. One transaction per file,
rolled back unless all checks pass:
  - main has the same columns in both files
  - no patch row clashes with an existing row (plain INSERT: a UNIQUE clash aborts the file)
  - row count grew by exactly the number of patch rows
  - every patch row is present with identical content
Back up the target files first; the script changes them in place.

Example:
  python scripts/merge_chrx_patch.py \
      --patch-dir data/chrX_patch/Lepik_2017/plots_v2 \
      --target-dir /gpfs/helios/projects/eQTLCatalogue/coverage_plots/batch_040626
  python scripts/merge_chrx_patch.py \
      --patch-dir data/chrX_patch/group1/plots \
      --manifest /gpfs/helios/projects/eQTLCatalogue/coverage_plots/merged_versions/2026-11-30_22-11-31/manifest.tsv
"""
import csv
import argparse
import sqlite3
import sys
from pathlib import Path


def main_columns(con, schema):
    return [r[1] for r in con.execute(f"PRAGMA {schema}.table_info(main)")]


def merge_one(patch_file, target_file):
    con = sqlite3.connect(f"file:{target_file}?mode=rw", uri=True, isolation_level=None)
    con.execute("ATTACH DATABASE ? AS p", (f"file:{patch_file}?mode=ro",))
    cols = main_columns(con, "main")
    if cols != main_columns(con, "p"):
        raise RuntimeError(f"column mismatch: {cols} vs {main_columns(con, 'p')}")
    data_cols = [c for c in cols if c != "id"]
    col_list = ", ".join(data_cols)

    n_patch = con.execute("SELECT COUNT(*) FROM p.main").fetchone()[0]
    con.execute("BEGIN IMMEDIATE")
    try:
        n_before, max_id = con.execute("SELECT COUNT(*), MAX(id) FROM main").fetchone()
        con.execute(f"INSERT INTO main ({col_list}) SELECT {col_list} FROM p.main ORDER BY id")
        n_after = con.execute("SELECT COUNT(*) FROM main").fetchone()[0]
        n_old_kept = con.execute("SELECT COUNT(*) FROM main WHERE id <= ?", (max_id,)).fetchone()[0]
        same = " AND ".join(f"m.{c} IS q.{c}" for c in data_cols)
        n_identical = con.execute(
            f"SELECT COUNT(*) FROM main m JOIN p.main q ON m.credible_set_id = q.credible_set_id "
            f"AND m.variant = q.variant WHERE m.id > ? AND {same}", (max_id,)).fetchone()[0]
        if n_after != n_before + n_patch or n_old_kept != n_before or n_identical != n_patch:
            raise RuntimeError(f"check failed: before {n_before}, patch {n_patch}, after {n_after}, "
                               f"old rows kept {n_old_kept}, identical new rows {n_identical}")
        con.execute("COMMIT")
    except BaseException:
        con.execute("ROLLBACK")
        raise
    finally:
        con.close()
    return n_before, n_patch, n_after


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--patch-dir", required=True, type=Path, help="Output folder of the patch plotgen run.")
    target = parser.add_mutually_exclusive_group(required=True)
    target.add_argument("--target-dir", type=Path, help="Run folder holding the existing plot files.")
    target.add_argument("--manifest", type=Path, help="Release manifest.tsv; its plot_file column gives the targets.")
    args = parser.parse_args()

    patch_files = sorted(args.patch_dir.glob("QTD*_*/QTD*.sqlite"))
    if not patch_files:
        sys.exit(f"No QTD*_*/QTD*.sqlite files in {args.patch_dir}")
    if args.manifest:
        with open(args.manifest, newline="") as handle:
            plot_file = {r["dataset_id"]: r["plot_file"] for r in csv.DictReader(handle, delimiter="\t")}
        no_entry = [f.stem for f in patch_files if not plot_file.get(f.stem)]
        if no_entry:
            sys.exit(f"No plot_file in {args.manifest} for: {', '.join(no_entry)}")
        targets = [Path(plot_file[f.stem]) for f in patch_files]
        renamed = [f"{f.parent.name} -> {t.parent.name}" for f, t in zip(patch_files, targets)
                   if (t.parent.name, t.name) != (f.parent.name, f.name)]
        if renamed:
            sys.exit("Patch and target folder/file names differ:\n  " + "\n  ".join(renamed))
    else:
        targets = [args.target_dir / f.parent.name / f.name for f in patch_files]
    missing = [str(t) for t in targets if not t.exists()]
    if missing:
        sys.exit("Target plot files not found:\n  " + "\n  ".join(missing))

    failed = 0
    for patch_file, target_file in zip(patch_files, targets):
        try:
            n_before, n_patch, n_after = merge_one(patch_file, target_file)
            print(f"OK    {target_file}: {n_before} + {n_patch} = {n_after} rows")
        except Exception as e:
            failed += 1
            print(f"FAIL  {target_file}: {type(e).__name__}: {e} (file left unchanged)")
    if failed:
        sys.exit(f"{failed} of {len(patch_files)} files failed")


if __name__ == "__main__":
    main()
