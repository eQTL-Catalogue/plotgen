#!/usr/bin/env python3
"""Add a small amount of noise to the per-sample boxplot values in the browser plot files.

Why
---
Each row of `main` in a <dataset_id>.sqlite holds `box_plot_df_serialized`, a parquet blob with
one row per sample (`norm_exp`, `tpm_exp`) for each phenotype panel of that plot. The blob carries
no sample id and the row order is not the sample order, so a single plot tells you nothing about
any one person.

The leak is across plots. The same phenotype is often plotted at several variants, and a person's
`norm_exp` / `tpm_exp` is the same number in every one of those plots. Joining two such plots on
the value therefore matches every person and hands over their genotype at both variants. Measured
on the 2026-12-14 merged version: in the first 400 rows of QTD000003, 706 of 5326 phenotypes
appear at more than one variant, and all 84 people matched exactly on `norm_exp`.

What this does
--------------
For every row of `main`, for every phenotype panel (`molecular_trait_id`) in the blob, and for each
of `norm_exp` and `tpm_exp`:

  spacing = (p75 - p25) / (points between p25 and p75 - 1)     # the gap between neighbouring dots
  sd      = min(--factor * spacing, --cap-fraction * (p95 - p5))
  value  += normal(0, sd)

The spacing between neighbouring dots is the natural unit: it adapts to cohort size and to each
phenotype's own scale, so one --factor means the same visual effect everywhere. It is measured
inside the box, where the points are dense, because a handful of far-out points would otherwise
inflate it. The --cap-fraction ceiling is what keeps the noise invisible on skewed panels, where
the spacing is large: without it, a panel whose TPM is zero for most people and large for a few
would be given noise wider than the whole plot. `tpm_exp` is clamped at 0, and panels where at
most 10% of the points differ at all are left alone, since noise cannot hide anything there.

Measured on this release at the default --factor 2: the box edges move on average 0.1-1.2% of a
panel's height, at most about 5%, and the noise sd never exceeds 2% of it. Before and after plots
are indistinguishable by eye.

The rows inside the blob are then re-sorted on the *noisy* values. This matters. `norm_exp` is a
quantile-normalised grid, so its value set is the same for every phenotype of a given cohort size
and is effectively public. The released files arrive sorted by `norm_exp` within each genotype
group, and that order alone would let someone map each noisy value back onto its original grid slot
and undo the noise. Re-sorting on the published values destroys that order while keeping the
layout, and leaves only the noise, which blurs each person's rank by roughly --factor ranks.

Scope and limits
----------------
This blurs cross-plot matching; it does not make it impossible. With --factor F an attacker who
matches on value lands on a person within roughly +/- F ranks of the right one, so the ambiguity
set grows with F. It also does nothing about genotype groups that are tiny to begin with.

Only `box_plot_df_serialized` is touched. `coverage_serialized` holds per-genotype averages (3
tracks), not per-sample data, and is left alone, as are `tx_structure_serialized` and
`nom_exon_cc_serialized`.

Expect the files to grow by about 50% (285 GB -> 432 GB on the 2026-12-14 merged version). The
original `norm_exp` is the same repeated grid in panel after panel and compresses to almost
nothing; noised values are all distinct and do not. Nothing is wasted: there are no free pages
afterwards and VACUUM does not help.

Safety
------
Files are edited in place. Progress is recorded in each file's `metadata` table in the same
transaction as the data, so an interrupted run resumes where it stopped and no row is ever
jittered twice. A file that finished is skipped on a later run unless --force is given.

Usage
-----
  # what it would do, writing nothing (start here)
  python3 scripts/add_boxplot_noise.py <plot_data_dir> --dry-run --limit-files 5

  # the real run
  python3 scripts/add_boxplot_noise.py <plot_data_dir> --jobs 8 --report noise_report.tsv

  # confirm afterwards that the cross-plot join is dead
  python3 scripts/add_boxplot_noise.py <plot_data_dir> --verify --limit-files 5
"""

from __future__ import annotations

import argparse
import io
import json
import os
import sqlite3
import sys
import time
from collections import defaultdict
from datetime import datetime, timezone
from multiprocessing import Pool
from pathlib import Path
from typing import Dict, List, Optional, Sequence, Tuple

import numpy as np
import pyarrow as pa
import pyarrow.parquet as pq

BLOB_COLUMN = "box_plot_df_serialized"
PANEL_COLUMN = "molecular_trait_id"
NOISE_COLUMNS = ("norm_exp", "tpm_exp")
NON_NEGATIVE_COLUMNS = ("tpm_exp",)
GENOTYPE_COLUMN = "genotype_text"

MARKER_KEY = "boxplot_noise"
PROGRESS_KEY = "boxplot_noise_progress"
MARKER_VERSION = 1
COMMIT_EVERY = 500


# ---------------------------------------------------------------- helpers

def log(message: str) -> None:
    print(f"[{datetime.now():%H:%M:%S}] {message}", flush=True)


def read_metadata(conn: sqlite3.Connection, key: str) -> Optional[str]:
    try:
        row = conn.execute("SELECT value FROM metadata WHERE key = ?", (key,)).fetchone()
    except sqlite3.OperationalError:
        return None
    return row[0] if row else None


def write_metadata(conn: sqlite3.Connection, key: str, value: str) -> None:
    conn.execute(
        "INSERT INTO metadata (key, value) VALUES (?, ?) "
        "ON CONFLICT(key) DO UPDATE SET value = excluded.value",
        (key, value),
    )


# ---------------------------------------------------------------- the noise itself

def noise_sd(values: np.ndarray, factor: float, cap_fraction: float) -> float:
    """sd = factor * the typical spacing between neighbouring points, 0.0 meaning 'leave alone'.

    Spacing is measured inside the box (p25..p75), as IQR / (points in that range - 1). The
    middle half is where the points are dense and where the eye reads the plot, so this is the
    distance a dot has to move to swap with its neighbour. Taking it from the middle rather than
    from the whole range keeps a few far-out points from inflating it: panels like leafcutter TPM,
    which is zero for most people and large for a handful, would otherwise get noise wider than
    the entire plot.

    The result is then capped at cap_fraction of the p5..p95 spread, so no panel can be given
    noise that is visible at the scale of the plot, whatever its shape.
    """
    finite = values[np.isfinite(values)]
    if finite.size < 4:
        return 0.0
    p5, p25, p75, p95 = np.percentile(finite, [5, 25, 75, 95])
    iqr = p75 - p25
    spread = p95 - p5
    if not np.isfinite(spread) or spread <= 0.0:
        return 0.0  # at most 10% of the points differ at all: nothing noise can do here
    ceiling = cap_fraction * spread
    if not np.isfinite(iqr) or iqr <= 0.0:
        # The middle half is one repeated value (e.g. leafcutter TPM, zero for most people).
        # There is no spacing to measure, so fall back to the ceiling.
        return ceiling
    in_box = int(np.count_nonzero((finite >= p25) & (finite <= p75)))
    sd = min(factor * iqr / max(in_box - 1, 1), ceiling)
    return sd if np.isfinite(sd) and sd > 0.0 else 0.0


def quartiles(values: np.ndarray) -> Optional[np.ndarray]:
    finite = values[np.isfinite(values)]
    if finite.size < 2:
        return None
    return np.percentile(finite, [25, 50, 75])


def reorder(table: pa.Table, row_order: str, columns: Dict[str, np.ndarray],
            panels: np.ndarray, groups: np.ndarray, rng: np.random.Generator) -> pa.Table:
    """Drop the row order that the true values left behind.

    `norm_exp` is a quantile-normalised grid: its value set is the same for every phenotype of a
    given cohort size, so it is effectively public. The files arrive sorted by `norm_exp` within
    each genotype group, and that order alone would let someone snap each noisy value back onto
    its original grid slot and undo the noise. Either order below removes it.

    `sorted` re-sorts on the *noisy* values, which says nothing beyond what is published, and
    keeps the panel and genotype columns in runs so they still compress. `shuffled` is a plain
    permutation: no better for privacy, and it costs roughly 10% in file size.
    """
    if row_order == "keep":
        return table
    if row_order == "shuffled":
        return table.take(pa.array(rng.permutation(table.num_rows)))
    keys: List[np.ndarray] = []
    if "norm_exp" in columns:
        keys.append(columns["norm_exp"])
    elif "tpm_exp" in columns:
        keys.append(columns["tpm_exp"])
    keys.extend([groups, panels])  # last key sorts first in lexsort
    return table.take(pa.array(np.lexsort(tuple(keys))))


def jitter_blob(blob: bytes, factor: float, cap_fraction: float, rng: np.random.Generator,
                row_order: str, measure: bool, stats: Dict[str, float]) -> Optional[bytes]:
    """Return the re-serialized blob, or None if there was nothing to change."""
    # Check the row count from the footer first. Many ge blobs hold zero rows, and materialising
    # a zero-row table makes pyarrow 21 abort the interpreter at shutdown (the work itself
    # finishes, but the process dies with signal 6). Reading only the metadata avoids it.
    if pq.ParquetFile(io.BytesIO(blob)).metadata.num_rows == 0:
        return None
    table = pq.read_table(io.BytesIO(blob))
    if table.num_rows == 0:
        return None
    names = table.schema.names
    present = [c for c in NOISE_COLUMNS if c in names]
    if not present:
        return None

    panels = (table.column(PANEL_COLUMN).to_numpy(zero_copy_only=False)
              if PANEL_COLUMN in names else np.zeros(table.num_rows, dtype=np.int8))
    groups = (table.column(GENOTYPE_COLUMN).to_numpy(zero_copy_only=False)
              if GENOTYPE_COLUMN in names else np.zeros(table.num_rows, dtype=np.int8))

    # copy=True: arrow's numpy view is read-only.
    columns = {c: np.array(table.column(c).to_numpy(zero_copy_only=False),
                           dtype=np.float64, copy=True)
               for c in present}
    changed = False

    for panel in np.unique(panels):
        panel_rows = np.flatnonzero(panels == panel)
        for name in present:
            values = columns[name][panel_rows]
            sd = noise_sd(values, factor, cap_fraction)
            if sd == 0.0:
                stats["panels_skipped"] += 1
                continue

            before_q = ({g: quartiles(values[groups[panel_rows] == g])
                         for g in np.unique(groups[panel_rows])} if measure else {})

            noisy = values + rng.normal(0.0, sd, size=values.size)
            noisy[~np.isfinite(values)] = values[~np.isfinite(values)]
            if name in NON_NEGATIVE_COLUMNS:
                np.maximum(noisy, 0.0, out=noisy)
            columns[name][panel_rows] = noisy
            changed = True
            stats["panels_jittered"] += 1
            stats["points"] += int(values.size)

            if not measure:
                continue
            # How far the drawn boxplot moves, as a share of the panel's own y range: that is
            # what the eye sees, and unlike a per-group IQR it cannot be near zero.
            finite = values[np.isfinite(values)]
            height = float(np.ptp(finite)) if finite.size else 0.0
            if height <= 0:
                continue
            for g, before in before_q.items():
                after = quartiles(noisy[groups[panel_rows] == g])
                if before is None or after is None:
                    continue
                shift = float(np.max(np.abs(after - before))) / height
                stats["quartile_shift_max"] = max(stats["quartile_shift_max"], shift)
                stats["quartile_shift_sum"] += shift
                stats["quartile_shift_n"] += 1
            stats["noise_sd_max"] = max(stats["noise_sd_max"], sd / height)
            stats["panels_measured"] += 1

    if not changed:
        return None

    for name in present:
        index = names.index(name)
        table = table.set_column(index, table.schema.field(index),
                                 pa.array(columns[name], type=pa.float64()))
    table = reorder(table, row_order, columns, panels, groups, rng)

    out = io.BytesIO()
    pq.write_table(table, out, compression="brotli")
    return out.getvalue()


# ---------------------------------------------------------------- per-file work

def empty_stats() -> Dict[str, float]:
    return defaultdict(float)


def process_file(path: Path, factor: float, cap_fraction: float, dry_run: bool, force: bool,
                 row_order: str, seed: Optional[int], measure_every: int) -> Dict[str, object]:
    started = time.time()
    stats = empty_stats()
    result: Dict[str, object] = {"file": path.name, "status": "ok"}

    mode = "ro" if dry_run else "rw"
    conn = sqlite3.connect(f"file:{path}?mode={mode}", uri=True, isolation_level=None, timeout=120)
    try:
        marker = read_metadata(conn, MARKER_KEY)
        if marker and not force:
            result["status"] = "already_done"
            return result

        last_done = -1
        if not dry_run:
            progress = read_metadata(conn, PROGRESS_KEY)
            if progress and not force:
                last_done = int(progress)
                result["resumed_from"] = last_done

        rng = np.random.default_rng(seed if seed is not None
                                    else int.from_bytes(os.urandom(8), "little"))

        if not dry_run:
            conn.execute("BEGIN")
        rows_seen = rows_written = 0
        pending: List[Tuple[bytes, int]] = []

        cursor = conn.execute(
            f"SELECT id, {BLOB_COLUMN} FROM main WHERE id > ? ORDER BY id", (last_done,)
        )
        writer = conn.cursor()
        for row_id, blob in cursor:
            rows_seen += 1
            if blob is None:
                continue
            measure = (rows_seen % measure_every == 1) or measure_every == 1
            new_blob = jitter_blob(blob, factor, cap_fraction, rng, row_order, measure, stats)
            if new_blob is None:
                stats["rows_empty"] += 1
                continue
            rows_written += 1
            if dry_run:
                continue
            pending.append((new_blob, row_id))
            if len(pending) >= COMMIT_EVERY:
                writer.executemany(f"UPDATE main SET {BLOB_COLUMN} = ? WHERE id = ?", pending)
                write_metadata(writer, PROGRESS_KEY, str(pending[-1][1]))
                conn.execute("COMMIT")
                conn.execute("BEGIN")
                pending.clear()

        if not dry_run:
            if pending:
                writer.executemany(f"UPDATE main SET {BLOB_COLUMN} = ? WHERE id = ?", pending)
                write_metadata(writer, PROGRESS_KEY, str(pending[-1][1]))
            write_metadata(writer, MARKER_KEY, json.dumps({
                "version": MARKER_VERSION,
                "applied": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
                "factor": factor,
                "cap_fraction": cap_fraction,
                "columns": list(NOISE_COLUMNS),
                "unit": "point spacing inside p25..p75, per panel; capped at a share of p5..p95",
                "row_order": row_order,
                "rows_changed": rows_written,
            }))
            conn.execute("COMMIT")

        result.update({
            "rows_seen": rows_seen,
            "rows_changed": rows_written,
            "rows_empty": int(stats["rows_empty"]),
            "panels_jittered": int(stats["panels_jittered"]),
            "panels_skipped": int(stats["panels_skipped"]),
            "panels_measured": int(stats["panels_measured"]),
            "points": int(stats["points"]),
            "quartile_shift_max": round(stats["quartile_shift_max"], 5),
            "quartile_shift_mean": round(
                stats["quartile_shift_sum"] / stats["quartile_shift_n"], 5)
            if stats["quartile_shift_n"] else 0.0,
            "noise_sd_max": round(stats["noise_sd_max"], 5),
            "seconds": round(time.time() - started, 1),
        })
        return result
    except Exception as error:  # noqa: BLE001 - one bad file must not kill the run
        if not dry_run:
            try:
                conn.execute("ROLLBACK")
            except sqlite3.Error:
                pass
        result.update({"status": "error", "error": f"{type(error).__name__}: {error}"})
        return result
    finally:
        conn.close()


# ---------------------------------------------------------------- verification

def verify_file(path: Path, max_rows: int) -> Dict[str, object]:
    """How many people can still be matched between two plots of the same phenotype.

    Before the noise this is 100%. After it, it should be ~0%.
    """
    conn = sqlite3.connect(f"file:{path}?mode=ro", uri=True)
    try:
        marker = read_metadata(conn, MARKER_KEY)
        panels: Dict[str, Dict[str, np.ndarray]] = defaultdict(dict)
        rows = conn.execute(
            f"SELECT variant, {BLOB_COLUMN} FROM main ORDER BY id LIMIT ?", (max_rows,)
        ).fetchall()
        for variant, blob in rows:
            if blob is None:
                continue
            if pq.ParquetFile(io.BytesIO(blob)).metadata.num_rows == 0:
                continue  # see jitter_blob: zero-row tables crash pyarrow at shutdown
            table = pq.read_table(io.BytesIO(blob))
            if PANEL_COLUMN not in table.schema.names:
                continue
            panel_ids = table.column(PANEL_COLUMN).to_numpy(zero_copy_only=False)
            values = np.asarray(table.column("norm_exp").to_numpy(zero_copy_only=False),
                                dtype=np.float64)
            for panel in np.unique(panel_ids):
                panels[panel][variant] = values[panel_ids == panel]

        pairs = matched = total = 0
        for panel, by_variant in panels.items():
            if len(by_variant) < 2:
                continue
            variants = sorted(by_variant)
            first, second = by_variant[variants[0]], by_variant[variants[1]]
            if first.size != second.size:
                continue
            pairs += 1
            total += first.size
            matched += int(np.isin(first, second).sum())
        return {
            "file": path.name,
            "noise_marker": "yes" if marker else "no",
            "phenotype_pairs_tested": pairs,
            "points": total,
            "matched_exactly": matched,
            "matched_fraction": round(matched / total, 4) if total else 0.0,
        }
    finally:
        conn.close()


# ---------------------------------------------------------------- driver

def parse_args(argv: Optional[Sequence[str]] = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Add noise to the per-sample boxplot values in browser plot files.",
        formatter_class=argparse.RawDescriptionHelpFormatter,
    )
    parser.add_argument("plot_dir", help="Directory of <dataset_id>.sqlite plot files (plot_data/).")
    parser.add_argument("--factor", type=float, default=2.0,
                        help="Noise sd in units of the spacing between neighbouring points inside "
                             "the box (default: 2.0).")
    parser.add_argument("--cap-fraction", type=float, default=0.02,
                        help="Hard ceiling on the noise sd, as a share of each panel's p5..p95 "
                             "spread (default: 0.02). Stops skewed panels, e.g. mostly-zero TPM, "
                             "from being given noise that shows.")
    parser.add_argument("--measure-every", type=int, default=25,
                        help="Measure the quartile shift on 1 row in N (default: 25). Measuring "
                             "every row roughly doubles the runtime; use 1 with --dry-run.")
    parser.add_argument("--jobs", type=int, default=1, help="Files to process at once (default: 1).")
    parser.add_argument("--dry-run", action="store_true",
                        help="Measure and report, write nothing.")
    parser.add_argument("--verify", action="store_true",
                        help="Report how many people can still be matched between plots; no writing.")
    parser.add_argument("--verify-rows", type=int, default=400,
                        help="Rows per file to read in --verify (default: 400).")
    parser.add_argument("--force", action="store_true",
                        help="Re-apply to files already marked as done (adds noise a second time).")
    parser.add_argument("--row-order", choices=("sorted", "shuffled", "keep"), default="sorted",
                        help="What to do with the row order, which still holds the ranking of the "
                             "true values. sorted (default): re-sort on the noisy values, matching "
                             "the layout these files already have. shuffled: random order, ~10%% "
                             "larger files for no extra protection. keep: leave it, which lets the "
                             "noise be undone.")
    parser.add_argument("--limit-files", type=int, help="Only the first N files, for testing.")
    parser.add_argument("--datasets", nargs="+", help="Only these dataset ids, e.g. QTD000003.")
    parser.add_argument("--seed", type=int,
                        help="Fixed seed, for reproducible test runs only. Leave unset for real "
                             "runs: a published seed would let the noise be removed.")
    parser.add_argument("--report", help="Write a per-file TSV report here.")
    return parser.parse_args(argv)


def collect_files(args: argparse.Namespace) -> List[Path]:
    plot_dir = Path(args.plot_dir).resolve()
    if not plot_dir.is_dir():
        raise SystemExit(f"Not a directory: {plot_dir}")
    files = sorted(plot_dir.glob("*.sqlite"))
    if args.datasets:
        wanted = {d if d.endswith(".sqlite") else f"{d}.sqlite" for d in args.datasets}
        files = [f for f in files if f.name in wanted]
    if args.limit_files:
        files = files[: args.limit_files]
    if not files:
        raise SystemExit(f"No matching .sqlite files in {plot_dir}")
    return files


def write_report(path: str, results: List[Dict[str, object]]) -> None:
    keys: List[str] = []
    for result in results:
        for key in result:
            if key not in keys:
                keys.append(key)
    with open(path, "w", encoding="utf-8") as handle:
        handle.write("\t".join(keys) + "\n")
        for result in results:
            handle.write("\t".join(str(result.get(k, "")) for k in keys) + "\n")


def main(argv: Optional[Sequence[str]] = None) -> int:
    args = parse_args(argv)
    files = collect_files(args)

    if args.verify:
        log(f"Verifying {len(files)} file(s)")
        results = [verify_file(f, args.verify_rows) for f in files]
        for result in results:
            log(f"  {result['file']}: noise marker {result['noise_marker']}, "
                f"{result['phenotype_pairs_tested']} phenotype pairs, "
                f"{result['matched_exactly']}/{result['points']} points still matched "
                f"({result['matched_fraction']:.1%})")
        if args.report:
            write_report(args.report, results)
            log(f"Report: {args.report}")
        return 0

    mode = "DRY RUN, nothing is written" if args.dry_run else "writing in place"
    log(f"{len(files)} file(s), factor {args.factor}, {args.jobs} job(s), {mode}")
    if args.seed is not None and not args.dry_run:
        log("WARNING: --seed set on a real run. A known seed makes the noise removable.")

    work = [(f, args.factor, args.cap_fraction, args.dry_run, args.force,
             args.row_order, args.seed, max(args.measure_every, 1))
            for f in files]
    results: List[Dict[str, object]] = []
    started = time.time()

    if args.jobs > 1:
        with Pool(args.jobs) as pool:  # noqa: SIM117 - kept flat for the interrupt handler below
            for number, result in enumerate(pool.starmap(process_file, work, chunksize=1), 1):
                results.append(result)
                log(f"  [{number}/{len(files)}] {result['file']}: {result['status']} "
                    f"({result.get('rows_changed', 0)} rows, {result.get('seconds', 0)}s)")
    else:
        for number, item in enumerate(work, 1):
            result = process_file(*item)
            results.append(result)
            log(f"  [{number}/{len(files)}] {result['file']}: {result['status']} "
                f"({result.get('rows_changed', 0)} rows, {result.get('seconds', 0)}s)")

    ok = [r for r in results if r["status"] == "ok"]
    errors = [r for r in results if r["status"] == "error"]
    skipped = [r for r in results if r["status"] == "already_done"]

    log(f"Done in {(time.time() - started) / 60:.1f} min: "
        f"{len(ok)} processed, {len(skipped)} already done, {len(errors)} failed")
    if ok:
        log(f"  rows changed: {sum(int(r['rows_changed']) for r in ok)}, "
            f"points jittered: {sum(int(r['points']) for r in ok)}")
        measured = [r for r in ok if int(r["panels_measured"]) > 0]
        if measured:
            log(f"  largest box-edge shift: "
                f"{max(float(r['quartile_shift_max']) for r in measured):.2%} of a panel's y range")
            log(f"  mean box-edge shift:    "
                f"{np.mean([float(r['quartile_shift_mean']) for r in measured]):.2%} "
                f"of a panel's y range")
            log(f"  largest noise sd:       "
                f"{max(float(r['noise_sd_max']) for r in measured):.2%} of a panel's y range")
    for result in errors:
        log(f"  FAILED {result['file']}: {result['error']}")
    if args.report:
        write_report(args.report, results)
        log(f"Report: {args.report}")
    return 1 if errors else 0


if __name__ == "__main__":
    try:
        code = main()
    except KeyboardInterrupt:
        # The current file's open transaction is rolled back when its connection closes, so the
        # file stays consistent; everything committed before that is kept and a re-run goes on
        # from there.
        log("Interrupted. Re-run the same command to continue where it stopped.")
        code = 130
    # Leave without running the interpreter's teardown: pyarrow 21 can abort there (signal 6)
    # long after every file has been written and committed, which would make a finished run look
    # like a failed one.
    sys.stdout.flush()
    sys.stderr.flush()
    os._exit(code)
