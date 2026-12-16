#!/usr/bin/env python3
"""Build a chrX-only plotgen input for one study (to fill in missing chrX plots).

For every dataset of --study-id in --input-tsv:
  - credible_sets_file -> a copy keeping only chromosome X rows (<out-dir>/credible_sets/)
  - coverage_path      -> <coverage-dir>/<qtl_group>_chrX.parquet (cov-parq --chrom X output)
  - sumstats folders   -> .../qtlmap/<name>/sumstats_batches/... becomes
                          <sumstats-root>/<name>/sumstats_batches/... (chrX files extracted from the tars)
Writes <out-dir>/<study_label>_chrX_input.tsv and reports paths that do not exist yet.

Tied top-PIP variants: prepare_batches.py picks one of them arbitrarily, so a new run can plot a different
variant than the plot_variant the browser looks up. To plot exactly the existing plot_variant, the other
variants tied at the top PIP are dropped from the chrX credible-set copy (it only feeds this patch run).
--plot-variant-db is the release data.sqlite (what the browser uses), or the study sqlite the browser DB
build uses for this study (see the release manifest.tsv). Datasets without chrX credible sets are skipped.

Example:
  python scripts/make_chrx_patch_input.py \
      --input-tsv input/batch_040626/batch_040626_all_input.tsv --study-id QTS000019 \
      --plot-variant-db /gpfs/helios/projects/eQTLCatalogue/coverage_plots/merged_versions/2026-11-30_22-11-31/data.sqlite \
      --coverage-dir /gpfs/helios/projects/eQTLCatalogue/coverage_parquet/_rebuild/Lepik_2017 \
      --sumstats-root /gpfs/helios/home/kerimov/alasoo_lab/plotgen/data/sumstats_chrX \
      --out-dir /gpfs/helios/home/kerimov/alasoo_lab/plotgen/data/chrX_patch/Lepik_2017
"""
import argparse
import csv
import os
import re
import sqlite3

import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq

PATH_COLUMNS = ["credible_sets_file", "sample_meta", "vcf_file", "coverage_path", "usage_matrix_norm", "tpm_matrix",
                "exon_summ_stats_files", "all_summ_stats_files", "pheno_meta", "scaling_factors"]


def keep_existing_plot_variant(table, dataset_id, plot_variants):
    """Drop the variants tied at the top PIP that are not the existing plot_variant of their credible set.

    Mirrors prepare_batches.py: the top-PIP variant is taken among rows with a non-null position.
    Fails if a credible set has no existing plot_variant or it is not a top-PIP variant.
    """
    df = table.select(["cs_id", "variant", "pip", "position"]).to_pandas()
    df["credible_set"] = dataset_id + "_" + df["cs_id"]
    has_pos = df["position"].notna()
    top_pip = df[has_pos].groupby("credible_set")["pip"].max()
    df["is_top"] = has_pos & (df["pip"] == df["credible_set"].map(top_pip))
    df["plot_variant"] = df["credible_set"].map(plot_variants)

    no_plot_variant = sorted(set(df.loc[df["plot_variant"].isna(), "credible_set"]))
    if no_plot_variant:
        raise SystemExit(f"{dataset_id}: no plot_variant in --qts-sqlite for {len(no_plot_variant)} credible sets, "
                         f"e.g. {no_plot_variant[:3]}")
    top_sets = set(df.loc[df["is_top"], "credible_set"])
    ok_sets = set(df.loc[df["is_top"] & (df["variant"] == df["plot_variant"]), "credible_set"])
    if top_sets != ok_sets:
        bad = sorted(top_sets - ok_sets)
        raise SystemExit(f"{dataset_id}: plot_variant is not a top-PIP variant for {len(bad)} credible sets, "
                         f"e.g. {bad[:3]}")

    drop = df["is_top"] & (df["variant"] != df["plot_variant"])
    n_sets = df.loc[drop, "credible_set"].nunique()
    return table.filter(pa.array(~drop.to_numpy())), int(drop.sum()), n_sets


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--input-tsv", required=True, nargs="+",
                        help="Original plotgen input TSV(s); each dataset_id may occur in only one of them.")
    parser.add_argument("--study-id", required=True)
    parser.add_argument("--plot-variant-db", "--qts-sqlite", dest="plot_variant_db", required=True,
                        help="sqlite with credible_set_table whose plot_variant values are kept: the release "
                             "data.sqlite, or the study sqlite the browser DB build uses.")
    parser.add_argument("--coverage-dir", help="Folder with <qtl_group>_chrX.parquet files. Omit to keep the input "
                                                "row's coverage_path (when that parquet already has chrX).")
    parser.add_argument("--credible-sets", help="File with one credible_set id per line (e.g. QTD000233_ENST..._L1): "
                                                "keep only these chrX credible sets, for datasets whose other chrX "
                                                "credible sets already have plots.")
    parser.add_argument("--sumstats-root", required=True, help="Folder with the extracted chrX sumstats batches.")
    parser.add_argument("--replace", nargs=2, action="append", default=[], metavar=("OLD", "NEW"),
                        help="Replace OLD with NEW in all path columns (for moved folders). Repeatable.")
    parser.add_argument("--out-dir", required=True)
    args = parser.parse_args()

    header, rows = None, []
    for input_tsv in args.input_tsv:
        with open(input_tsv, newline="") as handle:
            reader = csv.DictReader(handle, delimiter="\t")
            if header is None:
                header = reader.fieldnames
            elif set(reader.fieldnames) != set(header):
                raise SystemExit(f"{input_tsv} has different columns than {args.input_tsv[0]}")
            rows += [row for row in reader if row["study_id"] == args.study_id]
    if not rows:
        raise SystemExit(f"No rows for {args.study_id} in {args.input_tsv}")
    duplicated = sorted({r["dataset_id"] for r in rows if sum(x["dataset_id"] == r["dataset_id"] for x in rows) > 1})
    if duplicated:
        raise SystemExit(f"dataset_id in more than one input row: {duplicated}")

    cs_dir = os.path.join(args.out_dir, "credible_sets")
    os.makedirs(cs_dir, exist_ok=True)
    pattern = re.compile(r"^.*/r8_run_folders/qtlmap/([^/]+)/sumstats_batches/")
    not_found = []
    kept_rows = []
    wanted, found = None, set()
    if args.credible_sets:
        with open(args.credible_sets) as handle:
            wanted = {line.strip() for line in handle if line.strip()}
    qts = sqlite3.connect(f"file:{args.plot_variant_db}?mode=ro", uri=True)
    for row in rows:
        for old, new in args.replace:
            for column in PATH_COLUMNS:
                row[column] = row[column].replace(old, new)
        table = pq.read_table(row["credible_sets_file"])
        chrx = table.filter(pc.equal(table["chromosome"], "X"))
        if wanted is not None:
            ids = pc.binary_join_element_wise(row["dataset_id"], chrx["cs_id"], "_")
            chrx = chrx.filter(pc.is_in(ids, value_set=pa.array(sorted(wanted))))
            found.update(row["dataset_id"] + "_" + cs for cs in chrx["cs_id"].to_pylist())
        if chrx.num_rows == 0:
            print(f"{row['dataset_id']} {row['quant_method']}: no chrX credible sets, skipped")
            continue
        kept_rows.append(row)
        plot_variants = dict(qts.execute(
            "SELECT DISTINCT credible_set, plot_variant FROM credible_set_table "
            "WHERE dataset_id = ? AND plot_variant IS NOT NULL AND plot_variant != ''", (row["dataset_id"],)))
        chrx, n_dropped, n_tied = keep_existing_plot_variant(chrx, row["dataset_id"], plot_variants)
        cs_path = os.path.join(cs_dir, os.path.basename(row["credible_sets_file"]))
        pq.write_table(chrx, cs_path)
        print(f"{row['dataset_id']} {row['quant_method']}: {chrx.num_rows} chrX credible-set rows "
              f"({len(set(chrx['cs_id'].to_pylist()))} credible sets); dropped {n_dropped} tied top-PIP rows "
              f"in {n_tied} credible sets to keep the existing plot_variant")
        row["credible_sets_file"] = cs_path
        if args.coverage_dir:
            row["coverage_path"] = os.path.join(args.coverage_dir, f"{row['qtl_group']}_chrX.parquet")
        for column in ("exon_summ_stats_files", "all_summ_stats_files"):
            row[column] = pattern.sub(lambda m: f"{args.sumstats_root}/{m.group(1)}/sumstats_batches/", row[column])
        not_found += [f"{row['dataset_id']} {c}: {row[c]}" for c in PATH_COLUMNS if not os.path.exists(row[c])]

    out_tsv = os.path.join(args.out_dir, f"{rows[0]['study_name']}_chrX_input.tsv")
    with open(out_tsv, "w", newline="") as handle:
        writer = csv.DictWriter(handle, fieldnames=header, delimiter="\t", lineterminator="\n")
        writer.writeheader()
        writer.writerows(kept_rows)
    print(f"Wrote {out_tsv} ({len(kept_rows)} datasets)")
    if wanted is not None:
        print(f"--credible-sets: {len(found)} of {len(wanted)} listed chrX credible sets found")
        for cs in sorted(wanted - found)[:20]:
            print("  not found: " + cs)
    print("Paths that do not exist (yet):" if not_found else "All paths exist.")
    for line in not_found:
        print("  " + line)


if __name__ == "__main__":
    main()
