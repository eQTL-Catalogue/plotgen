#!/usr/bin/env python3
"""Run plotgen-rs on the inputs of finished pipeline runs and compare it with their R output.

Run from the plotgen root (see sbatch_runs/check_plotgen_rs_chrX.sh):
    .venv/bin/python scripts/check_plotgen_rs.py --run INPUT.tsv PLOTS_DIR [--run ...] --out NEW_DIR

INPUT.tsv is the --studyFile of the pipeline run and PLOTS_DIR its --outdir. All coverage bins are written, so that
every bin stored by R can be compared. Writes one folder per dataset (with log.txt) and summary.tsv.
"""
import argparse
import csv
import os
import re
import subprocess
import sys
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

import pandas as pd
import pyarrow.parquet as pq

import make_chr22_package as chr22
from make_full_geuvadis_inputs import convert_matrix

PLOTGEN = chr22.ROOT / "plotgen-rs/target/release/plotgen"
COMPARE = chr22.ROOT / "scripts/compare_plot_sqlite.py"
GTFS = {"gtf": chr22.GTFS["Homo_sapiens.GRCh38.105.chr22.gtf"],
        "tx": chr22.GTFS["gencode.v39.annotation.nochr.chr22.gtf"],
        "txrev": chr22.GTFS["txrevise.all.chr22.gff3"]}
BATCH_FILE = re.compile(r"_chr_(\d+|X)_(\d+)_(\d+)\.parquet$")


def sumstats_paths(folder, signals):
    files = {}
    for path in sorted(Path(folder).glob("*.parquet")):
        chromosome, start, end = BATCH_FILE.search(path.name).groups()
        files.setdefault(chromosome, []).append((int(start), int(end), str(path)))
    return [[p for start, end, p in files.get(str(c), []) if start <= position <= end]
            for c, position in zip(signals["chromosome"], signals["position"])]


def write_signals(row, target):
    """Like bin/prepare_batches.py with a single batch: the variant with the highest PIP of each credible set."""
    cs = pq.read_table(row["credible_sets_file"]).to_pandas()
    cs["cs_id"] = row["dataset_id"] + "_" + cs["cs_id"]
    cs = cs[cs["position"].notna()].sort_values(["cs_id", "pip"], ascending=[True, False], kind="stable")
    signals = cs.drop_duplicates("cs_id")
    meta = pd.read_csv(row["pheno_meta"], sep="\t", usecols=["phenotype_id", "strand", "gene_name", "group_id", "quant_id"])
    signals = signals.merge(meta, left_on="molecular_trait_id", right_on="phenotype_id", how="left")
    signals["nominal_cc_path"] = sumstats_paths(row["all_summ_stats_files"], signals)
    signals["nominal_exon_cc_path"] = sumstats_paths(row["exon_summ_stats_files"], signals)
    signals.drop(columns="phenotype_id").to_parquet(target, index=False)
    return len(signals)


def prepare(row, folder):
    """Write the input files and return the plotgen command."""
    method = row["quant_method"]
    write_signals(row, folder / "signals.parquet")
    command = [PLOTGEN, "--method", method, "--dataset-id", row["dataset_id"], "--qtl-group", row["qtl_group"],
               "--out", folder / "new.sqlite", "--plot-fraction", "1", "--finemap-susie", folder / "signals.parquet",
               "--sample-meta", row["sample_meta"], "--vcf-file", row["vcf_file"],
               "--coverage-parquet", row["coverage_path"], "--div-scaling-factors", row["scaling_factors"],
               "--mane-transcript-gene-map", chr22.ANNOT / "MANE_transcript_gene_map.txt", "--gtf-file", GTFS["gtf"]]
    if method != "ge":
        convert_matrix(row["usage_matrix_norm"], folder / "norm.parquet")
        convert_matrix(row["tpm_matrix"], folder / "tpm.parquet")
        command += ["--phenotype-meta", row["pheno_meta"], "--usage-matrix-norm", folder / "norm.parquet",
                    "--tpm-matrix", folder / "tpm.parquet"]
    if method in ("tx", "txrev"):
        command += [f"--{method}-gtf-file", GTFS[method]]
    return command


def check(row, plots_dir, out, threads):
    dataset, method = row["dataset_id"], row["quant_method"]
    folder = out / dataset
    folder.mkdir()
    result = {k: row[k] for k in ("study_name", "qtl_group", "quant_method", "dataset_id")}
    result |= dict(result="", reference=0, match=0, differ=0, missing=0, extra=0)
    with open(folder / "log.txt", "w") as log:
        try:
            command = prepare(row, folder)
            subprocess.run(command, stdout=log, stderr=log, check=True, env={**os.environ, "RAYON_NUM_THREADS": str(threads)})
            reference = Path(plots_dir) / f"{dataset}_{row['qtl_group']}_{method}" / f"{dataset}.sqlite"
            done = subprocess.run([sys.executable, "-B", COMPARE, reference, folder / "new.sqlite"], capture_output=True, text=True)
            log.write(done.stdout + done.stderr)
            for key, pattern in (("reference", r"(\d+) reference plots"), ("match", r"plots that match: (\d+)"),
                                 ("differ", r"plots that differ: (\d+)"), ("missing", r"plot missing in new file: (\d+)"),
                                 ("extra", r"extra plots in new file: (\d+)")):
                found = re.search(pattern, done.stdout)
                result[key] = int(found[1]) if found else 0
            same = done.returncode == 0 and result["match"] == result["reference"] > 0
            result["result"] = "OK" if same else "DIFFERENT" if result["reference"] else "FAILED"
        except Exception as error:
            log.write(f"\n{error!r}\n")
            result["result"] = "FAILED"
    for name in ("norm.parquet", "tpm.parquet"):  # large, and quick to make again
        (folder / name).unlink(missing_ok=True)
    print(*result.values(), sep="\t", flush=True)
    return result


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--run", nargs=2, action="append", required=True, metavar=("INPUT_TSV", "PLOTS_DIR"))
    parser.add_argument("--out", type=Path, required=True, help="new folder to create")
    parser.add_argument("--studies", nargs="+", help="only these study names")
    parser.add_argument("--jobs", type=int, default=4, help="datasets at the same time")
    parser.add_argument("--threads", type=int, default=4, help="plotgen threads per dataset")
    args = parser.parse_args()
    rows = [(r, plots) for tsv, plots in args.run for r in csv.DictReader(open(tsv), delimiter="\t")
            if not args.studies or r["study_name"] in args.studies]
    out = args.out.resolve()
    out.mkdir(parents=True)  # fails if the folder exists, so nothing is overwritten
    with ThreadPoolExecutor(args.jobs) as pool:
        table = pd.DataFrame(pool.map(lambda r: check(*r, out, args.threads), rows))
    table.to_csv(out / "summary.tsv", sep="\t", index=False)
    numbers = ["reference", "match", "differ", "missing", "extra"]
    print("\n" + table.groupby("study_name")[numbers].sum().to_string())
    print(f"\n{(table['result'] == 'OK').sum()} of {len(table)} datasets OK; {table['match'].sum()} of {table['reference'].sum()} plots match")
    print(table.loc[table["result"] != "OK"].to_string(index=False) if (table["result"] != "OK").any() else "No differences")
    sys.exit(int((table["result"] != "OK").any()))


if __name__ == "__main__":
    main()
