#!/usr/bin/env python3
"""Collect chr22 GEUVADIS inputs and the existing plot outputs in one folder, for rewriting the R plot scripts elsewhere.

Run from the plotgen root with bcftools on the PATH (see sbatch_runs/make_chr22_package.sh):
    .venv/bin/python -E scripts/make_chr22_package.py --out data/chr22_package
Original files are only read. --methods limits the run to some quant methods (for a quick test).
"""
import argparse
import csv
import gzip
import io
import re
import shutil
import sqlite3
import subprocess
import tarfile
from concurrent.futures import ProcessPoolExecutor
from pathlib import Path

import pandas as pd
import pyarrow as pa
import pyarrow.csv as pacsv
import pyarrow.parquet as pq

ROOT = Path(__file__).resolve().parent.parent
PLOTS = Path("/gpfs/helios/projects/eQTLCatalogue/coverage_plots")
ANNOT = Path("/gpfs/space/projects/genomic_references/annotations/eQTLCatalogue/v1.0")
INPUT_TSVS = [ROOT / "data/chrX_patch/GEUVADIS/GEUVADIS_all_input_rebuilt.tsv",
              ROOT / "input/remaining_majiq/remaining_majiq_GEUVADIS_AFR.tsv"]  # the run that made the majiq reference
GTFS = {"Homo_sapiens.GRCh38.105.chr22.gtf": ANNOT / "Homo_sapiens.GRCh38.105.gtf",
        "gencode.v39.annotation.nochr.chr22.gtf": ANNOT / "GENCODE/gencode.v39.annotation.nochr.gtf",
        "txrevise.all.chr22.gff3": Path("/gpfs/helios/projects/otar2069/coverage_plot_data/txrevise.all.gff3")}
# The sumstats folders named in the input TSVs were archived: dataset -> tar in data/sumstats_archives
TARS = {"ge": "GEUVADIS_ge", "exon": "GEUVADIS_exon"}
EXON_DATASET = "QTD000111"
WIGGLEPLOTR = ("https://codeload.github.com/kauralasoo/wiggleplotr/tar.gz/"
               "63840336a9fe0fe6f391df71588169cf18bb3fac")  # version inside the coverage_plot:v6 container
R_VERSION = "b213039"  # last commit before plotgen-rs replaced the R scripts
CHR22 = r"variant LIKE 'chr22\_%' ESCAPE '\'"


def reference_sqlite(row):
    run = "GEUVADIS_AFR_LCL_majiq" if row["quant_method"] == "majiq" else "GEUVADIS_all"
    name = row["dataset_id"]
    return PLOTS / run / f"{name}_{row['qtl_group']}_{row['quant_method']}" / f"{name}.sqlite"


def reference_keys(row):
    with sqlite3.connect(f"file:{reference_sqlite(row)}?mode=ro&immutable=1", uri=True) as con:
        return con.execute(f"SELECT credible_set_id, variant FROM main WHERE {CHR22}").fetchall()


def copy_reference(row, out, where=CHR22):
    """Copy the chr22 rows (or those matching `where`), blobs unchanged."""
    target = out / "reference" / f"{row['dataset_id']}.sqlite"
    con = sqlite3.connect(f"file:{target}", uri=True)
    con.execute(f"ATTACH 'file:{reference_sqlite(row)}?mode=ro&immutable=1' AS src")
    for (sql,) in con.execute("SELECT sql FROM src.sqlite_master WHERE type='table' AND name IN ('main','metadata')").fetchall():
        con.execute(sql)
    con.execute(f"INSERT INTO main SELECT * FROM src.main WHERE {where}")
    con.execute("INSERT INTO metadata SELECT * FROM src.metadata")
    con.commit()
    con.close()


def copy_coverage(row, out):
    source = pq.ParquetFile(row["coverage_path"])
    with pq.ParquetWriter(out / "inputs/common/LCL.chr22.parquet", source.schema_arrow, compression="snappy") as writer:
        for i in range(source.metadata.num_row_groups):
            stats = source.metadata.row_group(i).column(0).statistics
            if stats.min <= "22" <= stats.max:
                table = source.read_row_group(i)
                writer.write_table(table.filter(pa.compute.equal(table["seqnames"], "22")))


def copy_gtf(name, source, out):
    with open(source) as src, open(out / "inputs/common" / name, "w") as dst:
        dst.writelines(line for line in src if line.startswith(("#", "22\t")))


def copy_vcf(row, out):
    target = out / "inputs/common/GEUVADIS.filtered.chr22.vcf.gz"
    subprocess.run(["bcftools", "view", "-r", "22", "-Oz", "-o", target, row["vcf_file"]], check=True)
    subprocess.run(["bcftools", "index", "-t", target], check=True)


def copy_code(out):
    code = out / "code"
    code.mkdir(exist_ok=True)
    old = subprocess.run(["git", "-C", ROOT, "archive", R_VERSION, "bin", "modules/generate_plot_data.nf"],
                         check=True, stdout=subprocess.PIPE).stdout
    subprocess.run(["tar", "-x", "-C", code], input=old, check=True)
    shutil.copy(ROOT / "scripts/compare_plot_sqlite.py", code)
    shutil.copy(PLOTS / "GEUVADIS_all/pipeline_info/nf-core/pipeline_trace.txt", code / "GEUVADIS_all_pipeline_trace.txt")
    subprocess.run(["curl", "-sfL", "-o", code / "wiggleplotr_6384033.tar.gz", WIGGLEPLOTR], check=True)


def filter_phenotypes(row, folder):
    """Phenotype metadata as text, expression matrices as the parquet files the R scripts read."""
    ids = set()
    with gzip.open(row["pheno_meta"], "rt") as src, gzip.open(folder / "phenotype_metadata.tsv.gz", "wt") as dst:
        chrom = None
        for line in src:
            fields = line.rstrip("\n").split("\t")
            if line.startswith("#"):
                dst.write(line)
            elif chrom is None:
                chrom = fields.index("chromosome")
                pheno = fields.index("phenotype_id")
                dst.write(line)
            elif fields[chrom].strip('"') == "22":
                ids.add(fields[pheno].strip('"'))
                dst.write(line)
    for column, name in (("usage_matrix_norm", "norm.parquet"), ("tpm_matrix", "tpm.parquet")):
        kept = io.BytesIO()
        with gzip.open(row[column], "rb") as src:
            kept.write(next(src))
            for line in src:
                if line.split(b"\t", 1)[0].decode().strip('"\n').removeprefix("gene:") in ids:
                    kept.write(line)
        kept.seek(0)
        table = pacsv.read_csv(kept, parse_options=pacsv.ParseOptions(delimiter="\t"))
        if table.num_rows == 0:
            raise ValueError(f"no chr22 rows in {row[column]}")
        pq.write_table(table, folder / name)


def extract_sumstats(row, folder, variants):
    """Keep only rows of the plotted variants. File names and row order stay, as the R code uses both."""
    folder.mkdir()
    tar_path = ROOT / "data/sumstats_archives" / f"{TARS.get(row['quant_method'], 'GEUVADIS_other')}.tar"
    wanted = re.compile(rf"/{row['dataset_id']}/all/[^/]*_chr_22_\d+_\d+\.parquet$")
    with tarfile.open(tar_path, "r:") as tar:
        for member in tar:
            if wanted.search(member.name):
                table = pq.read_table(tar.extractfile(member), filters=[("variant", "in", variants)])
                pq.write_table(table, folder / Path(member.name).name)


def package_method(row, out, variants):
    folder = out / "inputs" / row["quant_method"]
    folder.mkdir()
    filter_phenotypes(row, folder)
    extract_sumstats(row, folder / "sumstats", variants)
    copy_reference(row, out)


def matching_files(out, method, position):
    """Same rule and order as find_matching_files in bin/prepare_batches.py."""
    files = []
    for path in sorted((out / "inputs" / method / "sumstats").glob("*.parquet")):
        start, end = map(int, re.search(r"_chr_22_(\d+)_(\d+)\.parquet$", path.name).groups())
        if start <= position <= end:
            files.append(str(path.relative_to(out)))
    return files


def write_signals(row, out):
    """signals.parquet = output of bin/prepare_batches.py, with the lead variants that the reference used."""
    folder = out / "inputs" / row["quant_method"]
    cs = pq.read_table(row["credible_sets_file"], filters=[("chromosome", "=", "22")]).to_pandas()
    meta = pd.read_csv(folder / "phenotype_metadata.tsv.gz", sep="\t", comment="#", dtype={"chromosome": str})
    cs = cs.merge(meta[["phenotype_id", "strand", "gene_name", "group_id", "quant_id"]],
                  left_on="molecular_trait_id", right_on="phenotype_id", how="left").drop(columns="phenotype_id")
    cs["cs_id"] = row["dataset_id"] + "_" + cs["cs_id"]
    keys = pd.DataFrame(reference_keys(row), columns=["cs_id", "variant"])
    signals = cs.merge(keys, on=["cs_id", "variant"]).drop_duplicates(["cs_id", "variant"])
    signals["nominal_cc_path"] = [matching_files(out, row["quant_method"], p) for p in signals["position"]]
    signals["nominal_exon_cc_path"] = [matching_files(out, "exon", p) for p in signals["position"]]
    signals.to_parquet(folder / "signals.parquet", index=False)
    unplotted = cs[~cs["cs_id"].isin(keys["cs_id"])]
    unplotted.to_csv(folder / "credible_sets_without_plot.tsv", sep="\t", index=False)
    print(f"{row['quant_method']}: {len(keys)} reference plots, {len(signals)} signals, "
          f"{unplotted['cs_id'].nunique()} credible sets without a plot", flush=True)
    if len(keys) != len(signals):
        raise ValueError(f"{row['quant_method']}: some reference plots have no credible set row")


def write_readme(rows, out):
    lines = ["# GEUVADIS chr22 package", "",
             "Inputs and existing outputs of the plotgen R scripts, to validate a rewrite. Paths are relative to this folder.", "",
             "- `inputs/common/`: coverage, genotypes, sample metadata, scaling factors, annotations (chr22 only)",
             "- `inputs/<method>/signals.parquet`: one row per plot, same format as the `--finemap_susie` input of the R scripts",
             "- `inputs/<method>/`: `norm.parquet`, `tpm.parquet`, `phenotype_metadata.tsv.gz`, `credible_sets_without_plot.tsv`",
             "- `inputs/<method>/sumstats/`: nominal summary statistics, only the rows of plotted variants",
             "- `reference/<dataset_id>.sqlite`: chr22 rows of the existing plot files, blobs unchanged",
             "- `code/`: the R and Python scripts, wiggleplotr source, run times, `compare_plot_sqlite.py`", "",
             "Check a new file with `python code/compare_plot_sqlite.py reference/QTD000112.sqlite new/QTD000112.sqlite`.", "",
             "Coverage bins in the reference are a random subset, so write all bins in the new file while validating.",
             "The reference includes known bugs of the R scripts (missing box plot statistics when batch files overlap).",
             "The ge box plots are empty by design.", "", "| method | dataset |", "|---|---|"]
    lines += [f"| {r['quant_method']} | {r['dataset_id']} |" for r in rows]
    (out / "README.md").write_text("\n".join(lines) + "\n")


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--out", type=Path, required=True, help="new folder to create")
    parser.add_argument("--methods", nargs="+", help="only these quant methods (default: all six)")
    parser.add_argument("--workers", type=int, default=8)
    args = parser.parse_args()

    rows = [r for tsv in INPUT_TSVS for r in csv.DictReader(open(tsv), delimiter="\t") if r["study_id"] == "QTS000013"]
    if args.methods:
        rows = [r for r in rows if r["quant_method"] in args.methods]
    out = args.out.resolve()
    common = out / "inputs/common"
    common.mkdir(parents=True)  # fails if the package exists, so nothing is overwritten
    (out / "reference").mkdir()
    (out / "code").mkdir()

    variants = sorted({variant for r in rows for _, variant in reference_keys(r)})
    print(f"{len(rows)} datasets, {len(variants)} plotted variants on chr22", flush=True)
    first = rows[0]
    shutil.copy(first["sample_meta"], common)
    shutil.copy(first["scaling_factors"], common)
    shutil.copy(ANNOT / "MANE_transcript_gene_map.txt", common)

    with ProcessPoolExecutor(args.workers) as pool:
        jobs = [pool.submit(package_method, r, out, variants) for r in rows]
        jobs += [pool.submit(copy_coverage, first, out), pool.submit(copy_vcf, first, out), pool.submit(copy_code, out)]
        jobs += [pool.submit(copy_gtf, name, source, out) for name, source in GTFS.items()]
        for job in jobs:
            job.result()

    for r in rows:
        write_signals(r, out)
    found = set(subprocess.run(["bcftools", "query", "-f", "%ID\n", common / "GEUVADIS.filtered.chr22.vcf.gz"],
                               check=True, capture_output=True, text=True).stdout.split())
    missing = set(variants) - found
    if missing:
        raise ValueError(f"{len(missing)} plotted variants are not in the VCF, e.g. {sorted(missing)[:3]}")
    write_readme(rows, out)
    size = sum(f.stat().st_size for f in out.rglob("*") if f.is_file())
    print(f"Done: {out} ({size / 1e9:.2f} GB)")


if __name__ == "__main__":
    main()
