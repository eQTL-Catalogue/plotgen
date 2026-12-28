#!/usr/bin/env python3
"""Whole-genome (by default autosomes only) GEUVADIS inputs in the layout of the chr22 package, to check plotgen-rs against the full output.

Run from the plotgen root (see sbatch_runs/make_full_geuvadis_inputs.sh):
    .venv/bin/python scripts/make_full_geuvadis_inputs.py --out data/geuvadis_full

File names are those of the chr22 package (also where they say chr22), because `plotgen --package` expects them.
Files that can be used as they are become symlinks. Original files are only read.
"""
import argparse
import csv
import re
import tarfile
from concurrent.futures import ProcessPoolExecutor
from pathlib import Path

import pandas as pd
import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.csv as pacsv
import pyarrow.parquet as pq

import make_chr22_package as chr22

CHRX_COVERAGE = Path("/gpfs/helios/projects/eQTLCatalogue/coverage_parquet/_rebuild/GEUVADIS/LCL_chrX.parquet")
BATCH_FILE = re.compile(r"/(QTD\d+)/all/[^/]*_chr_(\w+)_(\d+)_(\d+)\.parquet$")
VARIANTS = None


def chromosome_filter(chromosomes):
    names = ", ".join(f"'chr{c}'" for c in chromosomes)
    return f"substr(variant, 1, instr(variant, '_') - 1) IN ({names})"


def reference_keys(row, where):
    with chr22.sqlite3.connect(f"file:{chr22.reference_sqlite(row)}?mode=ro&immutable=1", uri=True) as con:
        return pd.DataFrame(con.execute(f"SELECT credible_set_id, variant FROM main WHERE {where}").fetchall(), columns=["cs_id", "variant"])


def join_coverage(paths, target):
    """The main coverage file has no chrX, so append it."""
    with pq.ParquetWriter(target, pq.read_schema(paths[0]), compression="snappy") as writer:
        for path in paths:
            source = pq.ParquetFile(path)
            for i in range(source.metadata.num_row_groups):
                writer.write_table(source.read_row_group(i).cast(writer.schema))


def convert_matrix(source, target):
    with chr22.gzip.open(source, "rt") as f:
        samples = next(f).rstrip("\n").split("\t")[1:]
    types = {"phenotype_id": pa.string(), **{s: pa.float64() for s in samples}}
    table = pacsv.read_csv(source, parse_options=pacsv.ParseOptions(delimiter="\t"),
                           convert_options=pacsv.ConvertOptions(column_types=types))
    pq.write_table(table, target)


def set_variants(variants):
    global VARIANTS
    VARIANTS = pa.array(variants)


def extract(tar_path, offset, size, target):
    """Write the rows of the plotted variants of one parquet file inside a tar. Row order is kept."""
    with open(tar_path, "rb") as tar:
        tar.seek(offset)
        source = pq.ParquetFile(pa.BufferReader(tar.read(size)))
    kept = []
    for i in range(source.metadata.num_row_groups):
        mask = pc.is_in(source.read_row_group(i, columns=["variant"])["variant"], value_set=VARIANTS)
        if pc.any(mask).as_py():
            kept.append(source.read_row_group(i).filter(mask))
    pq.write_table(pa.concat_tables(kept) if kept else source.schema_arrow.empty_table(), target)


def tar_members(tar_path, datasets, chromosomes):
    with tarfile.open(tar_path, "r:") as tar:
        found = [(m, BATCH_FILE.search(m.name)) for m in tar]
    return [(match[1], Path(m.name).name, m.offset_data, m.size) for m, match in found if match and match[1] in datasets and match[2] in chromosomes]


def write_signals(row, out, where):
    """signals.parquet = output of bin/prepare_batches.py, with the lead variants that the reference used."""
    folder = out / "inputs" / row["quant_method"]
    cs = pq.read_table(row["credible_sets_file"]).to_pandas()
    meta = pd.read_csv(row["pheno_meta"], sep="\t", comment="#", usecols=["phenotype_id", "strand", "gene_name", "group_id", "quant_id"])
    cs["cs_id"] = row["dataset_id"] + "_" + cs["cs_id"]
    keys = reference_keys(row, where)
    signals = cs.merge(keys, on=["cs_id", "variant"]).drop_duplicates(["cs_id", "variant"])
    signals = signals.merge(meta, left_on="molecular_trait_id", right_on="phenotype_id", how="left").drop(columns="phenotype_id")
    for column, method in (("nominal_cc_path", row["quant_method"]), ("nominal_exon_cc_path", "exon")):
        files = {}
        for path in sorted((out / "inputs" / method / "sumstats").glob("*.parquet")):
            _, chrom, start, end = BATCH_FILE.search(f"/{path.name.split('_')[0]}/all/{path.name}").groups()
            files.setdefault(chrom, []).append((int(start), int(end), str(path.relative_to(out))))
        signals[column] = [[p for start, end, p in files.get(str(c), []) if start <= position <= end]
                           for c, position in zip(signals["chromosome"], signals["position"])]
    signals.to_parquet(folder / "signals.parquet", index=False)
    no_file = int((signals["nominal_cc_path"].str.len() == 0).sum())
    print(f"{row['quant_method']}: {len(keys)} reference plots, {len(signals)} signals, {no_file} without a summary statistics file",
          flush=True)
    if len(keys) != len(signals):
        raise ValueError(f"{row['quant_method']}: {len(keys) - len(signals)} reference plots have no credible set row")


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--out", type=Path, required=True, help="new folder to create")
    parser.add_argument("--chromosomes", nargs="+", default=[str(c) for c in range(1, 23)], help="default: 1 to 22")
    parser.add_argument("--methods", nargs="+", help="only these quant methods (default: all six)")
    parser.add_argument("--workers", type=int, default=16)
    args = parser.parse_args()

    rows = [r for tsv in chr22.INPUT_TSVS for r in csv.DictReader(open(tsv), delimiter="\t") if r["study_id"] == "QTS000013"]
    datasets = {r["dataset_id"]: r["quant_method"] for r in rows
                if not args.methods or r["quant_method"] in args.methods or r["quant_method"] == "exon"}
    if args.methods:
        rows = [r for r in rows if r["quant_method"] in args.methods]
    where = chromosome_filter(args.chromosomes)
    out = args.out.resolve()
    common = out / "inputs/common"
    common.mkdir(parents=True)  # fails if the folder exists, so nothing is overwritten
    (out / "reference").mkdir()
    (out / "code").mkdir()
    first = rows[0]
    links = {"GEUVADIS.tsv": first["sample_meta"], "QTS000013.LCL.scaling_factors.tsv.gz": first["scaling_factors"],
             "GEUVADIS.filtered.chr22.vcf.gz": first["vcf_file"],
             "MANE_transcript_gene_map.txt": chr22.ANNOT / "MANE_transcript_gene_map.txt", **chr22.GTFS}
    for name, source in links.items():
        (common / name).symlink_to(source)
    (out / "code/compare_plot_sqlite.py").symlink_to(chr22.ROOT / "scripts/compare_plot_sqlite.py")
    if "X" not in args.chromosomes:
        (common / "LCL.chr22.parquet").symlink_to(first["coverage_path"])
    for method in datasets.values():  # exon statistics are used by every method
        (out / "inputs" / method / "sumstats").mkdir(parents=True)
    for r in rows:
        (out / "inputs" / r["quant_method"] / "phenotype_metadata.tsv.gz").symlink_to(r["pheno_meta"])

    variants = sorted(set().union(*(reference_keys(r, where)["variant"] for r in rows)))
    print(f"{len(rows)} datasets, {len(variants)} plotted variants", flush=True)
    with ProcessPoolExecutor(args.workers, initializer=set_variants, initargs=(variants,)) as pool:
        jobs = [pool.submit(chr22.copy_reference, r, out, where) for r in rows]
        if "X" in args.chromosomes:
            jobs.append(pool.submit(join_coverage, [first["coverage_path"], CHRX_COVERAGE], common / "LCL.chr22.parquet"))
        for r in rows:
            if r["quant_method"] != "ge":  # not read for ge, which has no box plots
                for column, name in (("usage_matrix_norm", "norm.parquet"), ("tpm_matrix", "tpm.parquet")):
                    jobs.append(pool.submit(convert_matrix, r[column], out / "inputs" / r["quant_method"] / name))
        for name in sorted({chr22.TARS.get(method, "GEUVADIS_other") for method in datasets.values()}):
            tar_path = chr22.ROOT / "data/sumstats_archives" / f"{name}.tar"
            for dataset, file, offset, size in tar_members(tar_path, datasets, args.chromosomes):
                jobs.append(pool.submit(extract, tar_path, offset, size, out / "inputs" / datasets[dataset] / "sumstats" / file))
        print(f"{len(jobs)} files to write", flush=True)
        for job in jobs:
            job.result()
    for r in rows:
        write_signals(r, out, where)
    print(f"Done: {out}")


if __name__ == "__main__":
    main()
