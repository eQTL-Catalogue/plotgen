#!/usr/bin/env python3
"""Write pipeline-style QTS*.sqlite files for datasets that get no plots (microarray, aptamer, single-cell).

The browser shows these credible sets in the table only. For each selected dataset the SuSiE
credible sets (<susie-dir>/<study_id>/<dataset_id>/<dataset_id>.credible_sets.parquet) are
turned into credible_set_table rows shaped like the pipeline's (bin/prepare_batches.py and
bin/generate_credible_set_db.py):

  credible_set   <dataset_id>_<cs_id>
  gene_name      from the Ensembl 105 gene metadata by gene_id; gene_id when not found
  dataset_label  sample_group (build_browser_db.py replaces it from the metadata)
  plot_variant   NULL: no plot exists

Output: <out-dir>/<study_id>/<study_id>.sqlite plus <out-dir>/plotless_datasets.tsv.
Build them into the browser DB with build_browser_db.py --plotless-dirs <out-dir>.

Standalone tool: not part of the Nextflow pipeline.
"""

import argparse
import datetime
import os
import sqlite3
import sys
import urllib.request
from pathlib import Path

import duckdb

GENE_METADATA = ("/gpfs/space/projects/genomic_references/annotations/eQTLCatalogue/v1.0/phenotype_metadata/"
                 "gene_counts_Ensembl_105_phenotype_metadata.tsv.gz")
# Default selection: every dataset of these quant methods / study types
QUANT_METHODS = ("microarray", "aptamer")
STUDY_TYPES = ("single-cell",)

COLUMNS = (
    ("study_id", "TEXT"), ("study_label", "TEXT"), ("dataset_id", "TEXT"), ("molecular_trait_id", "TEXT"),
    ("gene_id", "TEXT"), ("gene_name", "TEXT"), ("variant", "TEXT"), ("rsid", "TEXT"),
    ("quantification_method", "TEXT"), ("credible_set", "TEXT"), ("credible_set_size", "INTEGER"),
    ("pip", "FLOAT"), ("pvalue", "FLOAT"), ("beta", "FLOAT"), ("se", "FLOAT"), ("dataset_label", "TEXT"),
    ("plot_variant", "TEXT"),
)


def log(message):
    print(f"[{datetime.datetime.now():%H:%M:%S}] {message}", file=sys.stderr, flush=True)


def sql_str(value):
    return "'" + str(value).replace("'", "''") + "'"


def parse_args(argv=None):
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--susie-dir", required=True, help="e.g. /gpfs/helios/projects/eQTLCatalogue/r8_run_folders/release/susie")
    parser.add_argument("--dataset-metadata", required=True, help="dataset_metadata_r8.tsv (local path or URL)")
    parser.add_argument("--out-dir", required=True)
    parser.add_argument("--gene-metadata", default=GENE_METADATA, help=f"gene_id -> gene_name table (default {GENE_METADATA})")
    parser.add_argument("--study-ids", nargs="+", help="Only these studies (still limited to the default selection).")
    parser.add_argument("--overwrite", action="store_true", help="Replace existing study sqlites.")
    parser.add_argument("--threads", type=int)
    return parser.parse_args(argv)


def select_datasets(con, metadata_path, study_ids):
    rows = con.execute(
        f"""
        SELECT study_id, dataset_id, study_label, sample_group, quant_method, study_type
        FROM read_csv(?, delim = '\t', header = true, all_varchar = true)
        WHERE quant_method IN ({", ".join(map(sql_str, QUANT_METHODS))})
           OR study_type IN ({", ".join(map(sql_str, STUDY_TYPES))})
        ORDER BY study_id, dataset_id;
        """,
        [metadata_path],
    ).fetchall()
    datasets = [dict(zip(("study_id", "dataset_id", "study_label", "sample_group", "quant_method", "study_type"), r))
                for r in rows]
    if study_ids:
        unknown = sorted(set(study_ids) - {d["study_id"] for d in datasets})
        if unknown:
            sys.exit(f"ERROR: studies not in the selection: {unknown}")
        datasets = [d for d in datasets if d["study_id"] in study_ids]
    ids = [d["dataset_id"] for d in datasets]
    if len(ids) != len(set(ids)):
        sys.exit("ERROR: duplicate dataset_id in metadata")
    return datasets


def write_study(con, susie_dir, study_id, datasets, out_path):
    selects = []
    for d in datasets:
        parquet = susie_dir / study_id / d["dataset_id"] / f"{d['dataset_id']}.credible_sets.parquet"
        if not parquet.is_file():
            sys.exit(f"ERROR: missing {parquet}")
        selects.append(f"""
            SELECT {sql_str(study_id)} AS study_id, {sql_str(d['study_label'])} AS study_label,
                   {sql_str(d['dataset_id'])} AS dataset_id, cs.molecular_trait_id, cs.gene_id,
                   coalesce(nullif(genes.gene_name, ''), cs.gene_id) AS gene_name, cs.variant, cs.rsid,
                   {sql_str(d['quant_method'])} AS quantification_method,
                   {sql_str(d['dataset_id'] + '_')} || cs.cs_id AS credible_set, cs.cs_size AS credible_set_size,
                   cs.pip, cs.pvalue, cs.beta, cs.se, {sql_str(d['sample_group'])} AS dataset_label,
                   NULL::VARCHAR AS plot_variant
            FROM read_parquet({sql_str(parquet)}) AS cs LEFT JOIN genes USING (gene_id)
        """)
    con.execute("CREATE OR REPLACE TABLE study_rows AS " + " UNION ALL ".join(selects) + ";")

    # Checks against the source parquets
    stats = {}
    for d in datasets:
        parquet = susie_dir / study_id / d["dataset_id"] / f"{d['dataset_id']}.credible_sets.parquet"
        n_source, n_cs_source = con.execute(
            f"SELECT count(*), count(DISTINCT cs_id) FROM read_parquet({sql_str(parquet)});").fetchone()
        n_rows, n_cs, n_named = con.execute(
            "SELECT count(*), count(DISTINCT credible_set), count(*) FILTER (WHERE gene_name <> gene_id) "
            "FROM study_rows WHERE dataset_id = ?;", [d["dataset_id"]]).fetchone()
        if (n_rows, n_cs) != (n_source, n_cs_source):
            sys.exit(f"ERROR: {d['dataset_id']}: {n_rows} rows / {n_cs} credible sets written, "
                     f"source has {n_source} / {n_cs_source}")
        stats[d["dataset_id"]] = (n_rows, n_cs, n_named)
    nulls = con.execute(
        "SELECT count(*) FROM study_rows WHERE molecular_trait_id IS NULL OR gene_id IS NULL OR variant IS NULL "
        "OR credible_set IS NULL OR pip IS NULL;").fetchone()[0]
    if nulls:
        sys.exit(f"ERROR: {study_id}: {nulls} rows with NULL trait/gene_id/variant/credible_set/pip")

    tmp_path = out_path.with_suffix(".sqlite.tmp")
    tmp_path.unlink(missing_ok=True)
    conn = sqlite3.connect(tmp_path)
    conn.execute("CREATE TABLE credible_set_table (id INTEGER PRIMARY KEY NOT NULL, "
                 + ", ".join(f"{name} {dtype}" for name, dtype in COLUMNS) + ");")
    conn.commit()
    conn.close()
    names = ", ".join(name for name, _ in COLUMNS)
    con.execute(f"ATTACH {sql_str(tmp_path)} AS out_db (TYPE SQLITE);")
    con.execute(f"INSERT INTO out_db.credible_set_table (id, {names}) "
                f"SELECT row_number() OVER (ORDER BY dataset_id, credible_set, variant, rsid), {names} FROM study_rows;")
    con.execute("DETACH out_db;")
    conn = sqlite3.connect(tmp_path)
    conn.execute("CREATE INDEX idx_dataset_id ON credible_set_table(dataset_id);")
    conn.commit()
    n_written = conn.execute("SELECT count(*) FROM credible_set_table;").fetchone()[0]
    conn.close()
    if n_written != sum(s[0] for s in stats.values()):
        sys.exit(f"ERROR: {out_path}: wrote {n_written} rows, expected {sum(s[0] for s in stats.values())}")
    os.replace(tmp_path, out_path)
    con.execute("DROP TABLE study_rows;")
    return stats


def main(argv=None):
    args = parse_args(argv)
    susie_dir = Path(args.susie_dir)
    out_dir = Path(args.out_dir)
    out_dir.mkdir(parents=True, exist_ok=True)

    metadata_path = args.dataset_metadata
    if metadata_path.startswith(("http://", "https://")):
        local = out_dir / "dataset_metadata.tsv"
        urllib.request.urlretrieve(metadata_path, local)
        metadata_path = str(local)

    con = duckdb.connect()
    if args.threads:
        con.execute(f"SET threads = {int(args.threads)};")
    con.execute("LOAD sqlite;")
    con.execute(f"""CREATE TABLE genes AS SELECT DISTINCT gene_id, gene_name
                    FROM read_csv({sql_str(args.gene_metadata)}, delim = '\t', header = true, all_varchar = true);""")
    if con.execute("SELECT count(*) - count(DISTINCT gene_id) FROM genes;").fetchone()[0]:
        sys.exit("ERROR: gene metadata has several names for one gene_id")

    datasets = select_datasets(con, metadata_path, args.study_ids)
    studies = sorted({d["study_id"] for d in datasets})
    log(f"{len(datasets)} datasets in {len(studies)} studies")

    summary = ["dataset_id\tstudy_id\tstudy_label\tquant_method\tstudy_type\trows\tcredible_sets\trows_with_gene_name\tsqlite"]
    for number, study_id in enumerate(studies, start=1):
        study_datasets = [d for d in datasets if d["study_id"] == study_id]
        out_path = out_dir / study_id / f"{study_id}.sqlite"
        if out_path.exists() and not args.overwrite:
            sys.exit(f"ERROR: {out_path} exists (use --overwrite)")
        out_path.parent.mkdir(exist_ok=True)
        log(f"{number}/{len(studies)} {study_id} {study_datasets[0]['study_label']}: {len(study_datasets)} datasets")
        stats = write_study(con, susie_dir, study_id, study_datasets, out_path)
        for d in study_datasets:
            n_rows, n_cs, n_named = stats[d["dataset_id"]]
            if n_rows == 0:
                log(f"  NOTE: {d['dataset_id']} has no credible sets")
            summary.append("\t".join(str(v) for v in (
                d["dataset_id"], study_id, d["study_label"], d["quant_method"], d["study_type"],
                n_rows, n_cs, n_named, out_path)))
    (out_dir / "plotless_datasets.tsv").write_text("\n".join(summary) + "\n", encoding="utf-8")
    log(f"Done: {out_dir}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
