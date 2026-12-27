#!/usr/bin/env python3
"""Compare a new plot sqlite with a reference one. Needs pandas and pyarrow.

    python compare_plot_sqlite.py REFERENCE.sqlite NEW.sqlite

Every coverage bin stored in the reference must be in the new file with the same value. The new file may have more bins.
All other tables must have the same rows; numbers are compared with a relative tolerance.
"""
import argparse
import io
import sqlite3
import sys
from collections import Counter

import numpy as np
import pandas as pd
import pyarrow.parquet as pq

BLOBS = {"tx_structure": "tx_structure_serialized", "coverage": "coverage_serialized",
         "exon_sumstats": "nom_exon_cc_serialized", "boxplot": "box_plot_df_serialized"}
SCALARS = ["dataset_id", "molecular_trait_id", "gene_id", "gene_name", "x_limit"]


def read_blob(blob):
    return None if blob is None else pq.read_table(io.BytesIO(blob)).to_pandas()


def same_values(a, b, rtol, atol=1e-12):
    if pd.api.types.is_numeric_dtype(a) and pd.api.types.is_numeric_dtype(b):
        return np.allclose(a.to_numpy(float), b.to_numpy(float), rtol=rtol, atol=atol, equal_nan=True)
    a, b = a.astype(object), b.astype(object)
    return bool(((a == b) | (a.isna() & b.isna())).all())


def compare_table(name, ref, new, rtol):
    """Return None if the tables match, otherwise a short description of the first difference."""
    if ref is None or new is None:
        return None if ref is None and new is None else "missing in one file"
    if set(ref.columns) != set(new.columns):
        return f"columns differ: {sorted(set(ref.columns) ^ set(new.columns))}"
    if name == "coverage":
        absent = ~ref["bins"].isin(new["bins"])
        if absent.any():
            return f"{absent.sum()} of {len(ref)} reference bins are missing"
        new = new.set_index("bins").loc[ref["bins"]].reset_index()
    elif name == "boxplot":  # ties in norm_exp have no fixed order
        keys = ["molecular_trait_id", "genotype_text", "norm_exp", "tpm_exp"]
        ref, new = (t.sort_values(keys).reset_index(drop=True) for t in (ref, new))
    if len(ref) != len(new):
        return f"{len(ref)} rows in reference, {len(new)} in new"
    # The majiq R script stored norm_exp with about 7 digits
    bad = [c for c in ref.columns if not same_values(ref[c], new[c], rtol, 1e-6 if c == "norm_exp" else 1e-12)]
    return f"values differ in: {', '.join(bad)}" if bad else None


def y_limit(coverage, bins):
    values = coverage[coverage["bins"].isin(bins)].drop(columns="bins").to_numpy(float)
    return np.nanmax(values)


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("reference")
    parser.add_argument("new")
    parser.add_argument("--rtol", type=float, default=1e-9, help="relative tolerance (default 1e-9)")
    parser.add_argument("--show", type=int, default=20, help="number of differences to print (default 20)")
    args = parser.parse_args()

    ref_db, new_db = (sqlite3.connect(f"file:{f}?mode=ro", uri=True) for f in (args.reference, args.new))
    for db in (ref_db, new_db):
        db.row_factory = sqlite3.Row
    counts, problems = Counter(), []
    ref_keys = set()
    for ref in ref_db.execute("SELECT * FROM main"):
        key = (ref["credible_set_id"], ref["variant"])
        ref_keys.add(key)
        new = new_db.execute("SELECT * FROM main WHERE credible_set_id = ? AND variant = ?", key).fetchone()
        if new is None:
            counts["plot missing in new file"] += 1
            problems.append((*key, "plot missing in new file"))
            continue
        found = [(c, f"{ref[c]!r} vs {new[c]!r}") for c in SCALARS if ref[c] != new[c]]
        tables = {name: (read_blob(ref[column]), read_blob(new[column])) for name, column in BLOBS.items()}
        for name, (a, b) in tables.items():
            difference = compare_table(name, a, b, args.rtol)
            if difference:
                found.append((name, difference))
        # The stored y_limit is the maximum over the stored bins, so recompute it on the reference bins
        if not any(name == "coverage" for name, _ in found):
            limit = y_limit(tables["coverage"][1], tables["coverage"][0]["bins"])
            if not np.isclose(ref["y_limit"], limit, rtol=args.rtol):
                found.append(("y_limit", f"{ref['y_limit']} vs {limit}"))
        counts["plots that match" if not found else "plots that differ"] += 1
        for name, difference in found:
            counts[f"  differs: {name}"] += 1
            problems.append((*key, f"{name}: {difference}"))
    extra = {tuple(r) for r in new_db.execute("SELECT credible_set_id, variant FROM main")} - ref_keys
    if extra:
        counts["extra plots in new file"] = len(extra)

    for problem in problems[:args.show]:
        print(*problem, sep="\t")
    print(f"\n{len(ref_keys)} reference plots")
    for name, n in counts.items():
        print(f"{name}: {n}")
    sys.exit(1 if problems or extra else 0)


if __name__ == "__main__":
    main()
