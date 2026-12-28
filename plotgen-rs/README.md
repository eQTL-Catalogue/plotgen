# plotgen

Writes the coverage plot data of one dataset to `<dataset_id>.sqlite`. It replaces
`generate_*_data.R`, the wiggleplotr functions they call, and `generate_datasets_sqlites.py`.

## Use

    cargo build --release        # cargo is in ~/.cargo/bin
    ./validate.sh                # all six methods against ~/chr22_package
    ./target/release/plotgen --help

With `--package <folder>` every input path defaults to the layout of `chr22_package`. For other
data, give the paths with the options, which have the same names as in the R scripts.

## Container

    docker build --platform linux/amd64 -t quay.io/kerimoff/plotgen-rs:v1 .
    docker push quay.io/kerimoff/plotgen-rs:v1

After a change in the code, use a new tag, also in `modules/plotgen_rs.nf`.

## Stored coverage bins

As in R, a random 20% of the plot positions are stored (`--plot-fraction`, default 0.2), and the
start and end of every exon with the positions 3 before and after them. Unlike in R, a plot gets
the same positions in every run. `y_limit` is the maximum over the stored bins, also as in R.

## Validation

`compare_plot_sqlite.py` finds no differences on chr22: ge 315, exon 228, tx 199, txrev 237,
leafcutter 105, majiq 263 plots. The parquet column types and the table definitions are also the same.

The reference stores a random ~20% of the coverage bins, so the other bins can't be compared.
`validate.sh` writes all bins (`--plot-fraction 1`), so there the stored `y_limit` (the maximum over the stored bins) is higher
than the reference in 417 of 1,347 plots.

## R behaviour copied on purpose

Seen in the chr22 data:

1. **Only the first summary statistics file with matching rows is used.** When batch files overlap,
   traits in the later files are lost.
   - Box plots: missing p-value, beta, se and maf in 21 plots (exon 7, leafcutter 14).
   - Exon table and the `GENE:` track: missing exons in 50 plots (ge 11, exon 7, tx 7, txrev 10,
     leafcutter 3, majiq 12). This also changes the region that is drawn.
2. **Coverage intervals that end on the first base of the region are dropped** (`end >` instead of
   `end >=`). It slightly changes the first bin in 34 of 315 ge, 27 of 228 exon and 33 of 237 txrev
   plots (not counted for the others).
3. **ge box plots are always empty**, because the ge TPM input is a table of medians.
4. **Introns shorter than 50 bases still take 50 positions**, and only the first ones have bins.
5. **majiq highlights every intron of the cluster as "cds"**, not only the one of the signal.
6. **majiq expression values are rounded to about 7 digits**, because R turns the matrix into text.
7. **`exon_index` keeps counting** from the exon rows into the cds rows of the `GENE:` track.
8. **`y_limit` is declared INTEGER** but holds a real number.

Read from the code, but not triggered by the chr22 data, so not checked against a reference:

9. A majiq cluster with a retained intron stops the whole R script (a trailing comma in
   `data.frame()`). Here only that plot is skipped, with a message.
10. If a sample has no coverage rows in the region, the plot is skipped.
11. If exons lie on different strands or chromosomes, the plot is skipped.

Differs from R: when none of the listed summary statistics files exists, R stops or reuses the exon
table of the previous signal (tx, txrev, leafcutter). Here it counts as empty. This doesn't happen
in the package, where every listed file exists.
