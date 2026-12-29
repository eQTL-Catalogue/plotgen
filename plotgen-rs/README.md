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

    docker build --platform linux/amd64 -t quay.io/kerimoff/plotgen-rs:v2 .
    docker push quay.io/kerimoff/plotgen-rs:v2

After a change in the code, use a new tag, also in `modules/plotgen_rs.nf`.

## Stored coverage bins

As in R, a random 20% of the plot positions are stored (`--plot-fraction`, default 0.2), and the
start and end of every exon with the positions 3 before and after them. Unlike in R, a plot gets
the same positions in every run. `y_limit` is the maximum over the stored bins, also as in R.

## Validation

`compare_plot_sqlite.py` finds no differences from R on chr22 except those from the bug fix below:
ge 11 of 315 plots, exon 7 of 228, tx 7 of 199, txrev 10 of 237, leafcutter 7 of 105, majiq 12 of 263.
Version v1, without the fix, matches R in all of them. The parquet column types and the table definitions are also the same.

The reference stores a random ~20% of the coverage bins, so the other bins can't be compared.
`validate.sh` writes all bins (`--plot-fraction 1`), so there the stored `y_limit` (the maximum over the stored bins) is higher
than the reference in 417 of 1,347 plots.

## R bug that is fixed here

The R scripts used only the first summary statistics file with matching rows. Batch files overlap and
each has only some traits of a gene, so traits in the other files were lost. All files are used now.
On chr22 this fills in:

- Box plots: p-value, beta, se and maf in 11 plots (exon 7, leafcutter 4).
- Exon table and the `GENE:` track: missing exons in 50 plots (ge 11, exon 7, tx 7, txrev 10,
  leafcutter 3, majiq 12). This also changes the region that is drawn.

## R behaviour copied on purpose

Seen in the chr22 data:

1. **Coverage intervals that end on the first base of the region are dropped** (`end >` instead of
   `end >=`). It slightly changes the first bin in 34 of 315 ge, 27 of 228 exon and 33 of 237 txrev
   plots (not counted for the others).
2. **ge box plots are always empty**, because the ge TPM input is a table of medians.
3. **Introns shorter than 50 bases still take 50 positions**, and only the first ones have bins.
4. **majiq highlights every intron of the cluster as "cds"**, not only the one of the signal.
5. **majiq expression values are rounded to about 7 digits**, because R turns the matrix into text.
6. **`exon_index` keeps counting** from the exon rows into the cds rows of the `GENE:` track.
7. **`y_limit` is declared INTEGER** but holds a real number.

Read from the code, but not triggered by the chr22 data, so not checked against a reference:

8. A majiq cluster with a retained intron stops the whole R script (a trailing comma in
   `data.frame()`). Here only that plot is skipped, with a message.
9. If a sample has no coverage rows in the region, the plot is skipped.
10. If exons lie on different strands or chromosomes, the plot is skipped.

Differs from R: when none of the listed summary statistics files exists, R stops or reuses the exon
table of the previous signal (tx, txrev, leafcutter). Here it counts as empty. This doesn't happen
in the package, where every listed file exists.
