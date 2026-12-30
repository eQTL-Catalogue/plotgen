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

    docker build --platform linux/amd64 -t quay.io/kerimoff/plotgen-rs:v3 .
    docker push quay.io/kerimoff/plotgen-rs:v3

After a change in the code, use a new tag, also in `modules/plotgen_rs.nf`.

## Stored coverage bins

As in R, a random 20% of the plot positions are stored (`--plot-fraction`, default 0.2), and the
start and end of every exon with the positions 3 before and after them. Unlike in R, a plot gets
the same positions in every run. `y_limit` is the maximum over the stored bins, also as in R.

## Missing data

The program stops with an error that names the first few cases when
- a sample that passed QC is not in the VCF, the scaling factors or (all methods except ge) the
  expression matrices
- a listed summary statistics file doesn't exist
- the plots and the skipped credible sets don't add up to all credible sets.

Problems of single plots don't stop it. They are listed in `<dataset_id>.skipped.tsv`, next to the
sqlite, one row per problem. The file is always written; with only the header there were no problems.
- `skipped`, no plot: the variant is not in the VCF, the trait is not in the phenotype metadata, there are
  no exons to plot, the exons are on different chromosomes or strands, a sample has no coverage rows in
  the region, a majiq cluster has a retained intron or no expression values.
- `incomplete`, a plot with missing parts: no exon summary statistics for the gene, a transcript that is
  not in the annotation file, a trait that is not highlighted, no box plot or no summary statistics for
  the trait, samples without a genotype for the variant.

## Validation

`compare_plot_sqlite.py` finds no differences from R on chr22 except those from the changes below.
Version v1, without the changes, matches R in all of them. The parquet column types and the table definitions are also the same.

The reference stores a random ~20% of the coverage bins, so the other bins can't be compared.
`validate.sh` writes all bins (`--plot-fraction 1`), so there the stored `y_limit` (the maximum over the stored bins) is higher
than the reference in 417 of 1,347 plots.

## Changed from R

**Summary statistics.** The R scripts used only the first summary statistics file with matching rows. Batch files overlap and
each has only some traits of a gene, so traits in the other files were lost. All files are used now.
On chr22 this fills in:

- Box plots: p-value, beta, se and maf in 11 plots (exon 7, leafcutter 4).
- Exon table and the `GENE:` track: missing exons in 50 plots (ge 11, exon 7, tx 7, txrev 10,
  leafcutter 3, majiq 12). This also changes the region that is drawn.

**First coverage bin.** R dropped the coverage intervals that end on the first base of the region, so
the first bin was too low in 183 of the 1,347 chr22 plots (ge 34, exon 27, tx 28, txrev 33,
leafcutter 20, majiq 41). No other bin and no `y_limit` changes.

**majiq highlight.** R highlighted ("cds") every intron of the cluster. Only the intron of the signal is
highlighted now, as for leafcutter. This changes all majiq plots.

## R behaviour copied on purpose

Seen in the chr22 data:

1. **ge box plots are always empty**, on purpose: they are not shown in the browser. (R did fill them for
   GTEx, the only study whose ge TPM input has a value per sample instead of a median.)
2. **Introns shorter than 50 bases still take 50 positions**, and only the first ones have bins.
3. **majiq expression values are rounded to about 7 digits**, because R turns the matrix into text.
4. **`exon_index` keeps counting** from the exon rows into the cds rows of the `GENE:` track.
5. **`y_limit` is declared INTEGER** but holds a real number.
