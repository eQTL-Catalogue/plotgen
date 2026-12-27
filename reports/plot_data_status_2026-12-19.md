# eQTL Catalogue browser plot data: status on 2026-12-19

This note describes the data behind the eQTL Catalogue browser's credible set pages and their
plots: what is in the version prepared for production, how it was checked, and what is still wrong
or missing. A per-dataset table goes with it:
[plot_data_datasets_2026-12-19.tsv](plot_data_datasets_2026-12-19.tsv).

## What the data is

The browser reads one merged version, a folder with:

- `data.sqlite`: one row per credible set variant, for every dataset in the browser (110,158,169
  rows). It holds the credible sets, their Open Targets ids and, for each credible set, the
  `plot_variant` whose plot the browser shows.
- `plot_data/<dataset_id>.sqlite`: one file per dataset with plots (853 files, ~305 GB). For each
  credible set it holds the coverage tracks, the per-genotype boxplots and the exon-level panel.

The version prepared for production is
[merged_versions/2026-12-19_15-49-00](/gpfs/helios/projects/eQTLCatalogue/coverage_plots/merged_versions/2026-12-19_15-49-00).
It is built by `scripts/build_browser_db.py` from the per-study pipeline outputs under
`/gpfs/helios/projects/eQTLCatalogue/coverage_plots/`.

## State in numbers

| | Datasets | Credible sets |
|---|---:|---:|
| In the eQTL Catalogue metadata (r8 + upcoming) | 1,366 | |
| In the browser | 1,178 | 4,566,833 |
| … with plots | 853 | 4,282,461 |
| … without plots by design (microarray, aptamer, single-cell) | 325 | 284,372 |
| Not in the browser (see below) | 188 | |

Of the 4,282,461 credible sets in datasets with plots, 4,282,051 have a plot. The other 410 have
no plot and are marked as having none (see problem 1).

## What was done recently

- **chrX plots.** The earlier plot runs left out chromosome X. All 9,398 missing chrX credible sets
  (all studies, including MacroMap, GTEx_v10 and INTERVAL_RNA_WGS) were plotted and added to the
  plot files. Every chrX credible set in the browser now has a plot.
- **Datasets without plots.** 325 microarray, aptamer and single-cell datasets are now in the
  browser with their credible sets but without plots, as intended for those data types.
- **Open Targets links.** The credible set ids now come from Open Targets release 26.12 itself.
  Earlier the ids were computed with a formula that stopped matching after Open Targets changed
  its ids.
- **Credible sets without a plot.** Credible sets that have no plot are now marked as such in
  `data.sqlite` (`plot_variant` empty). The browser treats them like credible sets of a dataset
  without plots, so it no longer waits for a plot that does not exist.

## How it was checked

- **Every plot is there.** For each of the 4,282,051 credible sets with a `plot_variant`, the
  dataset's plot file was opened and the plot row read (`scripts/find_missing_plots.py`). Results:
  0 missing plot files, 0 missing plot rows, 0 empty coverage tracks, 0 empty boxplots, no errors.
  The only flag left is the missing exon panel (problem 2).
- **The build validated itself.** Row counts match the inputs. Every dataset id is in the
  metadata. The 410 listed credible sets without a plot were all found and marked (410 of 410).
  All 853 plot files are present.
- **The chrX additions changed nothing else.** Each merge was checked against the plot file
  before it: all existing rows identical, the new rows present, database integrity check passed.
- **Earlier versions** of the same build were checked column by column against the version before
  them: only the intended columns changed.

## Known problems and limitations

Ordered by how much a user of the browser would notice them.

1. **410 credible sets have no plot** (0.01% of plotted credible sets). They are shown without a
   plot, as if their dataset had none.
   - INTERVAL_RNA ge (QTD001000): 167, and INTERVAL_RNA_WGS ge (QTD001003): 154. Spread over all
     autosomes. The cause has not been looked into. A fix needs a new plot run for these credible
     sets.
   - GTEx_v10 majiq (89, over 37 datasets): the splice junctions seem to be missing from the majiq
     phenotype metadata (confirmed for the 9 on chrX, likely for the rest).

2. **The exon-level panel is missing for 772,006 credible sets** (18% of plotted credible sets).
   This affects every study and every quantification method except exon. The rest of the plot
   (coverage and boxplots) is there. The cause has not been investigated per dataset, and earlier
   releases had the same gap. Per-dataset counts are in the table
   (`credible_sets_without_exon_panel`).

3. **About 7.8% of credible sets have no Open Targets link** (358,306 of 4,566,833). The main
   reasons, from an analysis on 2026-12-10 (shares of all credible sets):
   - The lead variant has p ≥ 0.001; Open Targets does not carry these credible sets (3.9%).
   - The credible set is in the MHC region (chr6 ~25–35 Mb), which Open Targets leaves out (2.5%).
   - Unexplained (0.8%, ~36,000).
   - INTERVAL majiq (QTD001002, QTD001005): Open Targets has a different run of these datasets
     (0.3%).
   - Perez-Alcantara_2026 is not in Open Targets yet (0.3%).

   In addition, 14 credible sets match more than one Open Targets credible set. About 9,400 match an
   Open Targets credible set whose lead variant is not our top variant.

4. **18 credible set variants are stored twice with different values** (72 rows in
   `data.sqlite`). Both copies come from the pipeline output. The build reports them but does not
   pick one. Which datasets they are in has not been looked up yet.

5. **Datasets not in the browser** (188):
   - 156 upcoming datasets that are not released yet: PsychAD, Finngen_Multiome, TenK10K,
     SingleBrain, AIDA, AIDA_reannotated, AdipoExpress.
   - 20 small single-cell datasets (42–78 samples) with no credible sets in the r8 SuSiE results,
     so there is nothing to show.
   - 12 datasets of CommonMind (5) and Kim-Hellmuth_2017 (7). They were not re-processed for r8.

## Things to know before copying or rebuilding

- **INTERVAL_RNA_WGS plots come from a separate copy.** The original files belong to another user
  and were not changed. A copy with the chrX additions was made in
  `coverage_plots/INTERVAL_RNA_WGS_chrX_merged/`. The build uses the copy and excludes the original
  folder. Any rebuild must keep that exclusion, or the chrX plots for QTD001005 are lost.
- **Metadata changed on GitHub after the 2026-11-30 release.** Perez-Alcantara_2026 was added, and
  sample sizes changed for GTEx_v10 majiq and INTERVAL_RNA_WGS. The build takes labels from the
  current metadata. It does not use the sample sizes.
- **No full database integrity check has been run on this exact `data.sqlite`.** An integrity check
  passed on the previous version, and this one was built by the same code from the same inputs plus
  the INTERVAL change. A `PRAGMA quick_check` is worth running once before the copy (it takes a
  while on a ~70 GB file).
