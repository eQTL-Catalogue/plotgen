# Bug: missing beta, SE and p-value in boxplot data

Found 2026-12-22. Status: **fixed in plotgen-rs v2 (2026-12-29), existing plots
not repaired yet.** The current merged version
`/gpfs/helios/projects/eQTLCatalogue/coverage_plots/merged_versions/2026-12-19_15-49-00` is affected and is
deployed as it is.

## What the user sees

For some credible sets, the boxplot inspector in the browser shows dashes instead of beta, SE and p-value.
For example, [QTD000094_X:31261016:31266810:clu_202_+_L1](https://beta.elixir.ut.ee/eqtl/?credible_set=QTD000094_X:31261016:31266810:clu_202_%2B_L1)
has no values, while [QTD000089_X:32849820:33020139:clu_181_+_L1](https://beta.elixir.ut.ee/eqtl/?credible_set=QTD000089_X:32849820:33020139:clu_181_%2B_L1)
shows them. The genotypes and expression in the boxplot are correct. Only the summary statistics are missing.

## Cause

All 6 plot data generators in `bin/` have the same function `read_and_filter_parquet(file_list, variant_to_match, phenotype_id)`
(leafcutter: `bin/generate_leafcutter_plot_data.R` line 115; majiq: `bin/generate_plot_majiq_data.R` line 167;
also exon, ge, tx, txrev). It gets the nominal summary statistics for the boxplot panels:

1. `file_list` holds every nominal sumstats batch file whose position range contains the lead variant
   (`find_matching_files` in `prepare_batches.py`). Batch files overlap, so there are often 2 or more.
2. The function filters each file on `variant == lead variant & gene_id == gene`. It **returns the first file
   that has any matching row**.
3. A batch file holds only some phenotypes of a gene. If the first file has other clusters or junctions of the
   same gene but not the plotted ones, that file is returned anyway. The later `left_join` onto the panels then
   gives NA for beta, SE and p for every panel that isn't in it.

Example (QTD000094, Nextflow task `work/b2/5c14f51f3df6c04c41ef205244cb9c`): the files are
`..._chr_X_14669700_32146816.parquet` and `..._chr_X_30146816_48228833.parquet`. The first one has variant
chrX_31356581_CA_C with DMD (ENSG00000198947) clusters 198, 199 and 203, but not clu_202. clu_202 is only in the
second file (own junction 31261016:31266810: p 1.32021e-07, beta 0.378544, se 0.0696624). For QTD000089, clu_181
is in both of its files, so it came out right.

The bug is not specific to chrX. It has been in the original plot runs all along; only 580 of the affected
credible sets are on chrX.

Minor, same function: when a file does not exist, `next` skips the `i = i + 1` step, so the "last file" check can
miss. 

**Fix:** read all files in `file_list`, filter on the lead variant and the plotted phenotype ids (not only the
gene), bind and deduplicate, and stop silently only when no file has the rows.

## How many are affected

Full scan with `scripts/check_boxplot_stats.py` over all 853 plot files of the merged version
(`sbatch_runs/check_boxplot_stats.sh`, 38 min). Results:
[boxplot_stats_reports/2026-12-19_15-49-00_2026-12-22/](../boxplot_stats_reports/2026-12-19_15-49-00_2026-12-22/)
(`summary.txt`, `summary_by_dataset.tsv`, `flagged_credible_sets.tsv`).

The browser shows boxplots only for leafcutter, majiq, tx and txrev. Among those:

| Method | Credible sets | Own panel without stats | Other panels without stats in those plots |
|---|---|---|---|
| leafcutter (143 of 143 datasets hit) | 378,649 | 7,963 (2.1%) | 39,803 |
| majiq (only QTD001005, INTERVAL_RNA_WGS) | 1,094,481 | 190 (0.02%) | 403 |
| tx | 541,942 | 0 | 0 |
| txrev | 645,136 | 0 | 0 |

- In all 7,963 leafcutter cases **every** panel of the plot lacks stats: the returned file did not have the
  cluster at all.
- Worst leafcutter datasets: INTERVAL_RNA (5.4%) and INTERVAL_RNA_WGS (5.8%), Lepik_2017 (4.0%),
  BLUEPRINT (3.8%), TwinsUK (3.2%), Schmiedel_2018 (3.1%). Most others are 0.5-2.5%.
- The majiq cases are spread over the autosomes (none on chrX).

Not shown in the browser, so out of scope, but noted:

- exon: 8,733 credible sets with the own panel missing and 10,207 with only other exon panels missing (142 datasets).
- ge: GTEx_v10 tibial nerve QTD000286 has no stats in any of its 18,818 boxplots. It is the only GTEx ge dataset
  taken from the separate rerun `coverage_plots/GTEx_V10_nerve_tibial/` instead of `GTEx_V10_all_ge/`; the other
  48 GTEx ge datasets are fine. Non-GTEx ge boxplots are empty by design (472,746).

## Repair options tested

**Backfill from the release cc.parquet**
(`r8_run_folders/release/sumstats/<QTS>/<QTD>/<QTD>.cc.parquet`, read only, owned by a72094). Tested on 5 datasets
(leafcutter QTD000094 and QTD000089, tx QTD000003, txrev QTD000004, majiq QTD000951) with
`/gpfs/helios/home/kerimov/tmp/claude/plotgen-backfill-test/compare_backfill.py`:

- The own phenotype of every credible set is in cc.parquet. For the 37,776 own panels that do have stored values,
  cc.parquet gave identical beta, SE, p and MAF in every case (no duplicates, no differences).
- All 183 NA own panels of the two leafcutter datasets were found in cc.parquet.
- Other panels (sibling junctions) are mostly not in cc.parquet, because it holds only phenotypes with a credible
  set: 4-11% coverage, identical where present. The screenshot junction X:31261016:31323598 (a sibling) is not in
  cc.parquet.

So a cc.parquet backfill fixes the own panel exactly but leaves ~36K sibling panels without stats.

**Other options**

- Fix `read_and_filter_parquet` and re-plot only the affected credible sets (list in `flagged_credible_sets.tsv`,
  leafcutter and majiq rows). Gives every panel right. Needs a normal pipeline run.
- Backfill siblings from the full nominal sumstats. chrX extracts are in `data/sumstats_chrX/`; autosomes are only
  in the tars in `data/sumstats_archives/` and would need extraction.

Recommended for the next release: fix the function in all 6 generators so new runs are right, then re-plot the
affected leafcutter and majiq credible sets (or the whole datasets, if the release re-plots anyway). After the
fix, rerun `sbatch_runs/check_boxplot_stats.sh` on the new build; leafcutter and majiq `own_na` should be 0.
