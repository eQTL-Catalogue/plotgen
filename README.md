# eQTL-Catalogue/qtlmap output plot data generator workflow

The workflow builds upon [ Nurlan Kerimov's previous coverage plot workflow](https://github.com/kerimoff/coverage_plot) and incorporates the logic from Uku Raudvere's eqtl_plot_parsing workflow.


## Running the pipeline
```bash
nextflow run main.nf -profile tartu_hpc -resume\
  --studyFile ../GEUVADIS_studyfile.tsv\
  --outdir ../GEUVADIS_output
```
studyFile has to contain columns: 
* dataset_id (unique)
* study_id
* quant_method - ge/exon/tx/txrev/leafcutter
* qtl_group	-  qtl_group in the study
* study_name
* credible_sets_file	- File to the credible_sets.parquet file from the qtlmap workflow (./susie/*credible_sets.parquet)
* sample_meta	- Sample metadata file. Tab separated file
* vcf_file	
* bigwig_path	- Path to the bigwig files
* usage_matrix_norm	- Path to the normalised usage matrix
* tpm_matrix - Path to the TPM matrix
* exon_summ_stats_files	- Path to either (a) a text manifest with one parquet file path per line (no header), or (b) a directory containing exon nominal summary statistics parquet files (`*.parquet`, non-recursive).
* all_summ_stats_files	- Path to either (a) a text manifest with one parquet file path per line (no header), or (b) a directory containing gene nominal summary statistics parquet files (`*.parquet`, non-recursive).
* pheno_meta - Phenotype metadata file. Tab separated file
* scaling_factors - Path to the scaling_factors file


In nextflow.config file: 
* vcf_sample_names_correction — default: false.
Set to true to modify sample names in VCF files.
* vcf_samples_old_string_part — default: "".
The substring to replace in VCF sample names.
* vcf_samples_new_string_part — default: "".
The replacement string for correcting VCF sample names.


* plot_fraction — default: 0.2.
Share of the coverage positions to store in each plot, besides the exon edges. 1 stores all.

The plots are made by the Rust program in `plotgen-rs/` (one job per dataset, container `quay.io/kerimoff/plotgen-rs`), see `plotgen-rs/README.md`. The R scripts in `bin/` and the `recap_plot_*` workflows other than `recap_plot_wf.nf` are the previous version and are no longer called.


## Building the browser `data.sqlite` from existing outputs

`scripts/build_browser_db.py` is a standalone tool (not part of the Nextflow pipeline). It merges the `QTS*.sqlite` files into one `data.sqlite` that the eQTL browser can use directly, so the enrichment steps in the browser's `DATA_PIPELINE.md` are not needed. It needs Python 3.9+ and `duckdb` (with the `sqlite` extension).

For the full build, submit `sbatch_runs/build_browser_db.sh` from the plotgen directory. It reads every `QTS*.sqlite` under `coverage_plots` and writes to `coverage_plots/merged_versions/<date_time>/`. To run it by hand:

```bash
B=https://raw.githubusercontent.com/eQTL-Catalogue/eQTL-Catalogue-resources/master/data_tables
python3 scripts/build_browser_db.py \
  --input-dirs /gpfs/helios/projects/eQTLCatalogue/coverage_plots \
  --dataset-metadata $B/dataset_metadata_r8.tsv $B/dataset_metadata_upcoming.tsv \
  --output-root /gpfs/helios/projects/eQTLCatalogue/coverage_plots/merged_versions \
  --threads 8 --memory-limit 48GB
```

How it works:

1. **Choosing the source file.** Each `dataset_id` is taken from the newest `QTS*.sqlite` that contains it, judged by file modification time. Older copies are listed in the report and in `manifest.tsv`. A warning is printed if the newest copy has fewer rows than an older one.
2. **Per-dataset Parquet cache.** Each chosen dataset is written, with the new columns added, to `<output-root>/parquet_cache/datasets/<dataset_id>.parquet`. The next build reuses that file unless the source sqlite, the dataset's metadata row or `CACHE_FORMAT_VERSION` has changed. The script also caches its scan of each sqlite in `parquet_cache/inventory.json`.
3. **Assembly.** All cached datasets are written into `<output-root>/<run-name>/` (default run name: date and time, e.g. `2026-10-05_14-30-00`).
4. **Plot files.** Each dataset's plot sqlite (`<dataset_id>.sqlite`) is placed in `plot_data/`. It is taken from the same run directory as the chosen `QTS*.sqlite`, so the plots match the credible-set rows. By default the files are hard links:
   * no extra disk space is used (the plot files total ~280 GB);
   * a copy of the build directory gets real files;
   * the build keeps its version of a file even if that run is later re-published.

   Use `--plot-files symlink`, `copy` or `none` to change this. Datasets without a plot file are left out of the build and listed in the report.

The finished build directory is everything the browser host needs:

```
<run-name>/
  data.sqlite          credible_set_table, mounted by the browser
  plot_data/           <dataset_id>.sqlite plot files
  report.txt           row counts, files chosen for duplicated datasets, label changes, warnings, example Open Targets links
  manifest.tsv         source sqlite and plot file used for each dataset
  metadata/            copies of the metadata files used
```

Copy the build with e.g. `rsync -a <run-name>/ host:/data/`; add `-L` if it was built with `--plot-files symlink`. While the build runs, files are written to `<run-name>.partial/`, which is renamed when the build succeeds. A failed build leaves that directory behind for inspection.

Because of the hard links, the disk space of a plot file is freed only once the original and every build that links to it are deleted.

Options and checks:

* `--input-dirs` searches each directory for `QTS*.sqlite` files, including subdirectories. `--input-list` takes a file with one path per line. The two can be combined.
* `--exclude PATTERN...` skips input files whose full path matches a shell pattern (e.g. `--exclude "*/INTERVAL*"`).
* `--dataset-metadata` takes one or more metadata TSVs (paths or URLs). Every `dataset_id` must be found in one of them; use `--drop-missing-datasets` to skip the rest. If the same dataset appears in several files, its labels must agree.
* Exact duplicate rows inside a file are written once.
* The build fails if any key column is NULL, or if a credible set has more than one `plot_variant` or `studyLocusId`.
* `--plotless-dirs DIR...` adds datasets that have credible sets but no plots (microarray, aptamer, single-cell; made with `scripts/make_plotless_qts.py`). Their `plot_variant` is NULL and they get no plot file.
* `--no-plot-list TSV` (columns `dataset_id`, `credible_set`) sets `plot_variant` to NULL for credible sets that have no row in their plot file, so the browser shows them like plotless ones. Make the list from a `scripts/find_missing_plots.py` report; the build fails if the number of updated rows is not the expected one.
* `--ot-credible-sets PARQUET` takes `studyLocusId` and `OTAR_studyId` from an Open Targets `credible_set` release (e.g. 26.12) instead of computing them. Credible sets without a match get NULL.
* `--boxplot-noise` (needs `--plot-files copy`) runs `scripts/add_boxplot_noise.py` on the copied plot files before the build is finished, so the released boxplots cannot be joined across plots to recover genotypes. It adds ~4–5 h on 8 cores (148 min on 16 cores for 853 files on 2026-12-19, copy included) and the plot files grow by ~5%. For an existing build, run `sbatch_runs/add_boxplot_noise.sh` on its `plot_data/` instead (`--copy-links` replaces links to the per-study originals with real copies first; the script refuses to write through links).
* Expected size: about 70 GB of SQLite for the ~100M rows in `coverage_plots` (October 2026). The Parquet cache is a few GB. A build needs about twice the final size in free space while it runs.

Columns added to or changed in `credible_set_table`, compared to the pipeline's `QTS*.sqlite`:

| Column | Value |
|---|---|
| `study_label` | `study_label` from the metadata (e.g. `GTEx_v10`; the input often has the stale `GTEx`) |
| `dataset_label` | `tissue_label`, or `tissue_label:condition_label` when `condition_label` is not empty or `naive` |
| `sample_group` | `sample_group` from the metadata |
| `OTAR_studyId` | Open Targets `studyId` (see below) |
| `studyLocusId` | Open Targets credible set ID: `https://platform.opentargets.org/credible-set/{studyLocusId}` |

The `idx_study_locus_id` index is created next to the existing indexes.

With `--ot-credible-sets` both IDs are read from the Open Targets file. Without it they are computed. The ID formulas follow [gentropy](https://github.com/opentargets/gentropy/blob/62b874e4c19285b08f2e8e3b82c9c587c4a443c7/src/gentropy/datasource/eqtl_catalogue/finemapping.py):

* `OTAR_studyId`: join `study_label`, `quantification_method`, `sample_group` and `molecular_trait_id` with `_`, lower-case the result, then replace every run of characters outside `[a-z0-9_-]` with a single `_`. The `-` is **kept**, while `+`, `.` and `:` become `_`. For example, `clu_93743_+` becomes `clu_93743__` and `clu_93743_-` stays `clu_93743_-`.
  * Open Targets uses its own project name where it differs from the eQTL Catalogue `study_label`. Currently that is only `GTEx_v10`, which Open Targets calls `GTEx-v10`, so its IDs start with `gtex-v10_…` (see `OT_STUDY_LABEL_OVERRIDES` in the script). The `study_label` column itself keeps `GTEx_v10`.
* `studyLocusId`: `md5(OTAR_studyId + plot_variant without "chr" + "SuSie")`, with no separator. A NULL part is replaced by the string `None`.

Tests: `python3 -m unittest scripts/test_build_browser_db.py`

## Recent work on the browser data (December 2026)

Current state, known problems and a per-dataset table: [reports/plot_data_status_2026-12-19.md](reports/plot_data_status_2026-12-19.md), [reports/plot_data_datasets_2026-12-19.tsv](reports/plot_data_datasets_2026-12-19.tsv).

* **chrX plots.** The original plot runs left out chromosome X. The missing chrX credible sets of every study were plotted in small patch runs and merged into the existing plot files (`scripts/make_chrx_patch_input.py`, `scripts/check_patch_manifest.py`, `scripts/merge_chrx_patch.py`, `scripts/verify_real_merge.py`). Status and recipe: `data/chrX_patch/README.md`. INTERVAL_RNA_WGS was merged into a copy (`coverage_plots/INTERVAL_RNA_WGS_chrX_merged/`) because the original files belong to another user; the build excludes the original folder.
* **Plotless datasets.** Microarray, aptamer and single-cell datasets are in the browser with their credible sets but without plots (`--plotless-dirs`).
* **Open Targets links.** Open Targets changed its credible set IDs in release 26.12, so the computed IDs stopped matching. The IDs are now taken from the Open Targets release (`--ot-credible-sets`); about 92% of credible sets match.
* **Credible sets without a plot.** The few credible sets whose plot row is missing are built with a NULL `plot_variant` (`--no-plot-list`), so the browser does not wait for a plot that does not exist.
* **Boxplot noise.** Each person's expression value is the same in every plot of a phenotype, so two plots could be joined on the value to recover genotypes. `scripts/add_boxplot_noise.py` adds a small amount of noise to the released boxplot values (box positions move by about 1% of the panel height or less). The per-study pipeline outputs keep the clean values; only the merged version's copies are changed.
* **Finding gaps.** `scripts/find_missing_plots.py` opens every plot row a merged version refers to and reports missing files, missing rows and empty panels per dataset.
