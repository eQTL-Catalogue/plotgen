#!/bin/bash

#SBATCH --time=48:00:00
#SBATCH -N 1
#SBATCH --ntasks-per-node=1
#SBATCH --mem=4G
#SBATCH --job-name="plot_data_chrX_INTERVAL"
#SBATCH --partition=amd

module load any/jdk/1.8.0_265
module load nextflow/25.10.2  # default (26.x) rejects def check_max in nextflow.config
module load any/singularity/3.7.3
module load squashfs/4.4
module load tabix

# INTERVAL_RNA_WGS majiq (QTS000054, QTD001005): chrX-only plots for the 631 chrX credible sets, later merged into
# the existing plot file. Inputs: data/chrX_patch/INTERVAL/INTERVAL_source_rows.tsv (sumstats batches and the full
# blood.parquet coverage are used as they are). Tied top-PIP credible sets are forced to the release plot_variant.
# --chunk_size 50 (default 200): INTERVAL majiq plots take 4-9 min per credible set, so 200 per task ran
# past the 12-24 h task time limit; 50 per task is ~6-8.5 h.
# Output stays outside coverage_plots/: its chrX-only QTS sqlites must never be picked up by the browser DB build.
nextflow run main.nf -profile tartu_hpc -resume \
  --studyFile /gpfs/helios/home/kerimov/alasoo_lab/plotgen/data/chrX_patch/INTERVAL/INTERVAL_RNA_WGS_chrX_input.tsv \
  --chunk_size 50 \
  --outdir /gpfs/helios/home/kerimov/alasoo_lab/plotgen/data/chrX_patch/INTERVAL/plots/
