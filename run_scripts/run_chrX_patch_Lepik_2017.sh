#!/bin/bash

#SBATCH --time=72:00:00
#SBATCH -N 1
#SBATCH --ntasks-per-node=1
#SBATCH --mem=4G
#SBATCH --job-name="plot_data_chrX_lepik"
#SBATCH --partition=amd

module load any/jdk/1.8.0_265
module load nextflow/25.10.2  # default (26.x) rejects def check_max in nextflow.config
module load any/singularity/3.7.3
module load squashfs/4.4
module load tabix

# chrX-only plots for Lepik_2017 (input from scripts/make_chrx_patch_input.py), later merged into the existing plot files.
# plots_v2: input keeps the existing plot_variant for tied top-PIP credible sets (plots/ was the first run, without that).
# Output stays outside coverage_plots/: its chrX-only QTS sqlite must never be picked up by the browser DB build.
nextflow run main.nf -profile tartu_hpc -resume \
  --studyFile /gpfs/helios/home/kerimov/alasoo_lab/plotgen/data/chrX_patch/Lepik_2017/Lepik_2017_chrX_input.tsv \
  --outdir /gpfs/helios/home/kerimov/alasoo_lab/plotgen/data/chrX_patch/Lepik_2017/plots_v2/
