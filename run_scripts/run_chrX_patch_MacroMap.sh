#!/bin/bash

#SBATCH --time=96:00:00
#SBATCH -N 1
#SBATCH --ntasks-per-node=1
#SBATCH --mem=4G
#SBATCH --job-name="plot_data_chrX_MacroMap"
#SBATCH --partition=amd

module load any/jdk/1.8.0_265
module load nextflow/25.10.2  # default (26.x) rejects def check_max in nextflow.config
module load any/singularity/3.7.3
module load squashfs/4.4
module load tabix

# MacroMap (QTS000059, 144 datasets, 24 qtl groups): chrX-only plots for the 2,836 chrX credible sets, later merged
# into the existing plot files. Needs the chrX sumstats (sbatch_runs/submit_extract_chrX_MacroMap.sh) and chrX coverage
# (cov-parq runs/run_MacroMap_chrX.sh) first. Tied top-PIP credible sets are forced to the release plot_variant.
# Output stays outside coverage_plots/: its chrX-only QTS sqlites must never be picked up by the browser DB build.
nextflow run main.nf -profile tartu_hpc -resume \
  --studyFile /gpfs/helios/home/kerimov/alasoo_lab/plotgen/data/chrX_patch/MacroMap/MacroMap_chrX_input.tsv \
  --outdir /gpfs/helios/home/kerimov/alasoo_lab/plotgen/data/chrX_patch/MacroMap/plots/
