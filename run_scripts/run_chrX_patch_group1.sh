#!/bin/bash

#SBATCH --time=72:00:00
#SBATCH -N 1
#SBATCH --ntasks-per-node=1
#SBATCH --mem=4G
#SBATCH --job-name="plot_data_chrX_group1"
#SBATCH --partition=amd

module load any/jdk/1.8.0_265
module load nextflow/25.10.2  # default (26.x) rejects def check_max in nextflow.config
module load any/singularity/3.7.3
module load squashfs/4.4
module load tabix

# chrX-only plots for group 1 (Alasoo_2018, Braineac2, PhLiPS, Schwartzentruber_2018, Young_2019, PISA, AFR_LCL, MAGE;
# 76 datasets), later merged into the existing plot files. Input from scripts/make_chrx_patch_input.py (one per study,
# combined); tied top-PIP credible sets are forced to the release plot_variant.
# Output stays outside coverage_plots/: its chrX-only QTS sqlites must never be picked up by the browser DB build.
nextflow run main.nf -profile tartu_hpc -resume \
  --studyFile /gpfs/helios/home/kerimov/alasoo_lab/plotgen/data/chrX_patch/group1_chrX_input.tsv \
  --outdir /gpfs/helios/home/kerimov/alasoo_lab/plotgen/data/chrX_patch/group1/plots/
