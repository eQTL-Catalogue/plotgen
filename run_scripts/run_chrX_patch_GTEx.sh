#!/bin/bash

#SBATCH --time=72:00:00
#SBATCH -N 1
#SBATCH --ntasks-per-node=1
#SBATCH --mem=4G
#SBATCH --job-name="plot_data_chrX_GTEx"
#SBATCH --partition=amd

module load any/jdk/1.8.0_265
module load nextflow/25.10.2  # default (26.x) rejects def check_max in nextflow.config
module load any/singularity/3.7.3
module load squashfs/4.4
module load tabix

# GTEx_v10 tx (49 datasets): the 870 chrX credible sets still without plots, nearly all PAR1/PAR2 transcripts that
# failed before the chrY PAR fix in generate_tx_plot_data.R. The full coverage parquets already have chrX. Input from
# scripts/make_chrx_patch_input.py --credible-sets; later merged into the existing plot files.
# Output stays outside coverage_plots/: its chrX-only QTS sqlites must never be picked up by the browser DB build.
nextflow run main.nf -profile tartu_hpc -resume \
  --studyFile /gpfs/helios/home/kerimov/alasoo_lab/plotgen/data/chrX_patch/GTEx/GTEx_chrX_input.tsv \
  --outdir /gpfs/helios/home/kerimov/alasoo_lab/plotgen/data/chrX_patch/GTEx/plots/
