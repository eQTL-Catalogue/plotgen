#!/bin/bash

#SBATCH --time=48:00:00
#SBATCH -N 1
#SBATCH --ntasks-per-node=1
#SBATCH --mem=4G
#SBATCH --job-name="plotgen_rs_gtex_nerve"
#SBATCH --partition=amd

module load any/jdk/1.8.0_265
module load nextflow/25.10.2  # default (26.x) rejects def check_max in nextflow.config
module load any/singularity/3.7.3
module load squashfs/4.4
module load tabix

# Test of the Rust pipeline on a large study (667 samples), all chromosomes and all six methods, with the default
# plot_fraction. To compare with the R output in coverage_plots/GTEx_V10_nerve_tibial. The input is
# input/GTEx_V10_all/GTEx_V10_input_nerve_tibial_rerun_20261123.tsv, with credible sets that keep only the variant R
# plotted when several share the highest PIP.
nextflow run main.nf -profile tartu_hpc -resume \
  --studyFile /gpfs/helios/home/kerimov/alasoo_lab/plotgen/data/plotgen_rs_nf_GTEx_nerve_tibial_input/GTEx_nerve_tibial_input.tsv \
  --outdir /gpfs/helios/home/kerimov/alasoo_lab/plotgen/data/plotgen_rs_nf_GTEx_nerve_tibial/
