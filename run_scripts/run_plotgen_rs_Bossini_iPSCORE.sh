#!/bin/bash

#SBATCH --time=24:00:00
#SBATCH -N 1
#SBATCH --ntasks-per-node=1
#SBATCH --mem=4G
#SBATCH --job-name="plotgen_rs_bossini_ipscore"
#SBATCH --partition=amd

module load any/jdk/1.8.0_265
module load nextflow/25.10.2  # default (26.x) rejects def check_max in nextflow.config
module load any/singularity/3.7.3
module load squashfs/4.4
module load tabix

# Test of the Rust pipeline: all chromosomes and all six methods, to compare with the R output in
# coverage_plots/Bossini_iPSCORE. All coverage bins are stored. The input is input/Bossini_iPSCORE/Bossini_iPSCORE_all_input.tsv,
# with credible sets that keep only the variant R plotted when several share the highest PIP.
nextflow run main.nf -profile tartu_hpc -resume \
  --studyFile /gpfs/helios/home/kerimov/alasoo_lab/plotgen/data/plotgen_rs_nf_Bossini_iPSCORE_input/Bossini_iPSCORE_input.tsv \
  --vcf_sample_names_correction true \
  --vcf_samples_old_string_part 'X' \
  --outdir /gpfs/helios/home/kerimov/alasoo_lab/plotgen/data/plotgen_rs_nf_Bossini_iPSCORE/ \
  --plot_fraction 1
