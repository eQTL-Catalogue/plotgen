#!/bin/bash

#SBATCH --time=72:00:00
#SBATCH -N 1
#SBATCH --ntasks-per-node=1
#SBATCH --mem=4G
#SBATCH --job-name="plot_data_bossini_ipscore"
#SBATCH --partition=amd

module load any/jdk/1.8.0_265
module load nextflow/25.10.2  # default (26.x) rejects def check_max in nextflow.config
module load any/singularity/3.7.3
module load squashfs/4.4
module load tabix

# Some VCF sample IDs start with a digit; R reads them as X<id>, so drop the "X".
# The replacement stays at its "" default: passing '' on the command line makes Nextflow set it to true.
nextflow run main.nf -profile tartu_hpc -resume \
  --studyFile /gpfs/helios/home/kerimov/alasoo_lab/plotgen/input/Bossini_iPSCORE/Bossini_iPSCORE_all_input.tsv \
  --vcf_sample_names_correction true \
  --vcf_samples_old_string_part 'X' \
  --outdir /gpfs/helios/projects/eQTLCatalogue/coverage_plots/Bossini_iPSCORE_rerun/
