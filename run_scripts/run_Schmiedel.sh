#!/bin/bash

#SBATCH --time=72:00:00
#SBATCH -N 1
#SBATCH --ntasks-per-node=1
#SBATCH --mem=4G
#SBATCH --job-name="plot_data_schmiedel"
#SBATCH --partition=amd

module load any/jdk/1.8.0_265
module load nextflow/25.10.2  # default (26.x) rejects def check_max in nextflow.config
module load any/singularity/3.7.3
module load squashfs/4.4
module load tabix

# VCF sample IDs start with a digit (e.g. 10_DNA); R reads them as X10_DNA, so drop the "X".
# The replacement stays at its "" default: passing '' on the command line makes Nextflow set it to true.
nextflow run main.nf -profile tartu_hpc -resume \
  --studyFile /gpfs/helios/home/kerimov/alasoo_lab/plotgen/input/Schmiedel_2018/Schmiedel_2018_all_input.tsv \
  --vcf_sample_names_correction true \
  --vcf_samples_old_string_part 'X' \
  --outdir /gpfs/helios/projects/eQTLCatalogue/coverage_plots/Schmiedel_2018_rerun/
