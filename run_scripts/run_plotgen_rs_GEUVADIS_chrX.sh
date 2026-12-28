#!/bin/bash

#SBATCH --time=12:00:00
#SBATCH -N 1
#SBATCH --ntasks-per-node=1
#SBATCH --mem=4G
#SBATCH --job-name="plotgen_rs_chrX"
#SBATCH --partition=amd

module load any/jdk/1.8.0_265
module load nextflow/25.10.2  # default (26.x) rejects def check_max in nextflow.config
module load any/singularity/3.7.3
module load squashfs/4.4
module load tabix

# Test of the Rust pipeline: GEUVADIS chrX, all six methods. All coverage bins are stored, to compare with the R output
nextflow run main.nf -profile tartu_hpc -resume \
  --studyFile /gpfs/helios/home/kerimov/alasoo_lab/plotgen/data/chrX_patch/GEUVADIS/GEUVADIS_chrX_input.tsv \
  --outdir /gpfs/helios/home/kerimov/alasoo_lab/plotgen/data/plotgen_rs_nf_GEUVADIS_chrX/ \
  --plot_fraction 1
