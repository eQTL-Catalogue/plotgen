process generate_plot_data {
    tag "${dataset_id}_${qtl_group}_${quant_method}"
    label "generate_plot_data_rs"
    container "quay.io/kerimoff/plotgen-rs:v3"
    publishDir "${params.outdir}/${dataset_id}_${qtl_group}_${quant_method}", mode: 'copy', overwrite: true, pattern: "*.{sqlite,tsv}"

    input:
    tuple val(dataset_id), val(quant_method), val(qtl_group), file(sample_meta), file(coverage_parquet), file(usage_matrix_norm), file(tpm_matrix), path(exon_summ_stats_files, name: "exon_summ_stats_files_input"), path(all_summ_stats_files, name: "all_summ_stats_files_input"), file(phenotype_meta), file(scaling_factors), file(vcf_file), file(vcf_file_index), file(susie_purity_filtered)
    path mane_transcript_gene_map
    path mane_gtf_file
    path tx_gtf_file
    path txrev_gtf_file

    output:
    path "${dataset_id}.sqlite", emit: sqlite
    path "${dataset_id}.skipped.tsv", emit: skipped

    script:
    vcf_sample_names_correction = params.vcf_sample_names_correction ? "--bad-symbol '${params.vcf_samples_old_string_part}' --replacement-symbol '${params.vcf_samples_new_string_part}'" : ""
    """
    RAYON_NUM_THREADS=${task.cpus} plotgen \
        --method $quant_method \
        --dataset-id $dataset_id \
        --out ${dataset_id}.sqlite \
        --plot-fraction ${params.plot_fraction} \
        --qtl-group $qtl_group \
        --finemap-susie $susie_purity_filtered \
        --sample-meta $sample_meta \
        --phenotype-meta $phenotype_meta \
        --vcf-file $vcf_file \
        --coverage-parquet $coverage_parquet \
        --mane-transcript-gene-map $mane_transcript_gene_map \
        --gtf-file $mane_gtf_file \
        --tx-gtf-file $tx_gtf_file \
        --txrev-gtf-file $txrev_gtf_file \
        --div-scaling-factors $scaling_factors \
        --usage-matrix-norm $usage_matrix_norm \
        --tpm-matrix $tpm_matrix $vcf_sample_names_correction
    """
}
