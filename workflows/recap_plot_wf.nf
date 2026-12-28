#!/usr/bin/env nextflow
nextflow.enable.dsl=2

include { generate_plot_data } from '../modules/plotgen_rs'
include { prepare_batches } from '../modules/utils'
include { convert_parquet_format } from '../modules/utils'

// All quant methods, one plotgen-rs job per dataset
workflow recap_plot {
    take:
    study_tsv_inputs_ch

    main:
    convert_parquet_format(study_tsv_inputs_ch)
    prepare_batches(convert_parquet_format.out.converted_study_input)

    generate_plot_data(
        prepare_batches.out.study_tsv_inputs_ch.combine(prepare_batches.out.susie_batches, by:[0,1,2]),
        file(params.mane_transcript_gene_map, checkIfExists: true),
        file(params.mane_gtf_file, checkIfExists: true),
        file(params.tx_gtf_file, checkIfExists: true),
        file(params.txrev_gtf_file, checkIfExists: true)
    )

    emit:
    dataset_id_credible_set_tables = prepare_batches.out.dataset_id_credible_set_tables
}
