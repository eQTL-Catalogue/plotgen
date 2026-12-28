#!/usr/bin/env nextflow

nextflow.enable.dsl=2


custom_runName = params.name
if( !(workflow.runName ==~ /[a-z]+_[a-z]+/) ){
  custom_runName = workflow.runName
}

/*
 * Create a channel for input files
 */ 

Channel.fromPath(params.studyFile)
    .ifEmpty { error "Cannot find studyFile file in: ${params.studyFile}" }
    .splitCsv(header: true, sep: '\t', strip: true)
    .map{row -> [ row.dataset_id, row.study_id, row.quant_method, row.qtl_group, row.study_name, file(row.credible_sets_file), file(row.sample_meta), file(row.coverage_path), file(row.usage_matrix_norm), file(row.tpm_matrix), file(row.exon_summ_stats_files), file(row.all_summ_stats_files), file(row.pheno_meta), file(row.scaling_factors) ]}
    .set { study_file_ch }

Channel.fromPath(params.studyFile)
  .ifEmpty { error "Cannot find studyFile file in: ${params.studyFile}" }
  .splitCsv(header: true, sep: '\t', strip: true)
  .map{row -> [ row.dataset_id, file(row.vcf_file) ]}
  .distinct()
  .set { vcf_file_ch }

// Header log info
log.info """=======================================================
                                          ,--./,-.
          ___     __   __   __   ___     /,-._.--~\'
    |\\ | |__  __ /  ` /  \\ |__) |__         }  {
    | \\| |       \\__, \\__/ |  \\ |___     \\`-._,-`-,
                                          `._,._,\'

eQTL-Catalogue/plotgen v${workflow.manifest.version}"
======================================================="""
def summary = [:]
summary['Pipeline Name']        = 'eQTL-Catalogue/plotgen'
summary['Pipeline Version']     = workflow.manifest.version
summary['Run Name']             = custom_runName ?: workflow.runName
summary['Study file']           = params.studyFile

log.info summary.collect { k,v -> "${k.padRight(21)}: $v" }.join("\n")
log.info "========================================="

include { recap_plot } from './workflows/recap_plot_wf'
include { tabix_index } from './modules/utils'
include { generate_credible_sets_db } from './modules/utils'


workflow {
    tabix_index(vcf_file_ch)
    recap_plot(study_file_ch.combine(tabix_index.out, by: 0).distinct())

    study_id_datasets = recap_plot.out.dataset_id_credible_set_tables.groupTuple(by: 0).map { study_id, datasets, quant_methods, qtl_groups, parquets -> [study_id, parquets] }
    generate_credible_sets_db(study_id_datasets)

}

workflow.onComplete {
    log.info "Pipeline Complete"
}
