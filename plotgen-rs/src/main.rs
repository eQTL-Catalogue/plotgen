//! Writes the plot sqlite of one eQTL Catalogue dataset. Replaces the generate_*_data.R scripts,
//! the wiggleplotr functions they call and generate_datasets_sqlites.py.

mod io;
mod methods;
mod output;
mod rcompat;
mod wiggle;

use anyhow::{anyhow, bail, Context, Result};
use clap::Parser;
use methods::{read_phenotypes, Inputs, Method};
use rayon::prelude::*;
use std::collections::{HashMap, HashSet};
use std::path::{Path, PathBuf};
use std::time::Instant;

#[derive(Parser)]
#[command(version, about = "Write the coverage plot data of one dataset to sqlite")]
struct Args {
    #[arg(long, value_enum)]
    method: Method,
    #[arg(long)]
    dataset_id: String,
    /// Output sqlite file
    #[arg(long)]
    out: PathBuf,
    /// Validation package folder: fills in every input path that is not given
    #[arg(long)]
    package: Option<PathBuf>,
    #[arg(long, default_value = "LCL")]
    qtl_group: String,

    /// Signals to plot, one row per plot (parquet)
    #[arg(long)]
    finemap_susie: Option<PathBuf>,
    /// Folder that the summary statistics paths in the signals file are relative to
    #[arg(long)]
    sumstats_dir: Option<PathBuf>,
    #[arg(long)]
    sample_meta: Option<PathBuf>,
    #[arg(long)]
    vcf_file: Option<PathBuf>,
    #[arg(long)]
    coverage_parquet: Option<PathBuf>,
    #[arg(long)]
    mane_transcript_gene_map: Option<PathBuf>,
    #[arg(long)]
    gtf_file: Option<PathBuf>,
    #[arg(long)]
    div_scaling_factors: Option<PathBuf>,
    /// All methods except ge
    #[arg(long)]
    phenotype_meta: Option<PathBuf>,
    /// All methods except ge
    #[arg(long)]
    usage_matrix_norm: Option<PathBuf>,
    /// All methods except ge
    #[arg(long)]
    tpm_matrix: Option<PathBuf>,
    /// tx only
    #[arg(long)]
    tx_gtf_file: Option<PathBuf>,
    /// txrev only
    #[arg(long)]
    txrev_gtf_file: Option<PathBuf>,
    /// Text to replace in the VCF sample names
    #[arg(long, requires = "replacement_symbol")]
    bad_symbol: Option<String>,
    #[arg(long)]
    replacement_symbol: Option<String>,
    /// Share of the coverage positions to store, besides the exon edges; 1 stores all
    #[arg(long, default_value_t = 0.2)]
    plot_fraction: f64,
}

impl Args {
    fn input(&self, given: &Option<PathBuf>, option: &str, in_package: &str) -> Result<PathBuf> {
        let method = format!("{:?}", self.method).to_lowercase();
        given
            .clone()
            .or_else(|| Some(self.package.as_ref()?.join("inputs").join(in_package.replace("{}", &method))))
            .ok_or_else(|| anyhow!("--{option} is needed (or --package)"))
    }
}

fn main() -> Result<()> {
    let args = Args::parse();
    let start = Instant::now();
    let method = args.method;
    if !(0.0..=1.0).contains(&args.plot_fraction) {
        bail!("--plot-fraction must be between 0 and 1");
    }

    let signals_path = args.input(&args.finemap_susie, "finemap-susie", "{}/signals.parquet")?;
    let base = args.sumstats_dir.clone().or(args.package.clone()).unwrap_or_else(|| Path::new(".").into());
    let sample_meta = args.input(&args.sample_meta, "sample-meta", "common/GEUVADIS.tsv")?;
    let scaling =
        args.input(&args.div_scaling_factors, "div-scaling-factors", "common/QTS000013.LCL.scaling_factors.tsv.gz")?;
    let vcf = args.input(&args.vcf_file, "vcf-file", "common/GEUVADIS.filtered.chr22.vcf.gz")?;
    let coverage = args.input(&args.coverage_parquet, "coverage-parquet", "common/LCL.chr22.parquet")?;
    let mane_map =
        args.input(&args.mane_transcript_gene_map, "mane-transcript-gene-map", "common/MANE_transcript_gene_map.txt")?;
    let gtf = args.input(&args.gtf_file, "gtf-file", "common/Homo_sapiens.GRCh38.105.chr22.gtf")?;

    let signals = io::read_signals(&signals_path, &base)?;
    let samples = io::read_samples(&sample_meta, &scaling, &args.qtl_group)?;
    let coverage = io::Coverage::open(&coverage, &samples)?;
    let missing: HashSet<&PathBuf> =
        signals.iter().flat_map(|s| s.sumstats.iter().chain(&s.exon_sumstats)).filter(|p| !p.exists()).collect();
    let mut missing: Vec<String> = missing.into_iter().map(|p| p.display().to_string()).collect();
    missing.sort();
    io::stop_if_missing(&missing, "summary statistics files don't exist, listed", &signals_path)?;
    let sumstats = io::SumStats::new(
        signals.iter().flat_map(|s| s.sumstats.iter().chain(&s.exon_sumstats).map(move |p| (s, p))),
    );
    let mut mane: HashMap<String, Vec<String>> = HashMap::new();
    for [gene, transcript] in io::read_tsv(&mane_map, ["gene_id", "transcript_id"])? {
        mane.entry(gene).or_default().push(transcript);
    }

    let read_matrices = || -> Result<_> {
        if method == Method::Ge {
            return Ok(None);
        }
        let norm = args.input(&args.usage_matrix_norm, "usage-matrix-norm", "{}/norm.parquet")?;
        let tpm = args.input(&args.tpm_matrix, "tpm-matrix", "{}/tpm.parquet")?;
        let clean = method == Method::Majiq;
        let (norm, tpm) =
            rayon::join(|| io::read_matrix(&norm, &samples, clean), || io::read_matrix(&tpm, &samples, clean));
        Ok(Some((norm?, tpm?)))
    };
    let read_own_gtf = || match method {
        Method::Tx => {
            let path = args.input(&args.tx_gtf_file, "tx-gtf-file", "common/gencode.v39.annotation.nochr.chr22.gtf")?;
            io::read_gtf(&path, true)
        }
        Method::Txrev => {
            let path = args.input(&args.txrev_gtf_file, "txrev-gtf-file", "common/txrevise.all.chr22.gff3")?;
            io::read_gff3(&path)
        }
        _ => Ok(HashMap::new()),
    };
    let read_genotypes = || {
        let wanted = signals.iter().map(|s| s.variant.as_str()).collect();
        let replace = args.bad_symbol.as_deref().zip(args.replacement_symbol.as_deref());
        io::read_genotypes(&vcf, &wanted, &samples, replace)
    };
    let ((genotypes, mane_gtf), (own_gtf, matrices)) = rayon::join(
        || rayon::join(read_genotypes, || io::read_gtf(&gtf, false)),
        || rayon::join(read_own_gtf, read_matrices),
    );
    let phenotypes = match method {
        Method::Ge => Default::default(),
        _ => read_phenotypes(
            method,
            &args.input(&args.phenotype_meta, "phenotype-meta", "{}/phenotype_metadata.tsv.gz")?,
        )?,
    };
    let inputs = Inputs {
        method,
        genotypes: genotypes?,
        mane_gtf: mane_gtf?,
        own_gtf: own_gtf?,
        matrices: matrices?,
        coverage,
        mane,
        phenotypes,
        signal_genes: signals.iter().map(|s| s.gene_id.clone()).collect(),
        sumstats,
        samples,
        plot_fraction: args.plot_fraction,
    };
    eprintln!("read inputs in {:.1} s", start.elapsed().as_secs_f64());

    // Signals close to each other share row groups of the coverage file
    let mut order: Vec<usize> = (0..signals.len()).collect();
    order.sort_by_key(|&i| (signals[i].variant.split('_').next(), signals[i].position));
    let mut results: Vec<(usize, Result<Result<output::Plot, String>>)> =
        order.into_par_iter().with_max_len(1).map(|i| (i, inputs.plot(&signals[i]))).collect();
    results.sort_by_key(|r| r.0);
    let (mut plots, mut problems) = (vec![], vec![]);
    for (i, result) in results {
        let s = &signals[i];
        match result.with_context(|| format!("{} {}", s.trait_id, s.variant))? {
            Ok(plot) => {
                problems.extend(plot.incomplete.iter().map(|reason| (s, "incomplete", reason.clone())));
                plots.push(plot);
            }
            Err(reason) => problems.push((s, "skipped", reason)),
        }
    }
    if let Some(dir) = args.out.parent().filter(|d| !d.as_os_str().is_empty()) {
        std::fs::create_dir_all(dir)?;
    }
    output::write_problems(&args.out.with_extension("skipped.tsv"), &args.dataset_id, &problems)?;
    let skipped = problems.iter().filter(|p| p.1 == "skipped").count();
    let incomplete = plots.iter().filter(|p| !p.incomplete.is_empty()).count();
    let credible_sets: HashSet<&str> = signals.iter().map(|s| s.cs_id.as_str()).collect();
    if plots.len() + skipped != credible_sets.len() {
        bail!("{} plots and {skipped} skipped don't add up to {} credible sets", plots.len(), credible_sets.len());
    }
    if plots.is_empty() {
        bail!("no plots to write");
    }
    output::write_sqlite(&args.out, &args.dataset_id, &plots)?;
    eprintln!(
        "wrote {} of {} plots to {} in {:.1} s ({skipped} skipped, {incomplete} incomplete)",
        plots.len(),
        signals.len(),
        args.out.display(),
        start.elapsed().as_secs_f64()
    );
    Ok(())
}
