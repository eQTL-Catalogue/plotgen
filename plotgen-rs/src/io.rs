//! Readers for the inputs of the R scripts. Everything is loaded once and indexed.

use crate::wiggle::Range;
use anyhow::{anyhow, bail, Context, Result};
use arrow::array::{
    Array, ArrayRef, AsArray, Float64Array, Int32Array, Int64Array, ListArray, RecordBatch, StringArray,
};
use arrow::compute::cast;
use arrow::datatypes::{DataType, Field, Float64Type, Int32Type, Schema};
use flate2::read::MultiGzDecoder;
use parquet::arrow::arrow_reader::{ArrowReaderMetadata, ArrowReaderOptions, ParquetRecordBatchReaderBuilder};
use parquet::arrow::ProjectionMask;
use parquet::file::metadata::RowGroupMetaData;
use parquet::file::statistics::Statistics;
use std::collections::{HashMap, HashSet, VecDeque};
use std::fs::File;
use std::io::{BufRead, BufReader};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, OnceLock};

fn open(path: &Path) -> Result<Box<dyn BufRead>> {
    let file = File::open(path).with_context(|| format!("cannot open {}", path.display()))?;
    Ok(if path.extension().is_some_and(|e| e == "gz" || e == "bgz") {
        Box::new(BufReader::with_capacity(1 << 20, MultiGzDecoder::new(BufReader::with_capacity(1 << 20, file))))
    } else {
        Box::new(BufReader::with_capacity(1 << 20, file))
    })
}

/// Tab-separated file with a header; returns the wanted columns of each row.
pub fn read_tsv<const N: usize>(path: &Path, columns: [&str; N]) -> Result<Vec<[String; N]>> {
    let mut lines = open(path)?.lines();
    let header = lines.next().ok_or_else(|| anyhow!("{} is empty", path.display()))??;
    let header: Vec<&str> = header.split('\t').collect();
    let mut index = [0; N];
    for (slot, name) in index.iter_mut().zip(columns) {
        *slot = header
            .iter()
            .position(|h| *h == name)
            .ok_or_else(|| anyhow!("{} has no column {name}", path.display()))?;
    }
    let mut rows = vec![];
    for line in lines {
        let line = line?;
        if line.is_empty() {
            continue;
        }
        let fields: Vec<&str> = line.split('\t').collect();
        if index.iter().any(|&i| i >= fields.len()) {
            bail!("short row in {}: {line}", path.display());
        }
        rows.push(index.map(|i| fields[i].to_string()));
    }
    Ok(rows)
}

// ---------------------------------------------------------------- parquet helpers

fn reader(path: &Path) -> Result<ParquetRecordBatchReaderBuilder<File>> {
    let file = File::open(path).with_context(|| format!("cannot open {}", path.display()))?;
    ParquetRecordBatchReaderBuilder::try_new(file).with_context(|| format!("cannot read {}", path.display()))
}

fn column(batch: &RecordBatch, name: &str, to: &DataType) -> Result<ArrayRef> {
    let c = batch.column_by_name(name).ok_or_else(|| anyhow!("no column {name}"))?;
    Ok(cast(c, to)?)
}

fn strings(batch: &RecordBatch, name: &str) -> Result<StringArray> {
    Ok(column(batch, name, &DataType::Utf8)?.as_string::<i32>().clone())
}

fn floats(batch: &RecordBatch, name: &str) -> Result<Float64Array> {
    Ok(column(batch, name, &DataType::Float64)?.as_primitive::<Float64Type>().clone())
}

fn float_at(a: &Float64Array, i: usize) -> f64 {
    if a.is_null(i) { f64::NAN } else { a.value(i) }
}

/// Min and max of an integer column in a row group, if the file stores them.
fn int_bounds(group: &RowGroupMetaData, column: usize) -> Option<(i64, i64)> {
    match group.column(column).statistics()? {
        Statistics::Int32(s) => Some((*s.min_opt()? as i64, *s.max_opt()? as i64)),
        Statistics::Int64(s) => Some((*s.min_opt()?, *s.max_opt()?)),
        _ => None,
    }
}

/// Min and max of a text column in a row group, if the file stores them.
fn text_bounds(group: &RowGroupMetaData, column: usize) -> Option<(String, String)> {
    let Statistics::ByteArray(s) = group.column(column).statistics()? else { return None };
    Some((s.min_opt()?.as_utf8().ok()?.into(), s.max_opt()?.as_utf8().ok()?.into()))
}

// ---------------------------------------------------------------- signals

#[derive(Debug, Clone)]
pub struct Signal {
    pub trait_id: String,
    pub variant: String,
    pub position: i64,
    pub gene_id: String,
    pub gene_name: String,
    pub cs_id: String,
    pub group_id: String,
    pub quant_id: String,
    /// `None` when the trait is not in the phenotype metadata.
    pub strand: Option<char>,
    pub sumstats: Vec<PathBuf>,
    pub exon_sumstats: Vec<PathBuf>,
}

/// `base` is the folder the sumstats paths are relative to.
pub fn read_signals(path: &Path, base: &Path) -> Result<Vec<Signal>> {
    let mut out = vec![];
    for batch in reader(path)?.build()? {
        let batch = batch?;
        let s = |name| strings(&batch, name);
        let (trait_id, variant, gene_id, gene_name) =
            (s("molecular_trait_id")?, s("variant")?, s("gene_id")?, s("gene_name")?);
        let (cs_id, group_id, quant_id) = (s("cs_id")?, s("group_id")?, s("quant_id")?);
        let position = column(&batch, "position", &DataType::Int64)?;
        let position: &Int64Array = position.as_primitive();
        let strand = column(&batch, "strand", &DataType::Int64)?;
        let strand: &Int64Array = strand.as_primitive();
        let list_type = DataType::List(Arc::new(Field::new("item", DataType::Utf8, true)));
        let sumstats = column(&batch, "nominal_cc_path", &list_type)?;
        let exon_sumstats = column(&batch, "nominal_exon_cc_path", &list_type)?;
        let paths = |lists: &ListArray, i: usize| -> Vec<PathBuf> {
            if lists.is_null(i) {
                return vec![];
            }
            let list = lists.value(i);
            let list = list.as_string::<i32>();
            // The list may also be one string that looks like a printed Python list
            list.iter()
                .flatten()
                .flat_map(|p| p.split(','))
                .map(|p| p.replace(['[', ']', '\'', '"', ' '], ""))
                .filter(|p| !p.is_empty())
                .map(|p| base.join(p))
                .collect()
        };
        for i in 0..batch.num_rows() {
            out.push(Signal {
                trait_id: trait_id.value(i).into(),
                variant: variant.value(i).into(),
                position: position.value(i),
                gene_id: gene_id.value(i).into(),
                gene_name: gene_name.value(i).into(),
                cs_id: cs_id.value(i).into(),
                group_id: group_id.value(i).into(),
                quant_id: quant_id.value(i).into(),
                strand: (!strand.is_null(i)).then(|| if strand.value(i) == 1 { '+' } else { '-' }),
                sumstats: paths(sumstats.as_list(), i),
                exon_sumstats: paths(exon_sumstats.as_list(), i),
            });
        }
    }
    Ok(out)
}

// ---------------------------------------------------------------- samples and genotypes

pub struct Samples {
    pub ids: Vec<String>,
    pub genotype_ids: Vec<String>,
    pub scaling: Vec<f64>,
}

pub fn read_samples(meta: &Path, scaling: &Path, qtl_group: &str) -> Result<Samples> {
    let factors: HashMap<String, f64> = read_tsv(scaling, ["sample_id", "scaling_factors"])?
        .into_iter()
        .filter_map(|[id, f]| Some((id, f.parse().ok().filter(|f: &f64| f.is_finite())?)))
        .collect();
    let mut without_factor = vec![];
    let mut out = Samples { ids: vec![], genotype_ids: vec![], scaling: vec![] };
    let is_true = |s: &str| matches!(s, "TRUE" | "True" | "true" | "T");
    let columns = ["sample_id", "genotype_id", "qtl_group", "rna_qc_passed", "genotype_qc_passed"];
    for [sample, genotype, group, rna, geno] in read_tsv(meta, columns)? {
        if is_true(&rna) && is_true(&geno) && group == qtl_group {
            match factors.get(&sample) {
                Some(&f) => out.scaling.push(f),
                None => without_factor.push(sample.clone()),
            }
            out.ids.push(sample);
            out.genotype_ids.push(genotype);
        }
    }
    if out.ids.is_empty() {
        bail!("no samples of {qtl_group} pass QC in {}", meta.display());
    }
    stop_if_missing(&without_factor, "samples have no scaling factor", scaling)?;
    Ok(out)
}

/// An error that names the first few missing items, if there are any.
pub fn stop_if_missing(missing: &[String], what: &str, path: &Path) -> Result<()> {
    if missing.is_empty() {
        return Ok(());
    }
    let more = if missing.len() > 5 { ", ..." } else { "" };
    bail!("{} {what} in {}: {}{more}", missing.len(), path.display(), missing[..missing.len().min(5)].join(", "))
}

/// Alternative allele count (0, 1, 2) per sample; 3 means no genotype.
pub type Genotypes = HashMap<String, Vec<usize>>;

pub fn read_genotypes(
    path: &Path,
    wanted: &HashSet<&str>,
    samples: &Samples,
    replace: Option<(&str, &str)>,
) -> Result<Genotypes> {
    let mut input = open(path)?;
    let mut line = String::new();
    let mut columns: Vec<usize> = vec![];
    let mut out = Genotypes::new();
    loop {
        line.clear();
        if input.read_line(&mut line)? == 0 {
            break;
        }
        if line.starts_with("##") {
            continue;
        }
        let row = line.trim_end_matches(['\n', '\r']);
        if row.starts_with("#CHROM") {
            let names: HashMap<String, usize> = row
                .split('\t')
                .enumerate()
                .skip(9)
                .map(|(i, n)| {
                    let n = replace.map_or(n.to_string(), |(bad, good)| n.replace(bad, good));
                    (n.replace('.', "-"), i)
                })
                .collect();
            let missing: Vec<String> =
                samples.genotype_ids.iter().filter(|g| !names.contains_key(*g)).cloned().collect();
            stop_if_missing(&missing, "samples are not", path)?;
            columns = samples.genotype_ids.iter().map(|g| names[g]).collect();
            continue;
        }
        if columns.is_empty() {
            bail!("{} has no #CHROM line", path.display());
        }
        let Some(id) = row.splitn(4, '\t').nth(2) else { continue };
        // Only the first row of a variant is used, like column V1 in the R code
        if !wanted.contains(id) || out.contains_key(id) {
            continue;
        }
        let fields: Vec<&str> = row.split('\t').collect();
        let dosage = columns.iter().map(|&c| allele_count(fields[c]).unwrap_or(3)).collect();
        out.insert(id.to_string(), dosage);
        if out.len() == wanted.len() {
            break;
        }
    }
    Ok(out)
}

fn allele_count(field: &str) -> Option<usize> {
    let gt = field.split(':').next()?;
    let first = gt.split(['|', '/']).next()?;
    let last = gt.rsplit(['|', '/']).next()?;
    Some(first.parse::<usize>().ok()? + last.parse::<usize>().ok()?).filter(|n| *n <= 2)
}

// ---------------------------------------------------------------- transcripts

#[derive(Debug, Clone, Default)]
pub struct Transcript {
    pub gene_name: Option<String>,
    pub chromosome: String,
    pub strand: char,
    pub exons: Vec<Range>,
}

/// Exons by transcript id without the version.
pub fn read_gtf(path: &Path, skip_par_y: bool) -> Result<HashMap<String, Transcript>> {
    read_annotation(path, |attributes| {
        let id = gtf_attribute(attributes, "transcript_id")?;
        if skip_par_y && id.ends_with("_PAR_Y") {
            return None;
        }
        let id = id.split('.').next().unwrap().to_string();
        Some((id, gtf_attribute(attributes, "gene_name").map(String::from)))
    })
}

/// Exons of the txrevise GFF3 by `Parent`.
pub fn read_gff3(path: &Path) -> Result<HashMap<String, Transcript>> {
    read_annotation(path, |attributes| {
        let parent = attributes.split(';').find_map(|a| a.trim().strip_prefix("Parent="))?;
        Some((parent.to_string(), None))
    })
}

fn read_annotation(
    path: &Path,
    parse: impl Fn(&str) -> Option<(String, Option<String>)>,
) -> Result<HashMap<String, Transcript>> {
    let mut out: HashMap<String, Transcript> = HashMap::new();
    for line in open(path)?.lines() {
        let line = line?;
        if line.starts_with('#') {
            continue;
        }
        let f: Vec<&str> = line.splitn(9, '\t').collect();
        if f.len() < 9 || f[2] != "exon" {
            continue;
        }
        let Some((id, gene_name)) = parse(f[8]) else { continue };
        let t = out.entry(id).or_insert_with(|| Transcript {
            gene_name,
            chromosome: f[0].into(),
            strand: f[6].chars().next().unwrap_or('*'),
            exons: vec![],
        });
        t.exons.push((f[3].parse()?, f[4].parse()?));
    }
    Ok(out)
}

fn gtf_attribute<'a>(attributes: &'a str, key: &str) -> Option<&'a str> {
    attributes
        .split(';')
        .find_map(|a| a.trim().strip_prefix(key)?.strip_prefix(' '))
        .map(|v| v.trim().trim_matches('"'))
}

// ---------------------------------------------------------------- expression matrices

/// Phenotypes x samples, with columns in the order of `Samples`. NaN marks missing values.
pub struct Matrix {
    rows: HashMap<String, usize>,
    /// In file order.
    pub ids: Vec<String>,
    values: Vec<f64>,
    n: usize,
}

impl Matrix {
    pub fn row(&self, id: &str) -> Option<&[f64]> {
        self.rows.get(id).map(|&i| &self.values[i * self.n..(i + 1) * self.n])
    }
}

/// `clean_name` changes the sample names and phenotype ids of the file (majiq).
pub fn read_matrix(path: &Path, samples: &Samples, clean_name: bool) -> Result<Matrix> {
    let builder = reader(path)?;
    let wanted: HashMap<&str, usize> = samples.ids.iter().enumerate().map(|(i, s)| (s.as_str(), i)).collect();
    // (index in the projected batch, sample index)
    let (mut keep, mut targets, mut id_at) = (vec![], vec![], None);
    for (i, field) in builder.schema().fields().iter().enumerate() {
        let name = if clean_name { field.name().replace('.', "-") } else { field.name().clone() };
        if field.name() == "phenotype_id" {
            id_at = Some(keep.len());
            keep.push(i);
        } else if let Some(&s) = wanted.get(name.as_str()) {
            targets.push((keep.len(), s));
            keep.push(i);
        }
    }
    let id_at = id_at.ok_or_else(|| anyhow!("{} has no phenotype_id", path.display()))?;
    let mask = ProjectionMask::roots(builder.parquet_schema(), keep);
    let n = samples.ids.len();
    let mut m = Matrix { rows: HashMap::new(), ids: vec![], values: vec![], n };
    let missing: Vec<String> =
        (0..n).filter(|s| targets.iter().all(|t| t.1 != *s)).map(|s| samples.ids[s].clone()).collect();
    stop_if_missing(&missing, "samples are not", path)?;
    for batch in builder.with_projection(mask).build()? {
        let batch = batch?;
        let ids = cast(batch.column(id_at), &DataType::Utf8)?;
        let first = m.ids.len();
        m.values.resize((first + batch.num_rows()) * n, f64::NAN);
        for (k, id) in ids.as_string::<i32>().iter().enumerate() {
            let id = id.unwrap_or("");
            let id = if clean_name { id.strip_prefix("gene:").unwrap_or(id) } else { id };
            m.rows.entry(id.to_string()).or_insert(first + k);
            m.ids.push(id.to_string());
        }
        for &(c, s) in &targets {
            let col = cast(batch.column(c), &DataType::Float64)?;
            let col = col.as_primitive::<Float64Type>();
            for k in 0..col.len() {
                m.values[(first + k) * n + s] = float_at(col, k);
            }
        }
    }
    Ok(m)
}

// ---------------------------------------------------------------- summary statistics

#[derive(Debug, Clone)]
pub struct Stat {
    pub trait_id: String,
    pub chromosome: String,
    pub pvalue: f64,
    pub beta: f64,
    pub se: f64,
    pub maf: f64,
    has_rsid: bool,
}

type StatIndex = HashMap<(String, String), Vec<Stat>>;

/// Rows of the plotted variants, by file and then by (variant, gene). Files are read on first use.
pub struct SumStats {
    files: HashMap<PathBuf, (OnceLock<Result<StatIndex, String>>, HashSet<i64>, HashSet<String>)>,
}

impl SumStats {
    pub fn new<'a>(requests: impl Iterator<Item = (&'a Signal, &'a PathBuf)>) -> SumStats {
        let mut files: HashMap<PathBuf, (_, HashSet<i64>, HashSet<String>)> = HashMap::new();
        for (signal, path) in requests {
            let entry = files.entry(path.clone()).or_insert_with(|| (OnceLock::new(), HashSet::new(), HashSet::new()));
            entry.1.insert(signal.position);
            entry.2.insert(signal.variant.clone());
        }
        SumStats { files }
    }

    /// One row per trait for this variant and gene, from all files. Batch files overlap and each has
    /// only some traits of a gene (the R code stopped at the first file with any row, which left
    /// traits without statistics).
    pub fn lookup(&self, paths: &[PathBuf], variant: &str, gene_id: &str) -> Result<Vec<Stat>> {
        let key = (variant.to_string(), gene_id.to_string());
        let mut found = vec![];
        for path in paths {
            let (cell, positions, variants) = &self.files[path];
            let index = cell
                .get_or_init(|| read_sumstats(path, positions, variants).map_err(|e| format!("{e:#}")))
                .as_ref()
                .map_err(|e| anyhow!("{}: {e}", path.display()))?;
            found.extend(index.get(&key).into_iter().flatten());
        }
        Ok(first_per_trait(found))
    }
}

/// `group_by(trait) %>% filter(!is.na(rsid) | all(is.na(rsid))) %>% slice(1)`; the result is
/// sorted by trait because dplyr returns slices in group order.
fn first_per_trait(mut sorted: Vec<&Stat>) -> Vec<Stat> {
    sorted.sort_by(|a, b| a.trait_id.cmp(&b.trait_id).then(b.has_rsid.cmp(&a.has_rsid)));
    sorted.dedup_by(|b, a| a.trait_id == b.trait_id);
    sorted.into_iter().cloned().collect()
}

fn read_sumstats(path: &Path, positions: &HashSet<i64>, variants: &HashSet<String>) -> Result<StatIndex> {
    let builder = reader(path)?;
    let names = ["molecular_trait_id", "chromosome", "position", "variant", "gene_id", "pvalue", "beta", "se", "maf", "rsid"];
    let mask = ProjectionMask::columns(builder.parquet_schema(), names);
    let at = builder.parquet_schema().columns().iter().position(|c| c.name() == "position");
    let groups = (0..builder.metadata().num_row_groups())
        .filter(|&g| {
            at.and_then(|c| int_bounds(builder.metadata().row_group(g), c))
                .is_none_or(|(lo, hi)| positions.iter().any(|p| (lo..=hi).contains(p)))
        })
        .collect();
    let mut out = StatIndex::new();
    for batch in builder.with_projection(mask).with_row_groups(groups).with_batch_size(65536).build()? {
        let batch = batch?;
        let variant = strings(&batch, "variant")?;
        let hits: Vec<usize> = (0..batch.num_rows())
            .filter(|&i| !variant.is_null(i) && variants.contains(variant.value(i)))
            .collect();
        if hits.is_empty() {
            continue;
        }
        let (trait_id, chromosome) = (strings(&batch, "molecular_trait_id")?, strings(&batch, "chromosome")?);
        let (gene, rsid) = (strings(&batch, "gene_id")?, strings(&batch, "rsid")?);
        let (pvalue, beta) = (floats(&batch, "pvalue")?, floats(&batch, "beta")?);
        let (se, maf) = (floats(&batch, "se")?, floats(&batch, "maf")?);
        for i in hits {
            out.entry((variant.value(i).into(), gene.value(i).into())).or_default().push(Stat {
                trait_id: trait_id.value(i).into(),
                chromosome: chromosome.value(i).into(),
                pvalue: float_at(&pvalue, i),
                beta: float_at(&beta, i),
                se: float_at(&se, i),
                maf: float_at(&maf, i),
                has_rsid: !rsid.is_null(i),
            });
        }
    }
    Ok(out)
}

// ---------------------------------------------------------------- coverage

struct CoverageGroup {
    chromosomes: Vec<String>,
    chromosome: Vec<i32>,
    start: Vec<i32>,
    end: Vec<i32>,
    score: Vec<f64>,
    /// `u32::MAX` for samples that are not plotted.
    sample: Vec<u32>,
}

type Slot = Arc<OnceLock<Result<CoverageGroup, String>>>;

/// Reads the coverage parquet one row group at a time and keeps the recent ones decoded.
pub struct Coverage {
    path: PathBuf,
    metadata: ArrowReaderMetadata,
    /// (min start, max end) per row group.
    bounds: Vec<(i64, i64)>,
    /// (first, last) chromosome name per row group, if the file stores them.
    chromosomes: Vec<Option<(String, String)>>,
    samples: HashMap<String, u32>,
    cache: Mutex<VecDeque<(usize, Slot)>>,
}

const CACHED_GROUPS: usize = 32;

impl Coverage {
    pub fn open(path: &Path, samples: &Samples) -> Result<Coverage> {
        let file = File::open(path).with_context(|| format!("cannot open {}", path.display()))?;
        let plain = ArrowReaderMetadata::load(&file, Default::default())?;
        // Ask for dictionaries, so that sample names are compared once per row group
        let dictionary = DataType::Dictionary(Box::new(DataType::Int32), Box::new(DataType::Utf8));
        let fields: Vec<Field> = plain
            .schema()
            .fields()
            .iter()
            .map(|f| match f.name().as_str() {
                "seqnames" | "sample_id" => Field::new(f.name(), dictionary.clone(), f.is_nullable()),
                _ => f.as_ref().clone(),
            })
            .collect();
        let options = ArrowReaderOptions::new().with_schema(Arc::new(Schema::new(fields)));
        let metadata = ArrowReaderMetadata::load(&file, options)?;
        let columns = metadata.parquet_schema().columns();
        let at = |name: &str| columns.iter().position(|c| c.name() == name).ok_or_else(|| anyhow!("no column {name}"));
        let (start, end) = (at("start")?, at("end")?);
        let bounds = metadata
            .metadata()
            .row_groups()
            .iter()
            .map(|g| {
                let lo = int_bounds(g, start).map_or(i64::MIN, |b| b.0);
                let hi = int_bounds(g, end).map_or(i64::MAX, |b| b.1);
                (lo, hi)
            })
            .collect();
        let seqnames = at("seqnames")?;
        let chromosomes =
            metadata.metadata().row_groups().iter().map(|g| text_bounds(g, seqnames)).collect();
        Ok(Coverage {
            path: path.into(),
            metadata,
            bounds,
            chromosomes,
            samples: samples.ids.iter().enumerate().map(|(i, s)| (s.clone(), i as u32)).collect(),
            cache: Mutex::new(VecDeque::new()),
        })
    }

    /// Calls `f(sample, start, end, score)` for the intervals that overlap the region. (The R filter
    /// lost the intervals that end on the first base.)
    pub fn for_each(&self, chromosome: &str, region: Range, mut f: impl FnMut(usize, i64, i64, f64)) -> Result<()> {
        for (g, &(lo, hi)) in self.bounds.iter().enumerate() {
            if hi < region.0 || lo > region.1 {
                continue;
            }
            // Without this, a whole-genome file is read at the same position of every chromosome
            if self.chromosomes[g].as_ref().is_some_and(|(a, b)| chromosome < a.as_str() || chromosome > b.as_str()) {
                continue;
            }
            let slot = self.slot(g);
            let group = slot
                .get_or_init(|| self.read(g).map_err(|e| format!("{e:#}")))
                .as_ref()
                .map_err(|e| anyhow!("{}: {e}", self.path.display()))?;
            let Some(chr) = group.chromosomes.iter().position(|c| c == chromosome) else { continue };
            for i in 0..group.start.len() {
                let (start, end) = (group.start[i] as i64, group.end[i] as i64);
                if end >= region.0 && start <= region.1 && group.sample[i] != u32::MAX && group.chromosome[i] == chr as i32 {
                    f(group.sample[i] as usize, start, end, group.score[i]);
                }
            }
        }
        Ok(())
    }

    fn slot(&self, g: usize) -> Slot {
        let mut cache = self.cache.lock().unwrap();
        let entry = match cache.iter().position(|(k, _)| *k == g) {
            Some(i) => cache.remove(i).unwrap(),
            None => (g, Slot::default()),
        };
        cache.push_front(entry.clone());
        cache.truncate(CACHED_GROUPS);
        entry.1
    }

    fn read(&self, g: usize) -> Result<CoverageGroup> {
        let builder = ParquetRecordBatchReaderBuilder::new_with_metadata(File::open(&self.path)?, self.metadata.clone());
        let mask = ProjectionMask::columns(builder.parquet_schema(), ["seqnames", "start", "end", "score", "sample_id"]);
        let rows = builder.metadata().row_group(g).num_rows() as usize;
        let mut out = CoverageGroup {
            chromosomes: vec![],
            chromosome: Vec::with_capacity(rows),
            start: Vec::with_capacity(rows),
            end: Vec::with_capacity(rows),
            score: Vec::with_capacity(rows),
            sample: Vec::with_capacity(rows),
        };
        for batch in builder.with_projection(mask).with_row_groups(vec![g]).with_batch_size(65536).build()? {
            let batch = batch?;
            let int = |name| -> Result<Int32Array> {
                Ok(column(&batch, name, &DataType::Int32)?.as_primitive::<Int32Type>().clone())
            };
            out.start.extend_from_slice(int("start")?.values());
            out.end.extend_from_slice(int("end")?.values());
            out.score.extend_from_slice(floats(&batch, "score")?.values());
            let seq = batch.column_by_name("seqnames").unwrap().as_dictionary::<Int32Type>();
            let codes: Vec<i32> = seq
                .values()
                .as_string::<i32>()
                .iter()
                .map(|name| {
                    let name = name.unwrap_or("");
                    let at = out.chromosomes.iter().position(|c| c == name).unwrap_or_else(|| {
                        out.chromosomes.push(name.into());
                        out.chromosomes.len() - 1
                    });
                    at as i32
                })
                .collect();
            out.chromosome.extend(seq.keys().values().iter().map(|&k| codes[k as usize]));
            let sample = batch.column_by_name("sample_id").unwrap().as_dictionary::<Int32Type>();
            let codes: Vec<u32> = sample
                .values()
                .as_string::<i32>()
                .iter()
                .map(|s| s.and_then(|s| self.samples.get(s)).copied().unwrap_or(u32::MAX))
                .collect();
            out.sample.extend(sample.keys().values().iter().map(|&k| codes[k as usize]));
        }
        Ok(out)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn statistics_come_from_all_overlapping_files() {
        let stat = |id: &str, beta| Stat {
            trait_id: id.into(),
            chromosome: "1".into(),
            pvalue: 0.1,
            beta,
            se: 0.1,
            maf: 0.2,
            has_rsid: true,
        };
        let file = |stats: Vec<Stat>| {
            let index = StatIndex::from([(("v".to_string(), "g".to_string()), stats)]);
            (OnceLock::from(Ok(index)), HashSet::new(), HashSet::new())
        };
        let paths = [PathBuf::from("a"), PathBuf::from("b")];
        let files = HashMap::from([
            (paths[0].clone(), file(vec![stat("t2", 2.0)])),
            (paths[1].clone(), file(vec![stat("t1", 1.0), stat("t2", 2.0)])),
        ]);
        let found = SumStats { files }.lookup(&paths, "v", "g").unwrap();
        let found: Vec<_> = found.iter().map(|s| (s.trait_id.as_str(), s.beta)).collect();
        assert_eq!(found, [("t1", 1.0), ("t2", 2.0)]);
    }
}
