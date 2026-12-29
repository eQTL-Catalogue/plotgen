//! The four parquet blobs of a plot, and the sqlite file that holds them.

use crate::io::Signal;
use anyhow::{Context, Result};
use arrow::array::{ArrayRef, Float64Array, Int64Array, NullArray, RecordBatch, StringArray};
use arrow::datatypes::{Field, Schema};
use parquet::arrow::ArrowWriter;
use parquet::basic::{BrotliLevel, Compression};
use parquet::file::properties::{WriterProperties, WriterVersion};
use rusqlite::{params, Connection};
use std::path::Path;
use std::sync::Arc;

#[derive(Default)]
pub struct TxStructure {
    pub ids: Vec<String>,
    pub start: Vec<i64>,
    pub end: Vec<i64>,
    pub ranks: Vec<i64>,
    pub feature: Vec<&'static str>,
    pub exon_index: Vec<Option<i64>>,
}

#[derive(Default)]
pub struct ExonStats {
    pub ids: Vec<String>,
    pub beta: Vec<f64>,
    pub ci: Vec<f64>,
    pub p_fdr: Vec<f64>,
}

#[derive(Default)]
pub struct BoxPlot {
    pub ids: Vec<String>,
    pub pvalue: Vec<f64>,
    pub beta: Vec<f64>,
    pub se: Vec<f64>,
    pub maf: Vec<f64>,
    pub variant: Vec<String>,
    pub genotype: Vec<&'static str>,
    pub norm: Vec<f64>,
    pub tpm: Vec<f64>,
}

pub struct Plot {
    pub cs_id: String,
    pub trait_id: String,
    pub variant: String,
    pub gene_id: String,
    pub gene_name: String,
    pub x_limit: i64,
    pub y_limit: f64,
    pub tx_structure: Vec<u8>,
    pub coverage: Vec<u8>,
    pub exon_stats: Option<Vec<u8>>,
    pub box_plot: Vec<u8>,
    /// What is missing in the plot; goes to the problems file, not to the sqlite.
    pub incomplete: Vec<String>,
}

/// Lists the credible sets without a plot ("skipped") and the plots with missing parts ("incomplete").
/// Written for every dataset, with only the header when there are none.
pub fn write_problems(path: &Path, dataset_id: &str, problems: &[(&Signal, &str, String)]) -> Result<()> {
    let mut text = String::from("dataset_id\tcredible_set_id\tmolecular_trait_id\tvariant\tstatus\treason\n");
    for (s, status, reason) in problems {
        text += &format!("{dataset_id}\t{}\t{}\t{}\t{status}\t{reason}\n", s.cs_id, s.trait_id, s.variant);
    }
    std::fs::write(path, text).with_context(|| format!("cannot write {}", path.display()))
}

/// pyarrow stores a column without any value with type `null`.
fn int(v: Vec<Option<i64>>) -> ArrayRef {
    if v.iter().all(Option::is_none) { Arc::new(NullArray::new(v.len())) } else { Arc::new(Int64Array::from(v)) }
}

fn ints(v: &[i64]) -> ArrayRef {
    int(v.iter().copied().map(Some).collect())
}

fn floats(v: &[f64]) -> ArrayRef {
    if v.is_empty() { Arc::new(NullArray::new(0)) } else { Arc::new(Float64Array::from(v.to_vec())) }
}

fn text<S: AsRef<str>>(v: &[S]) -> ArrayRef {
    if v.is_empty() { Arc::new(NullArray::new(0)) } else { Arc::new(StringArray::from_iter_values(v)) }
}

fn blob(columns: Vec<(&str, ArrayRef)>) -> Result<Vec<u8>> {
    let fields: Vec<Field> = columns.iter().map(|(n, a)| Field::new(*n, a.data_type().clone(), true)).collect();
    let batch = RecordBatch::try_new(Arc::new(Schema::new(fields)), columns.into_iter().map(|c| c.1).collect())?;
    let properties = WriterProperties::builder()
        .set_writer_version(WriterVersion::PARQUET_1_0)
        .set_compression(Compression::BROTLI(BrotliLevel::try_new(8)?))
        .build();
    let mut writer = ArrowWriter::try_new(Vec::new(), batch.schema(), Some(properties))?;
    writer.write(&batch)?;
    Ok(writer.into_inner()?)
}

impl TxStructure {
    pub fn to_blob(&self) -> Result<Vec<u8>> {
        blob(vec![
            ("molecular_trait_ids", text(&self.ids)),
            ("start", ints(&self.start)),
            ("end", ints(&self.end)),
            ("molecular_trait_ranks", ints(&self.ranks)),
            ("feature_type", text(&self.feature)),
            ("exon_index", int(self.exon_index.clone())),
        ])
    }
}

/// Genotype groups without samples get no column.
pub fn coverage_blob(bins: &[i64], groups: &[Option<Vec<f64>>]) -> Result<Vec<u8>> {
    let mut columns = vec![("bins", ints(bins))];
    for (name, group) in ["cov_gt0", "cov_gt1", "cov_gt2"].into_iter().zip(groups) {
        if let Some(values) = group {
            columns.push((name, floats(values)));
        }
    }
    blob(columns)
}

impl ExonStats {
    pub fn to_blob(&self) -> Result<Option<Vec<u8>>> {
        if self.ids.is_empty() {
            return Ok(None);
        }
        let index: Vec<i64> = (1..=self.ids.len() as i64).collect();
        blob(vec![
            ("exon_index", ints(&index)),
            ("molecular_trait_id", text(&self.ids)),
            ("beta", floats(&self.beta)),
            ("ci", floats(&self.ci)),
            ("p_fdr", floats(&self.p_fdr)),
        ])
        .map(Some)
    }
}

impl BoxPlot {
    pub fn to_blob(&self) -> Result<Vec<u8>> {
        blob(vec![
            ("molecular_trait_id", text(&self.ids)),
            ("pvalue", floats(&self.pvalue)),
            ("beta", floats(&self.beta)),
            ("se", floats(&self.se)),
            ("maf", floats(&self.maf)),
            ("variant", text(&self.variant)),
            ("genotype_text", text(&self.genotype)),
            ("norm_exp", floats(&self.norm)),
            ("tpm_exp", floats(&self.tpm)),
        ])
    }
}

const CREATE_MAIN: &str = "CREATE TABLE main
                 (id INTEGER PRIMARY KEY,

                 -- this quadruplet is the pseudokey for this table
                 -- dataset, molecular_trait, variant defines the row
                 -- credible_set is defined by the dataset and molecular_trait, so credible (credible_set, variant) also define the row
                 dataset_id TEXT NOT NULL, -- this duplicates the dataset filename, but I find it's cleaner to have it in the table
                 credible_set_id TEXT NOT NULL,
                 molecular_trait_id TEXT NOT NULL,
                 variant TEXT NOT NULL,

                 -- these are metadata for the API endpoint
                 gene_id TEXT NOT NULL,
                 gene_name TEXT NOT NULL,
                 x_limit INTEGER NOT NULL,
                 y_limit INTEGER NOT NULL,


                 tx_structure_serialized BLOB NOT NULL,
                 coverage_serialized BLOB NOT NULL,
                 nom_exon_cc_serialized BLOB,
                 box_plot_df_serialized BLOB NOT NULL,
                 UNIQUE(gene_id, molecular_trait_id, variant),
                 UNIQUE(credible_set_id, variant)
                 )";
const CREATE_METADATA: &str = "CREATE TABLE metadata
                    (key TEXT PRIMARY KEY,
                     value TEXT NOT NULL)";

/// Writes next to `path` first and renames, so a failed run leaves no half-written file.
pub fn write_sqlite(path: &Path, dataset_id: &str, plots: &[Plot]) -> Result<()> {
    let temporary = path.with_extension("sqlite.tmp");
    if temporary.exists() {
        std::fs::remove_file(&temporary)?;
    }
    let mut db = Connection::open(&temporary)?;
    let tx = db.transaction()?;
    tx.execute_batch(&format!("{CREATE_MAIN};{CREATE_METADATA};"))?;
    // Same text as Python's datetime.now(UTC).isoformat()
    tx.execute(
        "INSERT INTO metadata VALUES ('database_generated_utc', strftime('%Y-%m-%dT%H:%M:%f', 'now') || '000+00:00')",
        [],
    )?;
    {
        let mut insert = tx.prepare(
            "INSERT INTO main (dataset_id, credible_set_id, gene_id, molecular_trait_id, variant, gene_name, x_limit,
             y_limit, tx_structure_serialized, coverage_serialized, nom_exon_cc_serialized, box_plot_df_serialized)
             VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
        )?;
        for p in plots {
            insert
                .execute(params![
                    dataset_id, p.cs_id, p.gene_id, p.trait_id, p.variant, p.gene_name, p.x_limit, p.y_limit,
                    p.tx_structure, p.coverage, p.exon_stats, p.box_plot
                ])
                .with_context(|| format!("cannot store {} {}", p.cs_id, p.variant))?;
        }
    }
    tx.commit()?;
    db.execute_batch("CREATE INDEX idx_main_gene_pheno_var ON main(gene_id, molecular_trait_id, variant); ANALYZE;")?;
    db.close().map_err(|(_, e)| e)?;
    std::fs::rename(&temporary, path)?;
    Ok(())
}
