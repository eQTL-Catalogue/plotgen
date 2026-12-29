//! What differs between the six R scripts: which exons are drawn, which traits go in the box
//! plot, and where its statistics come from.

use crate::io::*;
use crate::output::{coverage_blob, BoxPlot, ExonStats, Plot, TxStructure};
use crate::rcompat::{factor_ranks, format_round_trip, p_adjust_fdr, CI_VALUE};
use crate::wiggle::{mean_coverage, reduce, Layout, Range};
use anyhow::{anyhow, Context, Result};
use std::collections::{HashMap, HashSet};
use std::path::Path;

#[derive(Debug, Clone, Copy, PartialEq, Eq, clap::ValueEnum)]
pub enum Method {
    Ge,
    Exon,
    Tx,
    Txrev,
    Leafcutter,
    Majiq,
}

/// One row of the phenotype metadata, reduced to what the method needs.
pub struct Phenotype {
    pub id: String,
    pub chromosome: String,
    pub strand: char,
    /// Intron coordinates (leafcutter and majiq).
    pub intron: Range,
}

/// Phenotypes in file order, by the column the method groups on.
pub type Phenotypes = HashMap<String, Vec<Phenotype>>;

pub fn read_phenotypes(method: Method, path: &Path) -> Result<Phenotypes> {
    let mut out = Phenotypes::new();
    let strand = |s: &str| if s == "1" { '+' } else { '-' };
    let mut add = |key: String, p: Phenotype| out.entry(key).or_default().push(p);
    match method {
        Method::Ge => {}
        Method::Exon | Method::Tx | Method::Txrev => {
            let key = if method == Method::Exon { "group_id" } else { "quant_id" };
            for [key, id, chromosome, s] in read_tsv(path, [key, "phenotype_id", "chromosome", "strand"])? {
                add(key, Phenotype { id, chromosome, strand: strand(&s), intron: (0, 0) });
            }
        }
        Method::Leafcutter => {
            let columns = ["group_id", "phenotype_id", "chromosome", "strand", "intron_start", "intron_end"];
            for [key, id, chromosome, s, a, b] in read_tsv(path, columns)? {
                add(key, Phenotype { id, chromosome, strand: strand(&s), intron: (a.parse()?, b.parse()?) });
            }
        }
        Method::Majiq => {
            let columns = ["quant_id", "intron_id", "chromosome", "strand", "junction_coord"];
            for [key, id, chromosome, s, junction] in read_tsv(path, columns)? {
                let (a, b) = junction.split_once('-').ok_or_else(|| anyhow!("bad junction_coord {junction}"))?;
                add(key, Phenotype { id, chromosome, strand: strand(&s), intron: (a.parse()?, b.parse()?) });
            }
        }
    }
    Ok(out)
}

pub struct Inputs {
    pub method: Method,
    pub samples: Samples,
    pub genotypes: Genotypes,
    pub coverage: Coverage,
    /// (gene_id, transcript_id) in file order.
    pub mane: HashMap<String, Vec<String>>,
    pub mane_gtf: HashMap<String, Transcript>,
    /// Transcripts of the quantification itself (tx and txrev).
    pub own_gtf: HashMap<String, Transcript>,
    pub phenotypes: Phenotypes,
    /// `None` for ge, which has no box plots.
    pub matrices: Option<(Matrix, Matrix)>,
    /// Gene ids of all signals; exon and txrev only keep matrix rows of these genes.
    pub signal_genes: HashSet<String>,
    pub sumstats: SumStats,
    /// Share of the coverage positions to store; 1 stores all.
    pub plot_fraction: f64,
}

/// A named set of exons, drawn as one line of the transcript panel.
#[derive(Clone)]
struct Track {
    name: String,
    chromosome: String,
    strand: char,
    exons: Vec<Range>,
}

/// Why a signal has no plot. It is listed in the problems file.
pub type Skipped = String;

impl Inputs {
    fn exon_stats(&self, s: &Signal) -> Result<Vec<Stat>> {
        self.sumstats.lookup(&s.exon_sumstats, &s.variant, &s.gene_id)
    }

    fn mane_tracks(&self, gene_id: &str) -> Vec<Track> {
        self.mane
            .get(gene_id)
            .into_iter()
            .flatten()
            .filter_map(|id| {
                let t = self.mane_gtf.get(id)?;
                let name = format!("GENE:{}:{id}", t.gene_name.as_deref().unwrap_or("NA"));
                Some(track(name, t))
            })
            .collect()
    }

    /// Exons to draw, and the ones to highlight as "cds".
    fn tracks(&self, s: &Signal, gene: Option<Track>) -> Result<(Vec<Track>, Vec<Track>), Skipped> {
        let group = |key: &str| self.phenotypes.get(key).map_or(&[][..], Vec::as_slice);
        let own = |id: &str| self.own_gtf.get(id).map(|t| track(id.to_string(), t));
        let mane = self.mane_tracks(&s.gene_id);
        let (mut exons, mut cds) = match self.method {
            Method::Ge => (vec![], vec![]),
            Method::Exon => {
                let gene = gene.as_ref().ok_or("no exon summary statistics")?;
                let exon = exon_coordinates(&s.trait_id);
                let highlighted = gene.exons.iter().any(|e| Some(*e) == exon);
                let cds = highlighted.then(|| Track { exons: exon.into_iter().collect(), ..gene.clone() });
                (vec![], cds.into_iter().collect())
            }
            Method::Tx | Method::Txrev => {
                let exons = group(&s.quant_id).iter().filter_map(|p| own(&p.id)).collect();
                (exons, own(&s.trait_id).into_iter().collect())
            }
            Method::Leafcutter => {
                let all = pseudo_exons(group(&s.group_id), 50);
                let cds = all.iter().filter(|t| t.name == s.trait_id).cloned().collect();
                (all, cds)
            }
            Method::Majiq => {
                let cluster = group(majiq_quant_id(&s.trait_id));
                if cluster.iter().any(|p| p.id.contains("intron")) {
                    return Err("the cluster has a retained intron".into());
                }
                let all = pseudo_exons(cluster, 10);
                // The tracks are named `junction:<start>-<end>`, the trait is `<cluster>:<start>-<end>`
                let junction = |id: &str| id.rsplit(':').next().map(String::from);
                let cds = all.iter().filter(|t| junction(&t.name) == junction(&s.trait_id)).cloned().collect();
                (all, cds)
            }
        };
        if self.method == Method::Majiq {
            exons.extend(mane.iter().cloned());
            exons.extend(gene);
        } else {
            exons.extend(gene);
            exons.extend(mane.iter().cloned());
        }
        cds.extend(mane);
        Ok((exons, cds))
    }

    pub fn plot(&self, s: &Signal) -> Result<Result<Plot, Skipped>> {
        let Some(genotypes) = self.genotypes.get(&s.variant) else {
            return Ok(Err("variant is not in the VCF".into()));
        };
        let Some(strand) = s.strand else {
            return Ok(Err("trait is not in the phenotype metadata".into()));
        };
        let exon_stats = self.exon_stats(s)?;
        let gene = gene_track(s, strand, &exon_stats)?;
        let (exons, cds) = match self.tracks(s, gene) {
            Ok(t) => t,
            Err(reason) => return Ok(Err(reason)),
        };

        // Coverage
        let Some(first) = exons.first() else { return Ok(Err("no exons to plot".into())) };
        if exons.iter().any(|t| t.chromosome != first.chromosome || t.strand != first.strand) {
            return Ok(Err("exons on different chromosomes or strands".into()));
        }
        let layout = Layout::new(&reduce(exons.iter().flat_map(|t| t.exons.iter().copied()).collect()));
        let Some(means) =
            mean_coverage(&self.coverage, &first.chromosome, &layout, &self.samples.scaling, genotypes)?
        else {
            return Ok(Err("a sample has no coverage rows in the region".into()));
        };
        let drawn: Vec<Range> = exons.iter().flat_map(|t| &t.exons).map(|&e| layout.translate(e)).collect();
        let kept = layout.sample_bins(&drawn, self.plot_fraction, &format!("{} {}", s.cs_id, s.variant));
        let bins: Vec<i64> = kept.iter().map(|&i| layout.bins[i]).collect();
        let means = means.0.map(|group| group.map(|values| kept.iter().map(|&i| values[i]).collect::<Vec<f64>>()));
        let y_limit = means.iter().flatten().flatten().copied().fold(f64::NEG_INFINITY, f64::max);
        if !y_limit.is_finite() {
            return Ok(Err("no coverage values".into()));
        }
        let mut incomplete = self.not_drawn(s, &exon_stats, &cds);
        let unknown = genotypes.iter().filter(|&&g| g > 2).count();
        if unknown > 0 {
            incomplete.push(format!("{unknown} samples have no genotype for the variant"));
        }

        // Box plot
        let box_plot = match &self.matrices {
            None => BoxPlot::default(),
            Some((norm, tpm)) => {
                let stats = match self.method {
                    Method::Exon => exon_stats.clone(),
                    _ => self.sumstats.lookup(&s.sumstats, &s.variant, &s.gene_id)?,
                };
                let rows = self.box_rows(s, norm, tpm);
                if self.method == Method::Majiq && rows.is_empty() {
                    return Ok(Err("no expression values".into()));
                }
                let box_plot = box_plot(s, rows, genotypes, &stats);
                match box_plot.ids.iter().position(|id| *id == s.trait_id) {
                    None => incomplete.push("no box plot of the trait: no expression values".into()),
                    Some(i) if [&box_plot.pvalue, &box_plot.beta, &box_plot.se].iter().any(|v| v[i].is_nan()) => {
                        incomplete.push("no summary statistics of the trait in the box plot".into())
                    }
                    _ => {}
                }
                box_plot
            }
        };

        Ok(Ok(Plot {
            cs_id: s.cs_id.clone(),
            trait_id: s.trait_id.clone(),
            variant: s.variant.clone(),
            gene_id: s.gene_id.clone(),
            gene_name: s.gene_name.clone(),
            x_limit: layout.x_limit,
            y_limit,
            tx_structure: tx_structure(&exons, &cds, &layout, &s.gene_name)?.to_blob()?,
            coverage: coverage_blob(&bins, &means[..3])?,
            exon_stats: exon_table(&exon_stats).to_blob()?,
            box_plot: box_plot.to_blob()?,
            incomplete,
        }))
    }

    /// What is missing in the transcript panel.
    fn not_drawn(&self, s: &Signal, exon_stats: &[Stat], cds: &[Track]) -> Vec<String> {
        let mut out = vec![];
        if exon_stats.is_empty() {
            out.push("no exon summary statistics for the gene".to_string());
        }
        let mane = self.mane.get(&s.gene_id).into_iter().flatten().filter(|id| !self.mane_gtf.contains_key(*id));
        out.extend(mane.map(|id| format!("MANE transcript {id} is not in the annotation file")));
        if matches!(self.method, Method::Tx | Method::Txrev) {
            let group = self.phenotypes.get(&s.quant_id).into_iter().flatten();
            let missing = group.filter(|p| !self.own_gtf.contains_key(&p.id));
            out.extend(missing.map(|p| format!("transcript {} is not in the annotation file", p.id)));
        }
        // The other highlighted tracks are the MANE transcripts
        let drawn_mane = self.mane_tracks(&s.gene_id).len();
        if self.method != Method::Ge && cds.len() == drawn_mane {
            out.push("the trait is not highlighted: its exon or intron is not in the plot".to_string());
        }
        out
    }

    /// (trait, normalised values, TPM values) of the traits shown in the box plot.
    fn box_rows(&self, s: &Signal, norm: &Matrix, tpm: &Matrix) -> Vec<BoxRow> {
        if self.method == Method::Majiq {
            // The R code turns the filtered matrix into text, so values keep about 7 digits and
            // the number of decimals is shared by the traits of a sample
            let quant_id = majiq_quant_id(&s.trait_id);
            let table = |m: &Matrix| -> (Vec<String>, Vec<Vec<f64>>) {
                let mut seen = HashSet::new();
                let ids: Vec<String> = m
                    .ids
                    .iter()
                    .filter(|id| majiq_quant_id(id) == quant_id && seen.insert(id.as_str()))
                    .cloned()
                    .collect();
                let mut rows: Vec<Vec<f64>> = ids.iter().map(|id| m.row(id).unwrap().to_vec()).collect();
                for sample in 0..self.samples.ids.len() {
                    let column: Vec<f64> = rows.iter().map(|r| r[sample]).collect();
                    for (row, v) in rows.iter_mut().zip(format_round_trip(&column)) {
                        row[sample] = v;
                    }
                }
                (ids, rows)
            };
            let (tpm_ids, tpm_rows) = table(tpm);
            let tpm_rows: HashMap<String, Vec<f64>> = tpm_ids.into_iter().zip(tpm_rows).collect();
            let (ids, rows) = table(norm);
            return ids
                .into_iter()
                .zip(rows)
                .filter_map(|(id, n)| Some(BoxRow { tpm: tpm_rows.get(&id)?.clone(), norm: n, id }))
                .collect();
        }
        let key = match self.method {
            Method::Exon | Method::Leafcutter => &s.group_id,
            _ => &s.quant_id,
        };
        let known_gene = |id: &str| match self.method {
            Method::Exon | Method::Txrev => {
                id.split_once('.').is_some_and(|(gene, _)| self.signal_genes.contains(gene))
            }
            _ => true,
        };
        let mut seen = HashSet::new();
        self.phenotypes
            .get(key)
            .into_iter()
            .flatten()
            .filter(|p| known_gene(&p.id) && seen.insert(p.id.as_str()))
            .filter_map(|p| {
                Some(BoxRow { id: p.id.clone(), norm: norm.row(&p.id)?.to_vec(), tpm: tpm.row(&p.id)?.to_vec() })
            })
            .collect()
    }
}

struct BoxRow {
    id: String,
    norm: Vec<f64>,
    tpm: Vec<f64>,
}

fn track(name: String, t: &Transcript) -> Track {
    Track { name, chromosome: t.chromosome.clone(), strand: t.strand, exons: t.exons.clone() }
}

/// Everything before the last `:` of a majiq trait.
fn majiq_quant_id(trait_id: &str) -> &str {
    trait_id.rsplit_once(':').map_or("", |(q, _)| q)
}

/// `<gene>_<chr>_<start>_<end>`
fn exon_coordinates(trait_id: &str) -> Option<Range> {
    let (rest, end) = trait_id.rsplit_once('_')?;
    let (_, start) = rest.rsplit_once('_')?;
    Some((start.parse().ok()?, end.parse().ok()?))
}

/// The `GENE:<name>` track: all exons with summary statistics for this variant.
fn gene_track(s: &Signal, strand: char, stats: &[Stat]) -> Result<Option<Track>> {
    let Some(first) = stats.first() else { return Ok(None) };
    let exons = stats
        .iter()
        .map(|e| exon_coordinates(&e.trait_id).with_context(|| format!("bad exon id {}", e.trait_id)))
        .collect::<Result<_>>()?;
    Ok(Some(Track {
        name: format!("GENE:{}", s.gene_name),
        chromosome: first.chromosome.clone(),
        strand,
        exons,
    }))
}

/// Two short exons around every intron. Introns listed more than once share one track.
fn pseudo_exons(introns: &[Phenotype], length: i64) -> Vec<Track> {
    let mut out: Vec<Track> = vec![];
    for p in introns {
        if out.iter().any(|t| t.name == p.id) {
            continue;
        }
        let same = || introns.iter().filter(|q| q.id == p.id).map(|q| q.intron);
        let exons = same().map(|i| (i.0 - length, i.0)).chain(same().map(|i| (i.1, i.1 + length))).collect();
        out.push(Track { name: p.id.clone(), chromosome: p.chromosome.clone(), strand: p.strand, exons });
    }
    out
}

fn tx_structure(exons: &[Track], cds: &[Track], layout: &Layout, gene_name: &str) -> Result<TxStructure> {
    let names: Vec<String> = exons.iter().map(|t| t.name.clone()).collect();
    let ranks: HashMap<&String, i64> = names.iter().zip(factor_ranks(&names)).collect();
    let gene = format!("GENE:{gene_name}");
    let mut out = TxStructure::default();
    let mut index = 0;
    for (tracks, feature) in [(exons, "exon"), (cds, "cds")] {
        for t in tracks {
            let rank = *ranks.get(&t.name).with_context(|| format!("{} is highlighted but not drawn", t.name))?;
            for &e in &t.exons {
                let (start, end) = layout.translate(e);
                out.ids.push(t.name.clone());
                out.start.push(start);
                out.end.push(end);
                out.ranks.push(rank);
                out.feature.push(feature);
                // Counts on over the exon rows and then the cds rows of the gene track
                out.exon_index.push((t.name == gene).then(|| {
                    index += 1;
                    index
                }));
            }
        }
    }
    Ok(out)
}

fn exon_table(stats: &[Stat]) -> ExonStats {
    ExonStats {
        ids: stats.iter().map(|e| e.trait_id.clone()).collect(),
        beta: stats.iter().map(|e| e.beta).collect(),
        ci: stats.iter().map(|e| CI_VALUE * e.se).collect(),
        p_fdr: p_adjust_fdr(&stats.iter().map(|e| e.pvalue).collect::<Vec<_>>()),
    }
}

fn box_plot(
    s: &Signal,
    mut rows: Vec<BoxRow>,
    genotypes: &[usize],
    stats: &[Stat],
) -> BoxPlot {
    rows.sort_by(|a, b| a.id.cmp(&b.id));
    let mut out = BoxPlot::default();
    for row in rows {
        let stat = stats.iter().find(|e| e.trait_id == row.id);
        let value = |f: fn(&Stat) -> f64| stat.map_or(f64::NAN, f);
        for (group, text) in ["genotype_0", "genotype_1", "genotype_2"].into_iter().enumerate() {
            let mut points: Vec<(f64, f64)> = (0..genotypes.len())
                .filter(|&i| genotypes[i] == group)
                .map(|i| (row.norm[i], row.tpm[i]))
                .filter(|(n, t)| !n.is_nan() && !t.is_nan())
                .collect();
            // Sorted, so that the order doesn't give away the samples
            points.sort_by(|a, b| a.0.total_cmp(&b.0).then(a.1.total_cmp(&b.1)));
            for (n, t) in points {
                out.ids.push(row.id.clone());
                out.pvalue.push(value(|e| e.pvalue));
                out.beta.push(value(|e| e.beta));
                out.se.push(value(|e| e.se));
                out.maf.push(value(|e| e.maf));
                out.variant.push(s.variant.clone());
                out.genotype.push(text);
                out.norm.push(n);
                out.tpm.push(t);
            }
        }
    }
    out
}
