//! The parts of wiggleplotr's `extractCoverageData` that reach the plot files.

use crate::io::Coverage;
use anyhow::Result;

pub const FLANK: i64 = 50;
pub const INTRON: i64 = 50;

/// Closed interval, 1-based.
pub type Range = (i64, i64);

/// `IRanges::reduce`: merges overlapping and adjacent ranges.
pub fn reduce(mut ranges: Vec<Range>) -> Vec<Range> {
    ranges.sort_unstable();
    let mut out: Vec<Range> = Vec::new();
    for (s, e) in ranges {
        match out.last_mut() {
            Some(last) if s <= last.1 + 1 => last.1 = last.1.max(e),
            _ => out.push((s, e)),
        }
    }
    out
}

/// A stretch of the region (one intron or one joint exon) and where it lands on the plot.
struct Segment {
    old: Range,
    new_start: i64,
    /// Bases per bin.
    step: i64,
    /// Index of the first bin of this segment in the output arrays.
    first: usize,
}

pub struct Layout {
    segments: Vec<Segment>,
    /// Plot coordinate of each bin.
    pub bins: Vec<i64>,
    /// Number of bases averaged in each bin.
    widths: Vec<f64>,
    pub region: Range,
    /// `max(limits)`: end of the last shortened intron.
    pub x_limit: i64,
}

impl Layout {
    /// Shortens every intron (and both flanks) to 50 bins. An intron shorter than 50 bases still
    /// takes 50 plot positions, but only its first `width` positions have a bin.
    pub fn new(joint_exons: &[Range]) -> Layout {
        let region = (joint_exons[0].0 - FLANK, joint_exons[joint_exons.len() - 1].1 + FLANK);
        let mut l = Layout { segments: vec![], bins: vec![], widths: vec![], region, x_limit: 0 };
        let (mut old, mut new) = (region.0, 1);
        for &(start, end) in joint_exons {
            l.push((old, start - 1), new, INTRON);
            l.push((start, end), new + INTRON, end - start + 1);
            new += INTRON + end - start + 1;
            old = end + 1;
        }
        l.push((old, region.1), new, INTRON);
        l.x_limit = new + INTRON - 1;
        l
    }

    fn push(&mut self, old: Range, new_start: i64, new_width: i64) {
        let width = old.1 - old.0 + 1;
        let step = (width + new_width - 1) / new_width;
        self.segments.push(Segment { old, new_start, step, first: self.bins.len() });
        for k in 0..(width + step - 1) / step {
            self.bins.push(new_start + k);
            self.widths.push(step.min(width - k * step) as f64);
        }
    }

    /// `translateExonCoordinates`: `r` must start inside a joint exon.
    pub fn translate(&self, r: Range) -> Range {
        let i = self.segments.partition_point(|s| s.old.1 < r.0);
        let s = &self.segments[i];
        let start = r.0 - s.old.0 + s.new_start;
        (start, start + r.1 - r.0)
    }

    /// `subsamplePoints`: indices of the bins to store. These are a random `fraction` of the plot
    /// positions, and the start and end of every exon (in plot coordinates) with the positions 3
    /// before and after them. Unlike in R, the same `seed` always gives the same bins.
    pub fn sample_bins(&self, exons: &[Range], fraction: f64, seed: &str) -> Vec<usize> {
        if fraction >= 1.0 {
            return (0..self.bins.len()).collect();
        }
        let length = (self.x_limit - 1) as usize;
        let mut positions: Vec<i64> = (1..=length as i64).collect();
        let mut state = seed.bytes().fold(0xcbf2_9ce4_8422_2325, |h, b| (h ^ b as u64).wrapping_mul(0x100_0000_01b3));
        let n = (length as f64 * fraction) as usize;
        for i in 0..n {
            let j = i + (split_mix(&mut state) % (length - i) as u64) as usize;
            positions.swap(i, j);
        }
        positions.truncate(n);
        for edge in exons.iter().flat_map(|e| [e.0, e.1]) {
            positions.extend([edge - 3, edge, edge + 3]);
        }
        positions.sort_unstable();
        (0..self.bins.len()).filter(|&i| positions.binary_search(&self.bins[i]).is_ok()).collect()
    }

    /// Adds `score` over the closed interval `start..=end` to a row of bin sums.
    fn add(&self, row: &mut [f64], start: i64, end: i64, score: f64) {
        let (start, end) = (start.max(self.region.0), end.min(self.region.1));
        let from = self.segments.partition_point(|s| s.old.1 < start);
        for s in self.segments[from..].iter().take_while(|s| s.old.0 <= end) {
            let a = start.max(s.old.0) - s.old.0;
            let b = end.min(s.old.1) - s.old.0;
            if s.step == 1 {
                row[s.first + a as usize..=s.first + b as usize].iter_mut().for_each(|v| *v += score);
            } else {
                for k in a / s.step..=b / s.step {
                    let covered = b.min((k + 1) * s.step - 1) - a.max(k * s.step) + 1;
                    row[s.first + k as usize] += score * covered as f64;
                }
            }
        }
    }
}

/// SplitMix64 random number generator.
fn split_mix(state: &mut u64) -> u64 {
    *state = state.wrapping_add(0x9e37_79b9_7f4a_7c15);
    let mut z = *state;
    z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
    z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
    z ^ (z >> 31)
}

/// Mean normalised coverage per bin, one vector per genotype group. A group without samples is
/// `None`. Group 3 holds the samples without a genotype; it only counts towards `y_limit`.
pub struct GroupMeans(pub [Option<Vec<f64>>; 4]);

/// Returns `None` when a sample has no coverage rows in the region (the R code fails there and
/// drops the plot).
pub fn mean_coverage(
    coverage: &Coverage,
    chromosome: &str,
    layout: &Layout,
    scaling: &[f64],
    groups: &[usize],
) -> Result<Option<GroupMeans>> {
    let n_bins = layout.bins.len();
    let mut sums = vec![0.0; scaling.len() * n_bins];
    let mut seen = vec![false; scaling.len()];
    coverage.for_each(chromosome, layout.region, |sample, start, end, score| {
        seen[sample] = true;
        if score != 0.0 {
            layout.add(&mut sums[sample * n_bins..(sample + 1) * n_bins], start, end, score);
        }
    })?;
    if seen.contains(&false) {
        return Ok(None);
    }
    let mut out = [None, None, None, None];
    for (g, slot) in out.iter_mut().enumerate() {
        let members: Vec<usize> = (0..groups.len()).filter(|&s| groups[s] == g).collect();
        if members.is_empty() {
            continue;
        }
        let mut mean = vec![0.0; n_bins];
        for &s in &members {
            let row = &sums[s * n_bins..(s + 1) * n_bins];
            for ((m, v), w) in mean.iter_mut().zip(row).zip(&layout.widths) {
                *m += v / w / scaling[s];
            }
        }
        mean.iter_mut().for_each(|m| *m /= members.len() as f64);
        // A missing scaling factor makes the whole group NA, and NA rows are dropped
        if !mean[0].is_nan() {
            *slot = Some(mean);
        }
    }
    Ok(Some(GroupMeans(out)))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn sampled_bins() {
        let l = Layout::new(&[(1001, 2000)]);
        let kept = l.sample_bins(&[(51, 1050)], 0.2, "a");
        let bins: Vec<i64> = kept.iter().map(|&i| l.bins[i]).collect();
        assert!([48, 51, 54, 1047, 1050, 1053].iter().all(|b| bins.contains(b)));
        assert!((219..=225).contains(&bins.len())); // 20% of 1099 positions and up to 6 edges
        assert_eq!(kept, l.sample_bins(&[(51, 1050)], 0.2, "a"));
        assert_ne!(kept, l.sample_bins(&[(51, 1050)], 0.2, "b"));
        assert_eq!(l.sample_bins(&[], 1.0, "a").len(), l.bins.len());
    }

    #[test]
    fn layout_and_binning() {
        // flank 50, exon 10, intron 20 (kept), exon 5, intron 101 (3 bases a bin), exon 1, flank
        let joint = reduce(vec![(1031, 1035), (1001, 1005), (1006, 1010), (1137, 1137)]);
        assert_eq!(joint, [(1001, 1010), (1031, 1035), (1137, 1137)]);
        let l = Layout::new(&joint);
        assert_eq!(l.region, (951, 1187));
        assert_eq!(l.x_limit, 50 * 4 + 16);
        assert_eq!(l.translate((1003, 1010)), (53, 60));
        assert_eq!(l.translate((1031, 1035)), (111, 115));
        assert_eq!(l.translate((1137, 1137)), (166, 166));
        assert_eq!(l.widths.iter().sum::<f64>(), 237.0);
        let mut row = vec![0.0; l.bins.len()];
        l.add(&mut row, 900, 1300, 2.0);
        assert!(row.iter().zip(&l.widths).all(|(r, w)| r / w == 2.0));
        let mut row = vec![0.0; l.bins.len()];
        l.add(&mut row, 1035, 1040, 1.0);
        assert_eq!(row.iter().sum::<f64>(), 6.0);
    }
}
