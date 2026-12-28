//! Small pieces of R behaviour that affect the output.

/// `-qnorm((1 - 0.95) / 2)`
pub const CI_VALUE: f64 = 1.959963984540054;

/// `p.adjust(p, method = "fdr")`; NaN is treated as NA and left out of `n`.
pub fn p_adjust_fdr(p: &[f64]) -> Vec<f64> {
    let mut order: Vec<usize> = (0..p.len()).filter(|&i| !p[i].is_nan()).collect();
    order.sort_by(|&a, &b| p[b].total_cmp(&p[a]));
    let n = order.len() as f64;
    let mut out = vec![f64::NAN; p.len()];
    let mut running = f64::INFINITY;
    for (rank, &i) in order.iter().enumerate() {
        running = running.min(n / (n - rank as f64) * p[i]);
        out[i] = running.min(1.0);
    }
    out
}

/// `as.numeric(format(x))` with the default 7 significant digits. `format` picks one number of
/// decimals for the whole vector, so the rounding of a value depends on the others.
pub fn format_round_trip(x: &[f64]) -> Vec<f64> {
    const DIGITS: usize = 7;
    let (mut neg, mut right, mut left_width) = (0i32, 0i32, 1i32);
    let (mut max_sig, mut wide_exponent) = (1i32, false);
    for &v in x.iter().filter(|v| v.is_finite()) {
        let (power, sig) = if v == 0.0 { (0, 1) } else { sig_digits(v.abs(), DIGITS) };
        let is_neg = i32::from(v < 0.0);
        neg = neg.max(is_neg);
        right = right.max(sig - power - 1);
        left_width = left_width.max(is_neg + (power + 1).max(1));
        max_sig = max_sig.max(sig);
        wide_exponent |= power.abs() >= 100;
    }
    let fixed_width = left_width + right + i32::from(right > 0);
    let sci_width = neg + max_sig + i32::from(max_sig > 1) + if wide_exponent { 5 } else { 4 };
    x.iter()
        .map(|&v| {
            if !v.is_finite() {
                v
            } else if fixed_width <= sci_width {
                format!("{:.*}", right as usize, v).parse().unwrap()
            } else {
                format!("{:.*e}", (max_sig - 1) as usize, v).parse().unwrap()
            }
        })
        .collect()
}

/// Decimal exponent, and number of significant digits after dropping trailing zeros.
fn sig_digits(v: f64, digits: usize) -> (i32, i32) {
    let s = format!("{:.*e}", digits - 1, v);
    let (mantissa, exponent) = s.split_once('e').unwrap();
    let kept = mantissa.trim_end_matches('0').bytes().filter(u8::is_ascii_digit).count();
    (exponent.parse().unwrap(), kept.max(1) as i32)
}

/// 1-based `factor()` rank of each name. `sort()` in R follows the locale; the reference is
/// consistent with plain byte order (checked by the comparison script).
pub fn factor_ranks(names: &[String]) -> Vec<i64> {
    let mut levels: Vec<&String> = names.iter().collect();
    levels.sort();
    levels.dedup();
    names.iter().map(|n| levels.binary_search(&n).unwrap() as i64 + 1).collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn fdr_matches_r() {
        let got = p_adjust_fdr(&[0.01, 0.04, 0.03, f64::NAN, 0.5]);
        for (g, e) in got.iter().zip([0.04, 0.16 / 3.0, 0.16 / 3.0, f64::NAN, 0.5]) {
            assert!((g - e).abs() < 1e-15 || (g.is_nan() && e.is_nan()), "{got:?}");
        }
    }

    #[test]
    fn format_uses_common_decimals() {
        assert_eq!(format_round_trip(&[0.123456789, 12.3456789]), [0.1234568, 12.3456789]);
        assert_eq!(format_round_trip(&[1.23456789]), [1.234568]);
        assert_eq!(format_round_trip(&[1.23456789e-10, 1.0]), [1.234568e-10, 1.0]);
    }
}
