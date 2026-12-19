use serde::{Deserialize, Serialize};

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Metric {
    Pearson,
    Spearman,
    Info,
    #[default]
    Mixed,
}

pub fn pearson(left: &[f64], right: &[f64]) -> Option<f64> {
    let mut sum_x = 0.0;
    let mut sum_y = 0.0;
    let mut sum_xx = 0.0;
    let mut sum_yy = 0.0;
    let mut sum_xy = 0.0;
    let mut count = 0usize;
    for (&x, &y) in left.iter().zip(right) {
        if x.is_finite() && y.is_finite() {
            sum_x += x;
            sum_y += y;
            sum_xx += x * x;
            sum_yy += y * y;
            sum_xy += x * y;
            count += 1;
        }
    }
    if count < 2 {
        return None;
    }
    let n = count as f64;
    let covariance = n * sum_xy - sum_x * sum_y;
    let vx = n * sum_xx - sum_x * sum_x;
    let vy = n * sum_yy - sum_y * sum_y;
    if vx <= 1.0e-18 || vy <= 1.0e-18 {
        None
    } else {
        let value = covariance / (vx * vy).sqrt();
        Some(value.clamp(-1.0, 1.0))
    }
}

/// Average (tie-aware) ranks of the finite entries; non-finite entries stay NaN.
pub fn ranks(values: &[f64]) -> Vec<f64> {
    let mut finite: Vec<(usize, f64)> = values
        .iter()
        .enumerate()
        .filter_map(|(index, value)| value.is_finite().then_some((index, *value)))
        .collect();
    finite.sort_by(|a, b| a.1.partial_cmp(&b.1).unwrap_or(std::cmp::Ordering::Equal));
    let mut ranks = vec![f64::NAN; values.len()];
    let mut start = 0usize;
    while start < finite.len() {
        let mut end = start + 1;
        while end < finite.len() && finite[end].1 == finite[start].1 {
            end += 1;
        }
        let rank = (start + end - 1) as f64 / 2.0 + 1.0;
        for item in &finite[start..end] {
            ranks[item.0] = rank;
        }
        start = end;
    }
    ranks
}

pub fn spearman(left: &[f64], right: &[f64]) -> Option<f64> {
    pearson(&ranks(left), &ranks(right))
}

pub fn valid_fraction(values: &[f64]) -> f64 {
    if values.is_empty() {
        return 0.0;
    }
    values.iter().filter(|value| value.is_finite()).count() as f64 / values.len() as f64
}

/// Fraction of ALL rows that are finite AND not sitting on the single most common value.
///
/// `valid_fraction` only asks "is it finite?".  A protected ratio whose denominator is a
/// flat sparse feature is finite everywhere yet equals 0.0 on (say) 97% of rows, so it
/// scores 1.0 on `valid_fraction`.  This metric scores it ~0.03.  For a continuous feature
/// the modal run has length 1 and the two metrics agree.
pub fn informative_fraction(values: &[f64]) -> f64 {
    if values.is_empty() {
        return 0.0;
    }
    let mut finite: Vec<f64> = values
        .iter()
        .copied()
        .filter(|value| value.is_finite())
        .map(|value| value + 0.0) // -0.0 -> +0.0 so both zeros form one run
        .collect();
    if finite.is_empty() {
        return 0.0;
    }
    finite.sort_by(|a, b| a.total_cmp(b));
    let mut longest = 1usize;
    let mut run = 1usize;
    for index in 1..finite.len() {
        if finite[index] == finite[index - 1] {
            run += 1;
            longest = longest.max(run);
        } else {
            run = 1;
        }
    }
    (finite.len() - longest) as f64 / values.len() as f64
}

/// Spearman-style autocorrelation at `lag`: Pearson correlation of the ranks of the
/// series with the ranks of the same series shifted by `lag`.  Rank based, so it is
/// invariant to any strictly increasing transform of the feature (heavy tails are harmless).
pub fn autocorr_rank(values: &[f64], lag: usize) -> Option<f64> {
    if lag == 0 || values.len() < lag + 3 {
        return None;
    }
    let r = ranks(values);
    pearson(&r[..r.len() - lag], &r[lag..])
}

pub fn variance(values: &[f64]) -> f64 {
    let finite: Vec<f64> = values
        .iter()
        .copied()
        .filter(|value| value.is_finite())
        .collect();
    if finite.len() < 2 {
        return 0.0;
    }
    let mean = finite.iter().sum::<f64>() / finite.len() as f64;
    finite
        .iter()
        .map(|value| (value - mean) * (value - mean))
        .sum::<f64>()
        / finite.len() as f64
}

/// Greedy redundancy filter (unchanged semantics: first column always kept, later columns
/// dropped when |corr| >= threshold against any kept column, on the first `max_sample` rows).
/// Ranks are now computed once per column instead of once per PAIR; the arithmetic is
/// identical (spearman == pearson of ranks) so the kept set is bit-for-bit the same as before.
pub fn redundancy_prune(
    values: &[Vec<f64>],
    threshold: f64,
    metric: &str,
    max_sample: usize,
) -> Vec<usize> {
    if values.is_empty() {
        return Vec::new();
    }
    let n = values[0].len();
    let sample = n.min(max_sample);
    let use_rank = metric == "spearman";
    let mut kept: Vec<usize> = Vec::new();
    let mut kept_rep: Vec<Vec<f64>> = Vec::new();
    for (column, value_column) in values.iter().enumerate() {
        let candidate: Vec<f64> = value_column.iter().take(sample).copied().collect();
        let rep = if use_rank {
            ranks(&candidate)
        } else {
            candidate
        };
        let redundant = kept_rep.iter().any(|prior| {
            pearson(&rep, prior)
                .map(|value| value.abs() >= threshold)
                .unwrap_or(false)
        });
        if !redundant {
            kept.push(column);
            kept_rep.push(rep);
        }
    }
    kept
}
