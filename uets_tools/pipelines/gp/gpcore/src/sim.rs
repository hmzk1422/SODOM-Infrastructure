use serde::{Deserialize, Serialize};

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Metric {
    Pearson,
    Spearman,
    Info,
    Mixed,
}

impl Default for Metric {
    fn default() -> Self {
        Self::Mixed
    }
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

fn ranks(values: &[f64]) -> Vec<f64> {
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

pub fn variance(values: &[f64]) -> f64 {
    let finite: Vec<f64> = values.iter().copied().filter(|value| value.is_finite()).collect();
    if finite.len() < 2 {
        return 0.0;
    }
    let mean = finite.iter().sum::<f64>() / finite.len() as f64;
    finite.iter().map(|value| (value - mean) * (value - mean)).sum::<f64>()
        / finite.len() as f64
}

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
    let mut kept: Vec<usize> = Vec::new();
    for column in 0..values.len() {
        let candidate: Vec<f64> = values[column].iter().take(sample).copied().collect();
        let redundant = kept.iter().any(|&previous| {
            let prior: Vec<f64> = values[previous].iter().take(sample).copied().collect();
            let correlation = match metric {
                "spearman" => spearman(&candidate, &prior),
                _ => pearson(&candidate, &prior),
            };
            correlation.map(|value| value.abs() >= threshold).unwrap_or(false)
        });
        if !redundant {
            kept.push(column);
        }
    }
    kept
}
