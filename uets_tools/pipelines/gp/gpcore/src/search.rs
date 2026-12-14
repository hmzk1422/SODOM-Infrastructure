//! Terminal selection, bounded candidate generation, scoring, and search.

use crate::expr::{depth, formula, node_count, valid_index, eval_node, Bin, Node, Tmp, Un};
use crate::sim::{Metric, pearson, spearman, valid_fraction, variance};
use rand::{Rng, SeedableRng, rngs::StdRng};
use rayon::prelude::*;
use serde::{Deserialize, Serialize};

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(default)]
pub struct Gate {
    pub kind: String,
    pub min_persistence: f64,
    pub mi_quantile: f64,
    pub mi_rows: usize,
    pub mi_perms: usize,
    pub block: usize,
    pub rows: usize,
    pub lag: usize,
}

impl Default for Gate {
    fn default() -> Self {
        Self {
            kind: "persistence".into(),
            min_persistence: 0.10,
            mi_quantile: 0.99,
            mi_rows: 2_000,
            mi_perms: 100,
            block: 50,
            rows: 20_000,
            lag: 60,
        }
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(default)]
pub struct Cfg {
    pub windows: Vec<u32>,
    pub unary: Vec<String>,
    pub binary: Vec<String>,
    pub temporal: Vec<String>,
    pub partial: bool,
    pub max_height: u32,
    pub max_nesting: u32,
    pub levels: u32,
    pub metric: Metric,
    pub threshold: f64,
    pub candidates_per_level: usize,
    pub max_new_per_level: usize,
    pub max_archive: usize,
    pub evo_generations: u32,
    pub evo_children: usize,
    pub verify_rows: usize,
    pub sig_rows: usize,
    pub bands: usize,
    pub band_bits: usize,
    pub min_valid: f64,
    pub dedupe_terminals: bool,
    pub select_terminals: bool,
    pub warmup: usize,
    pub smooth: usize,
    pub exact_check_max: usize,
    pub exact_reference: bool,
    pub gate: Gate,
    pub seed: u64,
    pub threads: usize,
    pub chunk: usize,
    pub max_depth: u32,
    pub max_nodes: usize,
    pub candidate_budget_per_level: usize,
    pub survivors_per_level: usize,
    pub max_archive_size: usize,
    pub bloat_control: bool,
    pub parsimony_pressure: bool,
    pub prefer_shorter_expressions: bool,
    pub reject_invalid: bool,
    pub reject_constant: bool,
    pub reject_low_variance: bool,
    pub nonlinear_screening: bool,
    pub primary_metric: String,
    pub correlation_threshold: f64,
}

impl Default for Cfg {
    fn default() -> Self {
        Self {
            windows: vec![5, 10, 15, 20],
            unary: ["sin", "abs", "sqrt", "log", "square"]
                .iter()
                .map(|value| value.to_string())
                .collect(),
            binary: ["add", "subtract", "multiply", "divide"]
                .iter()
                .map(|value| value.to_string())
                .collect(),
            temporal: ["lag", "diff", "rolling_mean", "rolling_std"]
                .iter()
                .map(|value| value.to_string())
                .collect(),
            partial: true,
            max_height: 3,
            max_nesting: 2,
            levels: 3,
            metric: Metric::Mixed,
            threshold: 0.90,
            candidates_per_level: 12_000,
            max_new_per_level: 150,
            max_archive: 1_500,
            evo_generations: 0,
            evo_children: 2_000,
            verify_rows: 6_000,
            sig_rows: 512,
            bands: 16,
            band_bits: 8,
            min_valid: 0.8,
            dedupe_terminals: true,
            select_terminals: true,
            warmup: 0,
            smooth: 30,
            exact_check_max: 800,
            exact_reference: false,
            gate: Gate::default(),
            seed: 42,
            threads: 0,
            chunk: 128,
            max_depth: 3,
            max_nodes: 20,
            candidate_budget_per_level: 12_000,
            survivors_per_level: 150,
            max_archive_size: 1_500,
            bloat_control: true,
            parsimony_pressure: true,
            prefer_shorter_expressions: true,
            reject_invalid: true,
            reject_constant: true,
            reject_low_variance: true,
            nonlinear_screening: false,
            primary_metric: "spearman".into(),
            correlation_threshold: 0.90,
        }
    }
}

#[derive(Clone)]
struct Candidate {
    node: Node,
    values: Vec<f64>,
    score: f64,
}

impl Cfg {
    fn validate(&self) -> Result<(), String> {
        if self.levels == 0 {
            return Err("gp levels must be greater than zero".into());
        }
        if self.max_depth == 0 || self.max_depth > 12 {
            return Err("gp max_depth must be between 1 and 12".into());
        }
        if self.max_nodes == 0 {
            return Err("gp max_nodes must be greater than zero".into());
        }
        if self.candidate_budget_per_level == 0 {
            return Err("gp candidate_budget_per_level must be greater than zero".into());
        }
        if !(0.0..=1.0).contains(&self.correlation_threshold) {
            return Err("gp correlation_threshold must be between 0 and 1".into());
        }
        Ok(())
    }

    fn candidate_budget(&self) -> usize {
        if self.candidate_budget_per_level > 0 {
            self.candidate_budget_per_level
        } else {
            self.candidates_per_level
        }
    }

    fn survivor_budget(&self) -> usize {
        if self.survivors_per_level > 0 {
            self.survivors_per_level
        } else {
            self.max_new_per_level
        }
    }

    fn archive_budget(&self) -> usize {
        if self.max_archive_size > 0 {
            self.max_archive_size
        } else {
            self.max_archive
        }
    }
}

fn parse_unary(name: &str) -> Option<Un> {
    match name.to_ascii_lowercase().as_str() {
        "sin" => Some(Un::Sin),
        "cos" => Some(Un::Cos),
        "sqrt" => Some(Un::Sqrt),
        "pow2" | "square" => Some(Un::Pow2),
        "pow3" => Some(Un::Pow3),
        "abs" => Some(Un::Abs),
        "log" | "slog" => Some(Un::Log),
        "neg" => Some(Un::Neg),
        _ => None,
    }
}

fn parse_binary(name: &str) -> Option<Bin> {
    match name.to_ascii_lowercase().as_str() {
        "add" | "+" => Some(Bin::Add),
        "sub" | "subtract" | "-" => Some(Bin::Sub),
        "mul" | "multiply" | "*" => Some(Bin::Mul),
        "div" | "divide" | "/" => Some(Bin::Div),
        _ => None,
    }
}

fn parse_tmp(name: &str) -> Option<Tmp> {
    match name.to_ascii_lowercase().replace('-', "_").as_str() {
        "lag" => Some(Tmp::Lag),
        "diff" => Some(Tmp::Diff),
        "deriv" | "derivative" => Some(Tmp::Deriv),
        "rollmean" | "rolling_mean" => Some(Tmp::RollMean),
        "rollstd" | "rolling_std" | "stdev" => Some(Tmp::RollStd),
        _ => None,
    }
}

fn random_terminal(rng: &mut StdRng, n_vars: usize) -> Node {
    if n_vars == 0 {
        Node::Const { value: 1.0 }
    } else if rng.gen_bool(0.10) {
        Node::Const { value: rng.gen_range(-1.0..=1.0) }
    } else {
        Node::Var { idx: rng.gen_range(0..n_vars) }
    }
}

fn random_node(
    rng: &mut StdRng,
    terminals: &[Vec<f64>],
    archive: &[Node],
    cfg: &Cfg,
    remaining_depth: u32,
) -> Node {
    let n_vars = terminals.len();
    let max_nodes = cfg.max_nodes.max(1);
    if remaining_depth == 0 || node_count(&Node::Var { idx: 0 }) >= max_nodes {
        return random_terminal(rng, n_vars);
    }

    let mut unary: Vec<Un> = cfg.unary.iter().filter_map(|name| parse_unary(name)).collect();
    for fixed in [Un::Sin, Un::Abs, Un::Sqrt, Un::Log, Un::Pow2] {
        if !unary.contains(&fixed) {
            unary.push(fixed);
        }
    }
    let mut binary: Vec<Bin> = cfg.binary.iter().filter_map(|name| parse_binary(name)).collect();
    for fixed in [Bin::Add, Bin::Sub, Bin::Mul, Bin::Div] {
        if !binary.contains(&fixed) {
            binary.push(fixed);
        }
    }
    let mut temporal: Vec<Tmp> = cfg.temporal.iter().filter_map(|name| parse_tmp(name)).collect();
    for fixed in [Tmp::Lag, Tmp::Diff, Tmp::RollMean, Tmp::RollStd] {
        if !temporal.contains(&fixed) {
            temporal.push(fixed);
        }
    }
    let choices = 2 + usize::from(!unary.is_empty()) + usize::from(!binary.is_empty())
        + usize::from(!temporal.is_empty());
    let choice = rng.gen_range(0..choices);

    if choice == 0 {
        if !archive.is_empty() && rng.gen_bool(0.25) {
            archive[rng.gen_range(0..archive.len())].clone()
        } else {
            random_terminal(rng, n_vars)
        }
    } else if choice == 1 {
        let child = random_node(rng, terminals, archive, cfg, remaining_depth - 1);
        if unary.is_empty() {
            random_terminal(rng, n_vars)
        } else {
            Node::Un {
                f: unary[rng.gen_range(0..unary.len())],
                a: Box::new(child),
            }
        }
    } else if choice == 2 && !temporal.is_empty() {
        let lag: Vec<u32> = (1..=10).collect();
        let child = random_node(rng, terminals, archive, cfg, remaining_depth - 1);
        let op = temporal[rng.gen_range(0..temporal.len())];
        let window = match op {
            Tmp::Lag | Tmp::Diff | Tmp::Deriv => lag[rng.gen_range(0..lag.len())],
            Tmp::RollMean | Tmp::RollStd => if cfg.windows.is_empty() {
                [5, 10, 15, 20][rng.gen_range(0..4)]
            } else {
                let mut windows = cfg.windows.clone();
                for fixed in [5, 10, 15, 20] {
                    if !windows.contains(&fixed) {
                        windows.push(fixed);
                    }
                }
                windows[rng.gen_range(0..windows.len())]
            },
        };
        Node::Tmp { f: op, w: window, a: Box::new(child) }
    } else if !binary.is_empty() {
        let left = random_node(rng, terminals, archive, cfg, remaining_depth - 1);
        let right = random_node(rng, terminals, archive, cfg, remaining_depth - 1);
        Node::Bin {
            f: binary[rng.gen_range(0..binary.len())],
            a: Box::new(left),
            b: Box::new(right),
        }
    } else {
        random_terminal(rng, n_vars)
    }
}

pub fn random_node_public(
    rng: &mut StdRng,
    terminals: &[Vec<f64>],
    archive: &[Node],
    cfg: &Cfg,
    remaining_depth: u32,
) -> Node {
    random_node(rng, terminals, archive, cfg, remaining_depth)
}

fn point_mutation(rng: &mut StdRng, node: &Node, terminals: &[Vec<f64>], cfg: &Cfg) -> Node {
    match node {
        Node::Var { .. } => random_terminal(rng, terminals.len()),
        Node::Const { .. } => Node::Const { value: rng.gen_range(-1.0..=1.0) },
        Node::Un { f, a } => {
            if rng.gen_bool(0.25) {
                let mut unary: Vec<Un> = cfg.unary.iter().filter_map(|name| parse_unary(name)).collect();
                for fixed in [Un::Sin, Un::Abs, Un::Sqrt, Un::Log, Un::Pow2] {
                    if !unary.contains(&fixed) {
                        unary.push(fixed);
                    }
                }
                Node::Un {
                    f: if unary.is_empty() { *f } else { unary[rng.gen_range(0..unary.len())] },
                    a: Box::new(point_mutation(rng, a, terminals, cfg)),
                }
            } else {
                Node::Un { f: *f, a: Box::new(point_mutation(rng, a, terminals, cfg)) }
            }
        }
        Node::Tmp { f, w, a } => {
            if rng.gen_bool(0.25) {
                let mut temporal: Vec<Tmp> = cfg.temporal.iter().filter_map(|name| parse_tmp(name)).collect();
                for fixed in [Tmp::Lag, Tmp::Diff, Tmp::RollMean, Tmp::RollStd] {
                    if !temporal.contains(&fixed) {
                        temporal.push(fixed);
                    }
                }
                let next = if temporal.is_empty() { *f } else { temporal[rng.gen_range(0..temporal.len())] };
                let next_w = match next {
                    Tmp::Lag | Tmp::Diff | Tmp::Deriv => rng.gen_range(1..=10),
                    Tmp::RollMean | Tmp::RollStd => if cfg.windows.is_empty() {
                        [5, 10, 15, 20][rng.gen_range(0..4)]
                    } else {
                        let mut windows = cfg.windows.clone();
                        for fixed in [5, 10, 15, 20] {
                            if !windows.contains(&fixed) {
                                windows.push(fixed);
                            }
                        }
                        windows[rng.gen_range(0..windows.len())]
                    },
                };
                Node::Tmp { f: next, w: next_w, a: Box::new(point_mutation(rng, a, terminals, cfg)) }
            } else {
                Node::Tmp { f: *f, w: *w, a: Box::new(point_mutation(rng, a, terminals, cfg)) }
            }
        }
        Node::Bin { f, a, b } => {
            if rng.gen_bool(0.25) {
                let mut binary: Vec<Bin> = cfg.binary.iter().filter_map(|name| parse_binary(name)).collect();
                for fixed in [Bin::Add, Bin::Sub, Bin::Mul, Bin::Div] {
                    if !binary.contains(&fixed) {
                        binary.push(fixed);
                    }
                }
                Node::Bin {
                    f: if binary.is_empty() { *f } else { binary[rng.gen_range(0..binary.len())] },
                    a: Box::new(point_mutation(rng, a, terminals, cfg)),
                    b: Box::new(point_mutation(rng, b, terminals, cfg)),
                }
            } else {
                Node::Bin { f: *f, a: Box::new(point_mutation(rng, a, terminals, cfg)), b: Box::new(point_mutation(rng, b, terminals, cfg)) }
            }
        }
        Node::Partial { wrt, a } => Node::Partial { wrt: *wrt, a: Box::new(point_mutation(rng, a, terminals, cfg)) },
    }
}

fn crossover(rng: &mut StdRng, left: &Node, right: &Node) -> Node {
    fn collect_mut<'a>(node: &'a Node, out: &mut Vec<&'a Node>) {
        out.push(node);
        match node {
            Node::Un { a, .. } | Node::Tmp { a, .. } | Node::Partial { a, .. } => collect_mut(a, out),
            Node::Bin { a, b, .. } => {
                collect_mut(a, out);
                collect_mut(b, out);
            }
            Node::Var { .. } | Node::Const { .. } => {}
        }
    }
    let mut nodes = Vec::new();
    collect_mut(right, &mut nodes);
    if nodes.is_empty() {
        left.clone()
    } else {
        nodes[rng.gen_range(0..nodes.len())].clone()
    }
}

fn candidate_score(
    values: &[f64],
    target: Option<&[f64]>,
    cfg: &Cfg,
    archive: &[Candidate],
    node_count: usize,
) -> f64 {
    let valid = valid_fraction(values);
    if cfg.reject_low_variance && valid < cfg.min_valid {
        return f64::NEG_INFINITY;
    }
    if cfg.reject_constant && variance(values) <= 1.0e-12 {
        return f64::NEG_INFINITY;
    }
    let var = variance(values).min(100.0);
    let mut score = valid * 0.20 + (var / (var + 1.0)) * 0.10;

    if let Some(target) = target {
        let correlation = match cfg.metric {
            Metric::Spearman => spearman(values, target).map(|v| v.abs()),
            Metric::Pearson => pearson(values, target).map(|v| v.abs()),
            Metric::Mixed | Metric::Info => {
                match (pearson(values, target), spearman(values, target)) {
                    (Some(p), Some(s)) => Some((p.abs() + s.abs()) / 2.0),
                    (Some(p), None) => Some(p.abs()),
                    (None, Some(s)) => Some(s.abs()),
                    (None, None) => None,
                }
            }
        };
        score += correlation.unwrap_or(0.0) * 0.70;
    } else {
        let novelty = if archive.is_empty() {
            1.0
        } else {
            let mut max_similarity = 0.0f64;
            for prior in archive.iter().take(500) {
                let similarity = match cfg.primary_metric.as_str() {
                    "pearson" => pearson(values, &prior.values),
                    "spearman" => spearman(values, &prior.values),
                    _ => spearman(values, &prior.values),
                };
                max_similarity = max_similarity.max(similarity.unwrap_or(0.0).abs());
            }
            1.0 - max_similarity
        };
        score += novelty * 0.70;
    }

    if cfg.bloat_control && cfg.parsimony_pressure {
        score -= node_count as f64 * 0.001;
    }
    if cfg.prefer_shorter_expressions {
        score -= node_count as f64 * 0.0002;
    }
    score
}

pub fn search(
    terminals: &[Vec<f64>],
    names: &[String],
    cfg: &Cfg,
    target: Option<&[f64]>,
) -> Result<serde_json::Value, String> {
    cfg.validate()?;
    if terminals.is_empty() || names.len() != terminals.len() {
        return Err("GP terminal matrix and terminal names must be non-empty and aligned".into());
    }
    let mut archive: Vec<Candidate> = Vec::new();
    let mut archive_nodes: Vec<Node> = Vec::new();
    let rows = terminals.first().map(Vec::len).unwrap_or(0);
    let sample_rows = rows.min(if cfg.sig_rows > 0 { cfg.sig_rows } else { cfg.verify_rows }.max(1));
    let sampled: Vec<Vec<f64>> = terminals
        .iter()
        .map(|column| column.iter().take(sample_rows).copied().collect())
        .collect();
    let sampled_target = target.map(|values| values.iter().take(sample_rows).copied().collect::<Vec<_>>());
    let mut level_stats = Vec::new();

    for level in 0..cfg.levels {
        let budget = cfg.candidate_budget();
        let candidate_seed_base = cfg.seed.wrapping_add((level as u64).wrapping_mul(1_000_003));
        let mut candidates: Vec<Candidate> = (0..budget)
            .into_par_iter()
            .filter_map(|candidate_index| {
                let mut local_rng = StdRng::seed_from_u64(
                    candidate_seed_base.wrapping_add(candidate_index as u64),
                );
                let node = if level == 0 {
                    random_node(
                        &mut local_rng,
                        &sampled,
                        &archive_nodes,
                        cfg,
                        cfg.max_depth,
                    )
                } else {
                    let choice = local_rng.gen_range(0..4);
                    if choice == 0 && !archive_nodes.is_empty() {
                        let donor_index = local_rng.gen_range(0..archive_nodes.len());
                        point_mutation(
                            &mut local_rng,
                            &archive_nodes[donor_index],
                            &sampled,
                            cfg,
                        )
                    } else if choice == 1 && archive_nodes.len() > 1 {
                        let left_index = local_rng.gen_range(0..archive_nodes.len());
                        let right_index = local_rng.gen_range(0..archive_nodes.len());
                        crossover(
                            &mut local_rng,
                            &archive_nodes[left_index],
                            &archive_nodes[right_index],
                        )
                    } else {
                        random_node(
                            &mut local_rng,
                            &sampled,
                            &archive_nodes,
                            cfg,
                            cfg.max_depth,
                        )
                    }
                };
                if node_count(&node) > cfg.max_nodes
                    || depth(&node) > cfg.max_depth
                    || !valid_index(&node, sampled.len())
                {
                    return None;
                }
                let values = eval_node(&node, &sampled);
                let score = candidate_score(
                    &values,
                    sampled_target.as_deref(),
                    cfg,
                    &archive,
                    node_count(&node),
                );
                if score.is_finite() {
                    Some(Candidate { node, values, score })
                } else {
                    None
                }
            })
            .collect();
        candidates.sort_by(|a, b| b.score.partial_cmp(&a.score).unwrap_or(std::cmp::Ordering::Equal));

        let mut level_kept = Vec::new();
        for candidate in candidates {
            if level_kept.len() >= cfg.survivor_budget() {
                break;
            }
            let redundant = level_kept.iter().any(|kept: &Candidate| {
                let correlation = match cfg.primary_metric.as_str() {
                    "pearson" => pearson(&candidate.values, &kept.values),
                    _ => spearman(&candidate.values, &kept.values),
                };
                correlation.map(|value| value.abs() >= cfg.correlation_threshold).unwrap_or(false)
            });
            if !redundant {
                level_kept.push(candidate);
            }
        }
        archive_nodes = level_kept.iter().take(cfg.archive_budget()).map(|candidate| candidate.node.clone()).collect();
        archive = level_kept;
        level_stats.push(serde_json::json!({
            "level": level,
            "candidates": budget,
            "survivors": archive.len()
        }));
    }

    archive.sort_by(|a, b| b.score.partial_cmp(&a.score).unwrap_or(std::cmp::Ordering::Equal));
    archive.truncate(cfg.survivor_budget().min(cfg.archive_budget()));

    let mut features = Vec::new();
    for (index, candidate) in archive.iter().enumerate() {
        features.push(serde_json::json!({
            "name": format!("gp_{index:04}"),
            "formula": formula(&candidate.node),
            "tree": candidate.node,
            "nodes": node_count(&candidate.node),
            "score": candidate.score
        }));
    }
    Ok(serde_json::json!({
        "terminals": names,
        "features": features,
        "stats": {
            "search": "native-rust-causal-gp",
            "objective": if target.is_some() { "target_correlation" } else { "target_free_novelty" },
            "levels": level_stats,
            "candidate_budget_per_level": cfg.candidate_budget(),
            "survivor_budget": cfg.survivor_budget(),
            "archive_size": archive.len(),
            "max_depth": cfg.max_depth,
            "max_nodes": cfg.max_nodes,
            "seed": cfg.seed
        }
    }))
}
