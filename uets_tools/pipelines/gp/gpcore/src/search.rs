//! Native causal genetic programming for the GP-first feature stage.
//!
//! Algorithm (generational, gplearn-style, with a hall of fame):
//!   gen 0            ramped half-and-half random trees, size-budgeted
//!   gen 1..          tournament selection -> {subtree crossover | subtree mutation |
//!                    hoist mutation | per-node point mutation | random immigrant}
//!   every generation top individuals are copied forward unchanged (elitism) and the
//!                    all-time best are kept in a hall of fame
//!   final            greedy decorrelation of the hall of fame -> library
//!
//! Fitness is evaluated on `segments` contiguous slices spread over the WHOLE fit window
//! (never just the leading rows) and aggregated as  mean(q) - penalty * std(q)  so a formula
//! must hold up across the window, not on one regime.
//!   * target given     q = signed rank-IC against the target on each segment
//!   * target-free      q = |rank autocorrelation at `gate.lag`|  (temporal persistence).
//!     Noise has none, so decorrelation can no longer be satisfied by noise.
//!     Novelty is NOT part of the fitness any more (it made fitness depend on the archive and
//!     rewarded noise); diversity is enforced afterwards by the correlation filter.

use crate::expr::{
    depth, eval_node, formula, level_at, node_count, replace_at, subtree_at, valid_index, Bin,
    Node, Tmp, Un,
};
use crate::sim::{
    autocorr_rank, informative_fraction, pearson, ranks, valid_fraction, variance, Metric,
};
use rand::{rngs::StdRng, Rng, SeedableRng};
use rayon::prelude::*;
use serde::{Deserialize, Serialize};
use std::collections::HashSet;

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(default)]
pub struct Gate {
    /// "persistence" (default) or "none".  Any other legacy value is treated as "persistence".
    pub kind: String,
    /// Minimum mean |rank autocorrelation at `lag`| across segments (target-free mode).
    pub min_persistence: f64,
    /// LEGACY (mutual-information gate was never implemented); accepted, no effect.
    pub mi_quantile: f64,
    /// LEGACY; accepted, no effect.
    pub mi_rows: usize,
    /// LEGACY; accepted, no effect.
    pub mi_perms: usize,
    /// LEGACY; accepted, no effect.
    pub block: usize,
    /// LEGACY; accepted, no effect.
    pub rows: usize,
    /// Autocorrelation lag (rows) used by the persistence fitness / gate.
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
    // ---- operator vocabulary (now honoured exactly; defaults are used only if a list is empty)
    pub windows: Vec<u32>,
    pub unary: Vec<String>,
    pub binary: Vec<String>,
    pub temporal: Vec<String>,
    /// lag / diff / deriv offsets that may be sampled
    pub lags: Vec<u32>,
    // ---- budgets
    pub levels: u32,
    pub evo_generations: u32,
    pub evo_children: usize,
    pub candidate_budget_per_level: usize,
    pub survivors_per_level: usize,
    pub max_archive_size: usize,
    pub max_depth: u32,
    pub max_nodes: usize,
    pub min_nodes: usize,
    // ---- genetic operators
    pub tournament: usize,
    pub p_crossover: f64,
    pub p_subtree: f64,
    pub p_hoist: f64,
    pub p_point: f64,
    pub p_point_replace: f64,
    pub elite_frac: f64,
    // ---- fitness / evaluation
    pub segments: usize,
    pub sig_rows: usize,
    pub verify_rows: usize,
    pub normalization_window: usize,
    pub gate: Gate,
    pub stability_penalty: f64,
    pub min_segment_pass: f64,
    /// Significance hurdle for BOTH modes: the mean segment statistic (signed rank-IC, or signed
    /// rank autocorrelation) must exceed `min_z` standard errors, SE = max(between-segment SE,
    /// 1/sqrt(n_eff)).  The between-segment SE automatically widens for smoothed series, whose
    /// effective sample size is far below their row count.
    pub min_z: f64,
    pub min_valid: f64,
    pub min_informative: f64,
    pub min_variance: f64,
    pub trig_max_arg: f64,
    pub bloat_control: bool,
    pub parsimony_pressure: bool,
    pub prefer_shorter_expressions: bool,
    pub reject_invalid: bool,
    pub reject_constant: bool,
    pub reject_low_variance: bool,
    // ---- final decorrelation
    pub primary_metric: String,
    pub correlation_threshold: f64,
    // ---- misc
    pub seed: u64,
    pub threads: usize,
    pub metric: Metric,
    // ---- LEGACY: accepted so existing yaml/json keeps loading; none of these has any effect
    pub threshold: f64,
    pub candidates_per_level: usize,
    pub max_new_per_level: usize,
    pub max_archive: usize,
    pub partial: bool,
    pub max_height: u32,
    pub max_nesting: u32,
    pub bands: usize,
    pub band_bits: usize,
    pub dedupe_terminals: bool,
    pub select_terminals: bool,
    pub warmup: usize,
    pub smooth: usize,
    pub exact_check_max: usize,
    pub exact_reference: bool,
    pub chunk: usize,
    pub nonlinear_screening: bool,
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
            lags: (1..=10).collect(),
            levels: 3,
            evo_generations: 2,
            evo_children: 6_000,
            candidate_budget_per_level: 12_000,
            survivors_per_level: 150,
            max_archive_size: 1_500,
            max_depth: 3,
            max_nodes: 20,
            min_nodes: 2,
            tournament: 5,
            p_crossover: 0.55,
            p_subtree: 0.10,
            p_hoist: 0.05,
            p_point: 0.25,
            p_point_replace: 0.15,
            elite_frac: 0.05,
            segments: 8,
            sig_rows: 512,
            verify_rows: 6_000,
            normalization_window: 500,
            gate: Gate::default(),
            stability_penalty: 1.0,
            min_segment_pass: 0.75,
            min_z: 5.0,
            min_valid: 0.8,
            min_informative: 0.5,
            min_variance: 1.0e-6,
            trig_max_arg: 10.0,
            bloat_control: true,
            parsimony_pressure: true,
            prefer_shorter_expressions: true,
            reject_invalid: true,
            reject_constant: true,
            reject_low_variance: true,
            primary_metric: "spearman".into(),
            correlation_threshold: 0.90,
            seed: 42,
            threads: 0,
            metric: Metric::Mixed,
            threshold: 0.90,
            candidates_per_level: 12_000,
            max_new_per_level: 150,
            max_archive: 1_500,
            partial: true,
            max_height: 3,
            max_nesting: 2,
            bands: 16,
            band_bits: 8,
            dedupe_terminals: true,
            select_terminals: true,
            warmup: 0,
            smooth: 30,
            exact_check_max: 800,
            exact_reference: false,
            chunk: 128,
            nonlinear_screening: false,
        }
    }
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
        if self.min_nodes > self.max_nodes {
            return Err("gp min_nodes must not exceed max_nodes".into());
        }
        if self.candidate_budget_per_level == 0 {
            return Err("gp candidate_budget_per_level must be greater than zero".into());
        }
        if !(0.0..=1.0).contains(&self.correlation_threshold) {
            return Err("gp correlation_threshold must be between 0 and 1".into());
        }
        if self.segments == 0 {
            return Err("gp segments must be greater than zero".into());
        }
        if self.tournament == 0 {
            return Err("gp tournament must be greater than zero".into());
        }
        for (name, p) in [
            ("p_crossover", self.p_crossover),
            ("p_subtree", self.p_subtree),
            ("p_hoist", self.p_hoist),
            ("p_point", self.p_point),
        ] {
            if !(0.0..=1.0).contains(&p) {
                return Err(format!("gp {name} must be between 0 and 1"));
            }
        }
        if self.p_crossover + self.p_subtree + self.p_hoist + self.p_point > 1.0 + 1.0e-9 {
            return Err(
                "gp operator probabilities must sum to at most 1 (remainder = random immigrants)"
                    .into(),
            );
        }
        if !(self.p_point_replace > 0.0 && self.p_point_replace <= 1.0) {
            return Err("gp p_point_replace must be in (0, 1]".into());
        }
        if !(0.0..1.0).contains(&self.elite_frac) {
            return Err("gp elite_frac must be in [0, 1)".into());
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

    fn parsimony(&self, nodes: usize) -> f64 {
        let mut penalty = 0.0;
        if self.bloat_control && self.parsimony_pressure {
            penalty += nodes as f64 * 0.001;
        }
        if self.prefer_shorter_expressions {
            penalty += nodes as f64 * 0.0002;
        }
        penalty
    }
}

// ---------------------------------------------------------------------------------------
// Operator vocabulary
// ---------------------------------------------------------------------------------------

fn parse_unary(name: &str) -> Option<Un> {
    match name.to_ascii_lowercase().as_str() {
        "sin" => Some(Un::Sin),
        "cos" => Some(Un::Cos),
        "sqrt" => Some(Un::Sqrt),
        "pow2" | "square" => Some(Un::Pow2),
        "pow3" => Some(Un::Pow3),
        "abs" => Some(Un::Abs),
        "log" => Some(Un::Log),
        "slog" => Some(Un::SLog),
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

fn unique<T: PartialEq + Copy>(items: Vec<T>) -> Vec<T> {
    let mut out: Vec<T> = Vec::with_capacity(items.len());
    for item in items {
        if !out.contains(&item) {
            out.push(item);
        }
    }
    out
}

/// The operator vocabulary exactly as configured.  Defaults are substituted ONLY when a
/// list is empty / unparsable (previously sin/abs/sqrt/log/square and all four arithmetic
/// ops were force-added on every call, so the config could never remove them).
struct Ops {
    unary: Vec<Un>,
    binary: Vec<Bin>,
    temporal: Vec<Tmp>,
    windows: Vec<u32>,
    lags: Vec<u32>,
    n_vars: usize,
}

impl Ops {
    fn from_cfg(cfg: &Cfg, n_vars: usize) -> Self {
        let mut unary = unique(cfg.unary.iter().filter_map(|n| parse_unary(n)).collect());
        if unary.is_empty() {
            unary = vec![Un::Sin, Un::Abs, Un::Sqrt, Un::Log, Un::Pow2];
        }
        let mut binary = unique(cfg.binary.iter().filter_map(|n| parse_binary(n)).collect());
        if binary.is_empty() {
            binary = vec![Bin::Add, Bin::Sub, Bin::Mul, Bin::Div];
        }
        let mut temporal = unique(cfg.temporal.iter().filter_map(|n| parse_tmp(n)).collect());
        if temporal.is_empty() {
            temporal = vec![Tmp::Lag, Tmp::Diff, Tmp::RollMean, Tmp::RollStd];
        }
        let mut windows: Vec<u32> = cfg.windows.iter().copied().filter(|w| *w > 0).collect();
        if windows.is_empty() {
            windows = vec![5, 10, 15, 20];
        }
        let mut lags: Vec<u32> = cfg.lags.iter().copied().filter(|w| *w > 0).collect();
        if lags.is_empty() {
            lags = (1..=10).collect();
        }
        Self {
            unary,
            binary,
            temporal,
            windows,
            lags,
            n_vars,
        }
    }

    fn window_for(&self, rng: &mut StdRng, op: Tmp) -> u32 {
        match op {
            Tmp::Lag | Tmp::Diff | Tmp::Deriv => self.lags[rng.gen_range(0..self.lags.len())],
            Tmp::RollMean | Tmp::RollStd => self.windows[rng.gen_range(0..self.windows.len())],
        }
    }
}

// ---------------------------------------------------------------------------------------
// Random tree generation (size- and depth-budgeted: no generate-then-reject)
// ---------------------------------------------------------------------------------------

fn random_terminal(rng: &mut StdRng, n_vars: usize) -> Node {
    if n_vars == 0 {
        Node::Const { value: 1.0 }
    } else if rng.gen_bool(0.10) {
        Node::Const {
            value: rng.gen_range(-1.0..=1.0),
        }
    } else {
        Node::Var {
            idx: rng.gen_range(0..n_vars),
        }
    }
}

/// Grow a random tree with depth <= `depth_left` and at most `max_nodes` nodes.
/// `full` forces function nodes until the depth/size limit; otherwise leaves may appear early.
fn grow(rng: &mut StdRng, ops: &Ops, depth_left: u32, full: bool, max_nodes: usize) -> Node {
    if depth_left <= 1 || max_nodes < 2 {
        return random_terminal(rng, ops.n_vars);
    }
    if !full && rng.gen_bool(0.25) {
        return random_terminal(rng, ops.n_vars);
    }
    let can_bin = max_nodes >= 3;
    // 0 = unary, 1 = temporal, 2 = binary
    let (w_un, w_tm, w_bin) = (0.20, 0.25, if can_bin { 0.55 } else { 0.0 });
    let pick = rng.gen::<f64>() * (w_un + w_tm + w_bin);
    if pick < w_un {
        let f = ops.unary[rng.gen_range(0..ops.unary.len())];
        Node::Un {
            f,
            a: Box::new(grow(rng, ops, depth_left - 1, full, max_nodes - 1)),
        }
    } else if pick < w_un + w_tm {
        let f = ops.temporal[rng.gen_range(0..ops.temporal.len())];
        let w = ops.window_for(rng, f);
        Node::Tmp {
            f,
            w,
            a: Box::new(grow(rng, ops, depth_left - 1, full, max_nodes - 1)),
        }
    } else {
        let f = ops.binary[rng.gen_range(0..ops.binary.len())];
        // reserve one node for the right child
        let left = grow(rng, ops, depth_left - 1, full, max_nodes - 2);
        let right_budget = max_nodes - 1 - node_count(&left);
        let right = grow(rng, ops, depth_left - 1, full, right_budget);
        Node::Bin {
            f,
            a: Box::new(left),
            b: Box::new(right),
        }
    }
}

/// Ramped half-and-half initialisation.
fn init_tree(rng: &mut StdRng, ops: &Ops, cfg: &Cfg) -> Node {
    let limit = if cfg.max_depth <= 2 {
        cfg.max_depth
    } else {
        rng.gen_range(2..=cfg.max_depth)
    };
    let full = rng.gen_bool(0.5);
    grow(rng, ops, limit, full, cfg.max_nodes.max(1))
}

/// Kept for the PyO3 `sample_trees` entry point (same signature as before).  The `archive`
/// argument is ignored: archive reuse now happens through crossover, not leaf substitution.
pub fn random_node_public(
    rng: &mut StdRng,
    terminals: &[Vec<f64>],
    _archive: &[Node],
    cfg: &Cfg,
    remaining_depth: u32,
) -> Node {
    let ops = Ops::from_cfg(cfg, terminals.len());
    let full = rng.gen_bool(0.5);
    grow(
        rng,
        &ops,
        remaining_depth.max(1),
        full,
        cfg.max_nodes.max(1),
    )
}

// ---------------------------------------------------------------------------------------
// Genetic operators
// ---------------------------------------------------------------------------------------

/// Limits on a replacement subtree placed at pre-order index `idx` of `tree`.
fn slot_limits(tree: &Node, idx: usize, cfg: &Cfg) -> (u32, usize) {
    let level = level_at(tree, idx).unwrap_or(1);
    let size_here = subtree_at(tree, idx).map(node_count).unwrap_or(1);
    let depth_limit = cfg.max_depth.saturating_sub(level - 1).max(1);
    let budget = cfg
        .max_nodes
        .saturating_sub(node_count(tree) - size_here)
        .max(1);
    (depth_limit, budget)
}

/// Shallow mutation of ONE node: same arity, children untouched.
fn mutate_op(rng: &mut StdRng, node: &Node, ops: &Ops) -> Node {
    match node {
        Node::Var { idx } => {
            if ops.n_vars > 1 {
                let mut next = rng.gen_range(0..ops.n_vars - 1);
                if next >= *idx {
                    next += 1;
                }
                Node::Var { idx: next }
            } else {
                node.clone()
            }
        }
        Node::Const { value } => Node::Const {
            value: (value + rng.gen_range(-0.25..=0.25)).clamp(-2.0, 2.0),
        },
        Node::Un { f, a } => {
            let others: Vec<Un> = ops.unary.iter().copied().filter(|u| u != f).collect();
            let f2 = if others.is_empty() {
                *f
            } else {
                others[rng.gen_range(0..others.len())]
            };
            Node::Un {
                f: f2,
                a: a.clone(),
            }
        }
        Node::Bin { f, a, b } => {
            let others: Vec<Bin> = ops.binary.iter().copied().filter(|u| u != f).collect();
            let f2 = if others.is_empty() {
                *f
            } else {
                others[rng.gen_range(0..others.len())]
            };
            Node::Bin {
                f: f2,
                a: a.clone(),
                b: b.clone(),
            }
        }
        Node::Tmp { f, w, a } => {
            // redraw (bounded) until the (operator, window) pair actually differs
            let (mut f2, mut w2) = (*f, *w);
            for _ in 0..32 {
                f2 = ops.temporal[rng.gen_range(0..ops.temporal.len())];
                w2 = ops.window_for(rng, f2);
                if f2 != *f || w2 != *w {
                    break;
                }
            }
            Node::Tmp {
                f: f2,
                w: w2,
                a: a.clone(),
            }
        }
        Node::Partial { .. } => node.clone(),
    }
}

fn point_rebuild(
    node: &Node,
    hit: &[bool],
    counter: &mut usize,
    rng: &mut StdRng,
    ops: &Ops,
) -> Node {
    let here = *counter;
    *counter += 1;
    let base = if hit[here] {
        mutate_op(rng, node, ops)
    } else {
        node.clone()
    };
    match base {
        Node::Var { .. } | Node::Const { .. } => base,
        Node::Un { f, a } => Node::Un {
            f,
            a: Box::new(point_rebuild(&a, hit, counter, rng, ops)),
        },
        Node::Tmp { f, w, a } => Node::Tmp {
            f,
            w,
            a: Box::new(point_rebuild(&a, hit, counter, rng, ops)),
        },
        Node::Partial { wrt, a } => Node::Partial {
            wrt,
            a: Box::new(point_rebuild(&a, hit, counter, rng, ops)),
        },
        Node::Bin { f, a, b } => {
            let left = point_rebuild(&a, hit, counter, rng, ops);
            let right = point_rebuild(&b, hit, counter, rng, ops);
            Node::Bin {
                f,
                a: Box::new(left),
                b: Box::new(right),
            }
        }
    }
}

/// Point mutation: every node is replaced independently with probability `p_point_replace`
/// (at least one node always is), by a node of the SAME arity.  Structure is preserved and
/// most nodes survive, so the child stays close to its parent.
pub fn point_mutation(rng: &mut StdRng, tree: &Node, cfg: &Cfg, n_vars: usize) -> Node {
    let ops = Ops::from_cfg(cfg, n_vars);
    point_mutation_ops(rng, tree, cfg, &ops)
}

fn point_mutation_ops(rng: &mut StdRng, tree: &Node, cfg: &Cfg, ops: &Ops) -> Node {
    let n = node_count(tree);
    let mut hit: Vec<bool> = (0..n).map(|_| rng.gen_bool(cfg.p_point_replace)).collect();
    if !hit.iter().any(|h| *h) {
        let forced = rng.gen_range(0..n);
        hit[forced] = true;
    }
    let mut counter = 0usize;
    point_rebuild(tree, &hit, &mut counter, rng, ops)
}

/// Replace a random subtree of `tree` with a freshly grown subtree that respects the limits.
fn subtree_mutation(rng: &mut StdRng, tree: &Node, cfg: &Cfg, ops: &Ops) -> Node {
    let idx = rng.gen_range(0..node_count(tree));
    let (depth_limit, budget) = slot_limits(tree, idx, cfg);
    let full = rng.gen_bool(0.5);
    let fresh = grow(rng, ops, depth_limit, full, budget);
    replace_at(tree, idx, &fresh)
}

/// Hoist: the offspring is a random subtree of the parent (anti-bloat).
fn hoist_mutation(rng: &mut StdRng, tree: &Node) -> Node {
    let idx = rng.gen_range(0..node_count(tree));
    subtree_at(tree, idx)
        .cloned()
        .unwrap_or_else(|| tree.clone())
}

/// Deterministic splice: copy of `recipient` with its subtree at `i` replaced by the donor's
/// subtree at `j`.
pub fn crossover_with(recipient: &Node, donor: &Node, i: usize, j: usize) -> Node {
    match subtree_at(donor, j) {
        Some(piece) => replace_at(recipient, i, piece),
        None => recipient.clone(),
    }
}

/// Subtree crossover.  A random point of `recipient` is replaced by a random donor subtree
/// that fits the depth / node limits, so the child inherits structure from BOTH parents and
/// can be larger than either donor subtree or smaller than the recipient.
pub fn crossover(rng: &mut StdRng, recipient: &Node, donor: &Node, cfg: &Cfg) -> Node {
    let i = rng.gen_range(0..node_count(recipient));
    let (depth_limit, budget) = slot_limits(recipient, i, cfg);
    let eligible: Vec<usize> = (0..node_count(donor))
        .filter(|&j| {
            subtree_at(donor, j)
                .map(|s| depth(s) <= depth_limit && node_count(s) <= budget)
                .unwrap_or(false)
        })
        .collect();
    if eligible.is_empty() {
        return recipient.clone();
    }
    let j = eligible[rng.gen_range(0..eligible.len())];
    crossover_with(recipient, donor, i, j)
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Breed {
    Crossover,
    Subtree,
    Hoist,
    Point,
    Immigrant,
}

fn pick_breed(rng: &mut StdRng, cfg: &Cfg) -> Breed {
    let u = rng.gen::<f64>();
    let c1 = cfg.p_crossover;
    let c2 = c1 + cfg.p_subtree;
    let c3 = c2 + cfg.p_hoist;
    let c4 = c3 + cfg.p_point;
    if u < c1 {
        Breed::Crossover
    } else if u < c2 {
        Breed::Subtree
    } else if u < c3 {
        Breed::Hoist
    } else if u < c4 {
        Breed::Point
    } else {
        Breed::Immigrant
    }
}

// ---------------------------------------------------------------------------------------
// Fitness
// ---------------------------------------------------------------------------------------

#[derive(Clone)]
struct Scored {
    node: Node,
    key: String,
    score: f64,
    quality: f64,
    informative: f64,
    nodes: usize,
}

#[allow(dead_code)]
struct Segment {
    start: usize,
    cols: Vec<Vec<f64>>,
    target_ranks: Option<Vec<f64>>,
}

struct Ctx<'a> {
    cfg: &'a Cfg,
    segs: Vec<Segment>,
    lag: usize,
    has_target: bool,
}

/// Start offsets of `k` equally spaced contiguous segments of length `seg_len`, spanning
/// [head, rows).  The first segment starts at `head` (after the normalisation warm-up) and
/// the last one ends at `rows`, so every part of the fit window is represented.
pub fn segment_starts(rows: usize, head: usize, seg_len: usize, k: usize) -> Vec<usize> {
    if rows == 0 || seg_len == 0 {
        return vec![0];
    }
    let head = head.min(rows.saturating_sub(seg_len));
    let avail = rows - head;
    if avail <= seg_len {
        return vec![head];
    }
    let k_eff = k.min(avail / seg_len).max(1);
    if k_eff == 1 {
        return vec![head + (avail - seg_len) / 2];
    }
    let span = avail - seg_len;
    (0..k_eff).map(|i| head + span * i / (k_eff - 1)).collect()
}

fn build_ctx<'a>(
    terminals: &[Vec<f64>],
    cfg: &'a Cfg,
    target: Option<&[f64]>,
) -> (Ctx<'a>, Vec<usize>, usize, usize) {
    let rows = terminals.first().map(Vec::len).unwrap_or(0);
    let per_segment = if cfg.sig_rows > 0 {
        cfg.sig_rows
    } else {
        cfg.verify_rows
    }
    .max(1);
    let seg_len = per_segment.min(rows).max(1);
    // skip the terminals' own normalisation warm-up when there is plenty of data
    let head = cfg.normalization_window.min(rows / 4);
    let starts = segment_starts(rows, head, seg_len, cfg.segments);
    let segs: Vec<Segment> = starts
        .iter()
        .map(|&start| {
            let end = (start + seg_len).min(rows);
            Segment {
                start,
                cols: terminals.iter().map(|c| c[start..end].to_vec()).collect(),
                target_ranks: target.map(|t| ranks(&t[start.min(t.len())..end.min(t.len())])),
            }
        })
        .collect();
    let lag = cfg.gate.lag.max(1).min((seg_len / 4).max(1));
    (
        Ctx {
            cfg,
            segs,
            lag,
            has_target: target.is_some(),
        },
        starts,
        seg_len,
        head,
    )
}

fn contains_trig(node: &Node) -> bool {
    match node {
        Node::Un { f, a } => matches!(f, Un::Sin | Un::Cos) || contains_trig(a),
        Node::Tmp { a, .. } | Node::Partial { a, .. } => contains_trig(a),
        Node::Bin { a, b, .. } => contains_trig(a) || contains_trig(b),
        _ => false,
    }
}

fn p99_abs(values: impl Iterator<Item = f64>) -> f64 {
    let mut v: Vec<f64> = values.filter(|x| x.is_finite()).map(f64::abs).collect();
    if v.is_empty() {
        return 0.0;
    }
    v.sort_by(|a, b| a.total_cmp(b));
    v[((v.len() - 1) as f64 * 0.99).round() as usize]
}

/// sin/cos of an argument whose scale is far beyond one period just aliases: the output is
/// a pseudo-random function of the input.  Every sin/cos argument must therefore have a
/// 99th-percentile magnitude <= `trig_max_arg` on the evaluation segments.
pub fn trig_args_bounded(node: &Node, segs_cols: &[&[Vec<f64>]], limit: f64) -> bool {
    match node {
        Node::Un { f, a } => {
            if matches!(f, Un::Sin | Un::Cos) {
                let arg: Vec<f64> = segs_cols
                    .iter()
                    .flat_map(|cols| eval_node(a, cols))
                    .collect();
                if p99_abs(arg.into_iter()) > limit {
                    return false;
                }
            }
            trig_args_bounded(a, segs_cols, limit)
        }
        Node::Tmp { a, .. } | Node::Partial { a, .. } => trig_args_bounded(a, segs_cols, limit),
        Node::Bin { a, b, .. } => {
            trig_args_bounded(a, segs_cols, limit) && trig_args_bounded(b, segs_cols, limit)
        }
        _ => true,
    }
}

struct Evaluation {
    score: f64,
    quality: f64,
    informative: f64,
}

fn mean_std(xs: &[f64]) -> (f64, f64) {
    let n = xs.len() as f64;
    let mean = xs.iter().sum::<f64>() / n;
    let var = xs.iter().map(|x| (x - mean) * (x - mean)).sum::<f64>() / n;
    (mean, var.sqrt())
}

/// Pure structural hurdles on the pooled evaluation values.  Returns the informative fraction
/// on success or the name of the first failed hurdle.  Each flag now tests what its name says:
/// `reject_invalid` -> finite coverage, `reject_constant` / `reject_low_variance` -> variance,
/// `min_informative` -> not sitting on one value (catches the silent zeros that `valid_fraction`
/// cannot see).
pub fn structural_check(all: &[f64], cfg: &Cfg) -> Result<f64, &'static str> {
    if cfg.reject_invalid && valid_fraction(all) < cfg.min_valid {
        return Err("invalid");
    }
    let var = variance(all);
    if cfg.reject_constant && var <= 1.0e-12 {
        return Err("constant");
    }
    if cfg.reject_low_variance && var < cfg.min_variance {
        return Err("low_variance");
    }
    let informative = informative_fraction(all);
    if informative < cfg.min_informative {
        return Err("informative");
    }
    Ok(informative)
}

fn evaluate(node: &Node, ctx: &Ctx) -> Option<Evaluation> {
    let cfg = ctx.cfg;
    let nodes = node_count(node);
    if nodes < cfg.min_nodes {
        return None;
    }
    let seg_values: Vec<Vec<f64>> = ctx.segs.iter().map(|s| eval_node(node, &s.cols)).collect();
    let all: Vec<f64> = seg_values.iter().flatten().copied().collect();

    // --- structural hurdles (each one now tests what its name says)
    let informative = match structural_check(&all, cfg) {
        Ok(informative) => informative,
        Err(_) => return None,
    };

    // --- per-segment quality
    //   target given : signed rank-IC vs the target
    //   target-free  : SIGNED rank autocorrelation at `lag` (positive = persistent)
    let qs: Vec<f64> = seg_values
        .iter()
        .zip(&ctx.segs)
        .map(|(values, seg)| {
            if ctx.has_target {
                match &seg.target_ranks {
                    Some(tr) => pearson(&ranks(values), tr).unwrap_or(0.0),
                    None => 0.0,
                }
            } else {
                autocorr_rank(values, ctx.lag).unwrap_or(0.0)
            }
        })
        .collect();
    let (m, sd) = mean_std(&qs);
    let k = qs.len() as f64;
    // significance against the null.  SE comes from the spread BETWEEN segments (so it widens
    // for smoothed series whose effective sample size is far below their row count) and is
    // floored at the analytic white-noise SE.
    let n_eff = (all.iter().filter(|v| v.is_finite()).count() as f64).max(2.0);
    let se = (sd / k.sqrt()).max(1.0 / n_eff.sqrt());

    let stable = if ctx.has_target {
        let sign = if m >= 0.0 { 1.0 } else { -1.0 };
        let pass = qs.iter().filter(|q| **q * sign > 0.0).count() as f64 / k;
        if pass < cfg.min_segment_pass || m.abs() < cfg.min_z * se {
            return None;
        }
        m.abs() - cfg.stability_penalty * sd
    } else {
        if cfg.gate.kind != "none" {
            let pass = qs
                .iter()
                .filter(|q| **q >= cfg.gate.min_persistence)
                .count() as f64
                / k;
            if m < cfg.gate.min_persistence || pass < cfg.min_segment_pass || m < cfg.min_z * se {
                return None;
            }
        }
        m - cfg.stability_penalty * sd
    };
    if stable <= 0.0 {
        return None;
    }

    // --- aliasing guard for sin/cos (only evaluated for the few trees that contain one)
    if cfg.trig_max_arg > 0.0 && contains_trig(node) {
        let cols: Vec<&[Vec<f64>]> = ctx.segs.iter().map(|s| s.cols.as_slice()).collect();
        if !trig_args_bounded(node, &cols, cfg.trig_max_arg) {
            return None;
        }
    }

    Some(Evaluation {
        score: stable - cfg.parsimony(nodes),
        quality: stable,
        informative,
    })
}

// ---------------------------------------------------------------------------------------
// Selection
// ---------------------------------------------------------------------------------------

/// k-tournament: draw `k` individuals uniformly with replacement, return the best
/// (ties -> lowest index, so the result is a pure function of the RNG stream).
fn tournament_pick<'a>(rng: &mut StdRng, pop: &'a [Scored], k: usize) -> &'a Scored {
    let mut best = rng.gen_range(0..pop.len());
    for _ in 1..k {
        let cand = rng.gen_range(0..pop.len());
        if pop[cand].score > pop[best].score || (pop[cand].score == pop[best].score && cand < best)
        {
            best = cand;
        }
    }
    &pop[best]
}

fn by_score_desc(a: &Scored, b: &Scored) -> std::cmp::Ordering {
    b.score
        .partial_cmp(&a.score)
        .unwrap_or(std::cmp::Ordering::Equal)
        .then_with(|| a.key.cmp(&b.key))
}

fn breed_child(
    rng: &mut StdRng,
    gen: u32,
    population: &[Scored],
    ops: &Ops,
    cfg: &Cfg,
) -> (Node, Breed) {
    if gen == 0 || population.len() < 2 {
        return (init_tree(rng, ops, cfg), Breed::Immigrant);
    }
    let kind = pick_breed(rng, cfg);
    let node = match kind {
        Breed::Crossover => {
            let recipient = tournament_pick(rng, population, cfg.tournament);
            let donor = tournament_pick(rng, population, cfg.tournament);
            crossover(rng, &recipient.node, &donor.node, cfg)
        }
        Breed::Subtree => {
            let parent = tournament_pick(rng, population, cfg.tournament);
            subtree_mutation(rng, &parent.node, cfg, ops)
        }
        Breed::Hoist => {
            let parent = tournament_pick(rng, population, cfg.tournament);
            hoist_mutation(rng, &parent.node)
        }
        Breed::Point => {
            let parent = tournament_pick(rng, population, cfg.tournament);
            point_mutation_ops(rng, &parent.node, cfg, ops)
        }
        Breed::Immigrant => init_tree(rng, ops, cfg),
    };
    (node, kind)
}

/// Pooled evaluation values (all segments concatenated), ranked unless the metric is pearson.
fn rep_of(node: &Node, ctx: &Ctx, use_rank: bool) -> Vec<f64> {
    let values: Vec<f64> = ctx
        .segs
        .iter()
        .flat_map(|s| eval_node(node, &s.cols))
        .collect();
    if use_rank {
        ranks(&values)
    } else {
        values
    }
}

fn is_redundant(rep: &[f64], kept: &[(Scored, Vec<f64>)], threshold: f64) -> bool {
    kept.iter().any(|(_, prior)| {
        pearson(rep, prior)
            .map(|v| v.abs() >= threshold)
            .unwrap_or(false)
    })
}

fn child_seed(base: u64, c: usize) -> u64 {
    base ^ (c as u64).wrapping_mul(0x9E37_79B9_7F4A_7C15)
}

// ---------------------------------------------------------------------------------------
// Driver
// ---------------------------------------------------------------------------------------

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
    let rows = terminals[0].len();
    if terminals.iter().any(|c| c.len() != rows) {
        return Err("GP terminal columns must all have the same length".into());
    }
    if let Some(t) = target {
        if t.len() < rows {
            return Err("GP target must be at least as long as the terminal columns".into());
        }
    }
    if cfg.threads > 0 {
        let pool = rayon::ThreadPoolBuilder::new()
            .num_threads(cfg.threads)
            .build()
            .map_err(|e| e.to_string())?;
        pool.install(|| run(terminals, names, cfg, target))
    } else {
        run(terminals, names, cfg, target)
    }
}

fn run(
    terminals: &[Vec<f64>],
    names: &[String],
    cfg: &Cfg,
    target: Option<&[f64]>,
) -> Result<serde_json::Value, String> {
    let (ctx, starts, seg_len, head) = build_ctx(terminals, cfg, target);
    let ops = Ops::from_cfg(cfg, terminals.len());
    let pop_size = cfg.candidate_budget();
    let hall_cap = cfg.archive_budget().max(cfg.survivor_budget());
    let total_gens = cfg.levels + cfg.evo_generations;

    let mut seen: HashSet<String> = HashSet::new();
    let use_rank = cfg.primary_metric != "pearson";
    let mut hall: Vec<(Scored, Vec<f64>)> = Vec::new();
    let mut population: Vec<Scored> = Vec::new();
    let mut gen_stats = Vec::new();
    let mut best_per_gen: Vec<f64> = Vec::new();

    for gen in 0..total_gens {
        let n_children = if gen < cfg.levels {
            pop_size
        } else {
            cfg.evo_children.max(1)
        };
        let base_seed = cfg.seed.wrapping_add((gen as u64).wrapping_mul(1_000_003));

        // 1. propose (parallel, deterministic: one RNG stream per child index)
        let proposals: Vec<(Node, Breed)> = (0..n_children)
            .into_par_iter()
            .map(|c| {
                let mut rng = StdRng::seed_from_u64(child_seed(base_seed, c));
                breed_child(&mut rng, gen, &population, &ops, cfg)
            })
            .filter(|(node, _)| {
                node_count(node) <= cfg.max_nodes
                    && depth(node) <= cfg.max_depth
                    && valid_index(node, terminals.len())
            })
            .collect();
        let proposed = proposals.len();

        // 2. drop structural duplicates of anything already evaluated (fitness is a pure
        //    function of the tree, so re-evaluating would only waste time)
        let mut fresh: Vec<(Node, String)> = Vec::new();
        for (node, _) in proposals {
            let key = formula(&node);
            if seen.insert(key.clone()) {
                fresh.push((node, key));
            }
        }
        let unique_n = fresh.len();

        // 3. evaluate (parallel, order preserving)
        let scored: Vec<Scored> = fresh
            .into_par_iter()
            .filter_map(|(node, key)| {
                evaluate(&node, &ctx).map(|e| Scored {
                    nodes: node_count(&node),
                    node,
                    key,
                    score: e.score,
                    quality: e.quality,
                    informative: e.informative,
                })
            })
            .collect();
        let valid_n = scored.len();

        // 4. diverse hall of fame + elitist next population.
        //    The hall is a decorrelated archive: this generation's best-per-niche are merged
        //    with the existing hall by the same greedy filter, so the best member of every
        //    niche is carried forward and near-duplicates of one winner cannot crowd out the
        //    other niches.  (A plain "top-N by score" hall collapsed to a single niche.)
        let mut ordered = scored.clone();
        ordered.sort_by(by_score_desc);
        let mut gen_best: Vec<(Scored, Vec<f64>)> = Vec::new();
        for cand in ordered {
            if gen_best.len() >= cfg.survivor_budget() {
                break;
            }
            let rep = rep_of(&cand.node, &ctx, use_rank);
            if !is_redundant(&rep, &gen_best, cfg.correlation_threshold) {
                gen_best.push((cand, rep));
            }
        }
        let mut merged: Vec<(Scored, Vec<f64>)> = hall.drain(..).chain(gen_best).collect();
        merged.sort_by(|x, y| by_score_desc(&x.0, &y.0));
        let mut new_hall: Vec<(Scored, Vec<f64>)> = Vec::new();
        for item in merged {
            if new_hall.len() >= hall_cap {
                break;
            }
            if !is_redundant(&item.1, &new_hall, cfg.correlation_threshold) {
                new_hall.push(item);
            }
        }
        hall = new_hall;
        let elite_n = ((cfg.elite_frac * pop_size as f64).ceil() as usize).min(hall.len());
        let elite_keys: HashSet<&str> = hall
            .iter()
            .take(elite_n)
            .map(|s| s.0.key.as_str())
            .collect();
        let mut next: Vec<Scored> = hall.iter().take(elite_n).map(|s| s.0.clone()).collect();
        next.extend(
            scored
                .iter()
                .filter(|s| !elite_keys.contains(s.key.as_str()))
                .cloned(),
        );
        population = next;

        let best = hall.first().map(|s| s.0.score).unwrap_or(f64::NEG_INFINITY);
        best_per_gen.push(best);
        gen_stats.push(serde_json::json!({
            "level": gen,
            "candidates": proposed,
            "unique": unique_n,
            "survivors": valid_n,
            "elites_carried": elite_n,
            "best_score": best,
        }));
    }

    // ---- final library: the hall is already decorrelated and sorted by score
    let kept: Vec<&(Scored, Vec<f64>)> = hall.iter().take(cfg.survivor_budget()).collect();

    let features: Vec<serde_json::Value> = kept
        .iter()
        .enumerate()
        .map(|(index, item)| {
            let c = &item.0;
            serde_json::json!({
                "name": format!("gp_{index:04}"),
                "formula": formula(&c.node),
                "tree": c.node,
                "nodes": c.nodes,
                "score": c.score,
                "quality": c.quality,
                "informative_fraction": c.informative,
            })
        })
        .collect();

    Ok(serde_json::json!({
        "terminals": names,
        "features": features,
        "stats": {
            "search": "native-rust-causal-gp",
            "algorithm": "generational-gp-tournament-elitist",
            "objective": if target.is_some() { "target_rank_ic_stability" } else { "temporal_persistence_stability" },
            "levels": gen_stats,
            "best_score_per_generation": best_per_gen,
            "candidate_budget_per_level": cfg.candidate_budget(),
            "survivor_budget": cfg.survivor_budget(),
            "archive_size": features.len(),
            "hall_of_fame_size": hall.len(),
            "max_depth": cfg.max_depth,
            "max_nodes": cfg.max_nodes,
            "evaluation": {
                "segments": starts.len(),
                "segment_rows": seg_len,
                "segment_starts": starts,
                "head_skipped": head,
                "fit_rows": terminals[0].len(),
                "persistence_lag": ctx.lag,
            },
            "seed": cfg.seed
        }
    }))
}

/// Test hook: quality (stability-adjusted fitness before parsimony) of one tree over a full
/// fit window, or None if the tree is rejected.  Compiled only for tests.
#[cfg(test)]
pub fn evaluate_for_test(
    node: &Node,
    terminals: &[Vec<f64>],
    cfg: &Cfg,
    target: Option<&[f64]>,
) -> Option<f64> {
    let (ctx, _, _, _) = build_ctx(terminals, cfg, target);
    evaluate(node, &ctx).map(|e| e.quality)
}

/// Test hook: breed `n` children from `parents` (scored by index, so later = fitter) with the
/// production breeding code path (tournament selection + all operators).
#[cfg(test)]
pub fn test_breed(
    parents: &[Node],
    n: usize,
    seed: u64,
    cfg: &Cfg,
    n_vars: usize,
) -> Vec<(Node, Breed)> {
    let ops = Ops::from_cfg(cfg, n_vars);
    let pop: Vec<Scored> = parents
        .iter()
        .enumerate()
        .map(|(i, node)| Scored {
            node: node.clone(),
            key: formula(node),
            score: i as f64,
            quality: 0.0,
            informative: 1.0,
            nodes: node_count(node),
        })
        .collect();
    (0..n)
        .map(|c| {
            let mut rng = StdRng::seed_from_u64(child_seed(seed, c));
            breed_child(&mut rng, 1, &pop, &ops, cfg)
        })
        .collect()
}

/// Test hook: mean normalised fitness rank (0 = worst, 1 = best) of `draws` tournament winners.
#[cfg(test)]
pub fn test_tournament_mean_rank(pop_n: usize, k: usize, draws: usize, seed: u64) -> f64 {
    let pop: Vec<Scored> = (0..pop_n)
        .map(|i| Scored {
            node: Node::Const { value: 0.0 },
            key: i.to_string(),
            score: i as f64,
            quality: 0.0,
            informative: 1.0,
            nodes: 1,
        })
        .collect();
    let mut rng = StdRng::seed_from_u64(seed);
    let total: f64 = (0..draws)
        .map(|_| tournament_pick(&mut rng, &pop, k).score)
        .sum();
    total / draws as f64 / (pop_n - 1) as f64
}

#[cfg(test)]
pub fn test_pick_breed(n: usize, seed: u64, cfg: &Cfg) -> Vec<Breed> {
    let mut rng = StdRng::seed_from_u64(seed);
    (0..n).map(|_| pick_breed(&mut rng, cfg)).collect()
}
