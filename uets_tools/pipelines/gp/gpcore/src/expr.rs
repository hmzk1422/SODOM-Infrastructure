//! Expression trees and causal kernels used by the native GP engine.

use serde::{Deserialize, Serialize};
use std::borrow::Cow;

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Un {
    Sin,
    Cos,
    Sqrt,
    Pow2,
    Pow3,
    Abs,
    SLog,
    Neg,
    Log,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Bin {
    Add,
    Sub,
    Mul,
    Div,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Tmp {
    Lag,
    Diff,
    Deriv,
    RollMean,
    RollStd,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(tag = "op", rename_all = "snake_case")]
pub enum Node {
    Var { idx: usize },
    Const { value: f64 },
    Un { f: Un, a: Box<Node> },
    Bin { f: Bin, a: Box<Node>, b: Box<Node> },
    Tmp { f: Tmp, w: u32, a: Box<Node> },
    Partial { wrt: usize, a: Box<Node> },
}

pub fn node_count(node: &Node) -> usize {
    1 + match node {
        Node::Var { .. } | Node::Const { .. } => 0,
        Node::Un { a, .. } | Node::Tmp { a, .. } | Node::Partial { a, .. } => node_count(a),
        Node::Bin { a, b, .. } => node_count(a) + node_count(b),
    }
}

pub fn depth(node: &Node) -> u32 {
    1 + match node {
        Node::Var { .. } | Node::Const { .. } => 0,
        Node::Un { a, .. } | Node::Tmp { a, .. } | Node::Partial { a, .. } => depth(a),
        Node::Bin { a, b, .. } => depth(a).max(depth(b)),
    }
}

pub fn valid_index(node: &Node, n_vars: usize) -> bool {
    match node {
        Node::Var { idx } => *idx < n_vars,
        Node::Const { .. } => true,
        Node::Un { a, .. } | Node::Tmp { a, .. } | Node::Partial { a, .. } => {
            valid_index(a, n_vars)
        }
        Node::Bin { a, b, .. } => valid_index(a, n_vars) && valid_index(b, n_vars),
    }
}

// ---------------------------------------------------------------------------------------
// Pre-order subtree addressing (index 0 = root, then `a`, then `b`).  Used by the genetic
// operators so crossover / mutation can splice real subtrees.
// ---------------------------------------------------------------------------------------

fn locate<'a>(
    node: &'a Node,
    target: usize,
    counter: &mut usize,
    level: u32,
) -> Option<(&'a Node, u32)> {
    let here = *counter;
    *counter += 1;
    if here == target {
        return Some((node, level));
    }
    match node {
        Node::Var { .. } | Node::Const { .. } => None,
        Node::Un { a, .. } | Node::Tmp { a, .. } | Node::Partial { a, .. } => {
            locate(a, target, counter, level + 1)
        }
        Node::Bin { a, b, .. } => {
            locate(a, target, counter, level + 1).or_else(|| locate(b, target, counter, level + 1))
        }
    }
}

/// The subtree rooted at pre-order index `idx`.
pub fn subtree_at(node: &Node, idx: usize) -> Option<&Node> {
    let mut counter = 0usize;
    locate(node, idx, &mut counter, 1).map(|(found, _)| found)
}

/// 1-based depth level of the node at pre-order index `idx` (root = 1).
pub fn level_at(node: &Node, idx: usize) -> Option<u32> {
    let mut counter = 0usize;
    locate(node, idx, &mut counter, 1).map(|(_, level)| level)
}

fn replace_rec(node: &Node, target: usize, counter: &mut usize, replacement: &Node) -> Node {
    let here = *counter;
    *counter += 1;
    if here == target {
        // keep the pre-order counter aligned with the ORIGINAL tree
        *counter += node_count(node) - 1;
        return replacement.clone();
    }
    match node {
        Node::Var { .. } | Node::Const { .. } => node.clone(),
        Node::Un { f, a } => Node::Un {
            f: *f,
            a: Box::new(replace_rec(a, target, counter, replacement)),
        },
        Node::Tmp { f, w, a } => Node::Tmp {
            f: *f,
            w: *w,
            a: Box::new(replace_rec(a, target, counter, replacement)),
        },
        Node::Partial { wrt, a } => Node::Partial {
            wrt: *wrt,
            a: Box::new(replace_rec(a, target, counter, replacement)),
        },
        Node::Bin { f, a, b } => {
            let left = replace_rec(a, target, counter, replacement);
            let right = replace_rec(b, target, counter, replacement);
            Node::Bin {
                f: *f,
                a: Box::new(left),
                b: Box::new(right),
            }
        }
    }
}

/// A copy of `node` whose subtree at pre-order index `idx` is replaced by `replacement`.
pub fn replace_at(node: &Node, idx: usize, replacement: &Node) -> Node {
    let mut counter = 0usize;
    replace_rec(node, idx, &mut counter, replacement)
}

// ---------------------------------------------------------------------------------------
// Evaluation.  Arithmetic is byte-for-byte the previous arithmetic; the only change is that
// terminal columns are borrowed instead of cloned at every leaf.
// ---------------------------------------------------------------------------------------

#[inline]
fn apply_un(f: Un, value: f64) -> f64 {
    match f {
        Un::Sin => value.sin(),
        Un::Cos => value.cos(),
        Un::Sqrt => {
            if value.is_finite() {
                value.abs().sqrt()
            } else {
                f64::NAN
            }
        }
        Un::Pow2 => {
            if value.is_finite() {
                value * value
            } else {
                f64::NAN
            }
        }
        Un::Pow3 => {
            if value.is_finite() {
                value * value * value
            } else {
                f64::NAN
            }
        }
        Un::Abs => value.abs(),
        Un::SLog => {
            if value.is_finite() {
                if value.abs() < 1.0e-12 {
                    0.0
                } else {
                    value.abs().ln()
                }
            } else {
                f64::NAN
            }
        }
        Un::Neg => -value,
        Un::Log => {
            if value.is_finite() && value.abs() > 1.0e-12 {
                value.abs().ln()
            } else if value.is_finite() {
                0.0
            } else {
                f64::NAN
            }
        }
    }
}

#[inline]
fn apply_bin(f: Bin, a: f64, b: f64) -> f64 {
    match f {
        Bin::Add => a + b,
        Bin::Sub => a - b,
        Bin::Mul => a * b,
        Bin::Div => {
            if a.is_finite() && b.is_finite() {
                if b.abs() > 1.0e-12 {
                    a / b
                } else {
                    // Protected division: an undefined ratio is neutral (0),
                    // not NaN.  A NaN here would propagate through every
                    // derived formula (ratio-of-ratio, rolling mean, ...)
                    // and silently remove 32-row windows from the OOD
                    // encoder, unlike log/slog which already return 0.
                    //
                    // NOTE: because this is finite, `valid_fraction` cannot see it.  The
                    // search and the all-rows screen therefore also gate on
                    // `sim::informative_fraction`, which does.
                    0.0
                }
            } else {
                f64::NAN
            }
        }
    }
}

fn eval_cow<'a>(node: &Node, terminals: &'a [Vec<f64>], rows: usize) -> Cow<'a, [f64]> {
    match node {
        Node::Var { idx } => match terminals.get(*idx) {
            Some(column) => Cow::Borrowed(column.as_slice()),
            None => Cow::Owned(vec![f64::NAN; rows]),
        },
        Node::Const { value } => Cow::Owned(vec![*value; rows]),
        Node::Un { f, a } => {
            let values = eval_cow(a, terminals, rows);
            Cow::Owned(values.iter().map(|&value| apply_un(*f, value)).collect())
        }
        Node::Bin { f, a, b } => {
            let left = eval_cow(a, terminals, rows);
            let right = eval_cow(b, terminals, rows);
            Cow::Owned(
                left.iter()
                    .zip(right.iter())
                    .map(|(&x, &y)| apply_bin(*f, x, y))
                    .collect(),
            )
        }
        Node::Tmp { f, w, a } => {
            let values = eval_cow(a, terminals, rows);
            Cow::Owned(eval_temporal(f, *w as usize, &values))
        }
        Node::Partial { wrt: _, a } => eval_cow(a, terminals, rows),
    }
}

pub fn eval_node(node: &Node, terminals: &[Vec<f64>]) -> Vec<f64> {
    let rows = terminals.first().map(Vec::len).unwrap_or(0);
    eval_cow(node, terminals, rows).into_owned()
}

fn eval_temporal(op: &Tmp, window: usize, values: &[f64]) -> Vec<f64> {
    match op {
        Tmp::Lag => {
            let mut out = vec![f64::NAN; values.len()];
            if window <= values.len() {
                out[window..].copy_from_slice(&values[..values.len() - window]);
            }
            out
        }
        Tmp::Diff => {
            let mut out = vec![f64::NAN; values.len()];
            for i in window..values.len() {
                out[i] = values[i] - values[i - window];
            }
            out
        }
        Tmp::Deriv => {
            let mut out = vec![f64::NAN; values.len()];
            if window == 0 {
                return out;
            }
            for i in window..values.len() {
                out[i] = (values[i] - values[i - window]) / window as f64;
            }
            out
        }
        Tmp::RollMean => rolling(values, window, false),
        Tmp::RollStd => rolling(values, window, true),
    }
}

/// Same summation order as before (so results are bit-identical) but without the
/// per-row `Vec` allocation: the second pass re-reads the window slice.
fn rolling(values: &[f64], window: usize, std: bool) -> Vec<f64> {
    if window == 0 {
        return vec![f64::NAN; values.len()];
    }
    let mut out = vec![f64::NAN; values.len()];
    if window > values.len() {
        return out;
    }
    for end in window - 1..values.len() {
        let start = end + 1 - window;
        let slice = &values[start..=end];
        let mut sum = 0.0f64;
        let mut count = 0usize;
        for &value in slice {
            if value.is_finite() {
                sum += value;
                count += 1;
            }
        }
        if count == window {
            let mean = sum / count as f64;
            if std {
                let mut variance = 0.0;
                for &value in slice {
                    variance += (value - mean) * (value - mean);
                }
                out[end] = (variance / count as f64).sqrt();
            } else {
                out[end] = mean;
            }
        }
    }
    out
}

pub fn formula(node: &Node) -> String {
    match node {
        Node::Var { idx } => format!("x{idx}"),
        Node::Const { value } => format!("{value:.12}"),
        Node::Un { f, a } => {
            let name = match f {
                Un::Sin => "sin",
                Un::Cos => "cos",
                Un::Sqrt => "sqrt",
                Un::Pow2 => "square",
                Un::Pow3 => "pow3",
                Un::Abs => "abs",
                Un::SLog => "log",
                Un::Neg => "neg",
                Un::Log => "log",
            };
            format!("{name}({})", formula(a))
        }
        Node::Bin { f, a, b } => {
            let op = match f {
                Bin::Add => "+",
                Bin::Sub => "-",
                Bin::Mul => "*",
                Bin::Div => "/",
            };
            format!("({} {} {})", formula(a), op, formula(b))
        }
        Node::Tmp { f, w, a } => {
            let op = match f {
                Tmp::Lag => "lag",
                Tmp::Diff => "diff",
                Tmp::Deriv => "deriv",
                Tmp::RollMean => "rolling_mean",
                Tmp::RollStd => "rolling_std",
            };
            format!("{op}({}, {})", formula(a), w)
        }
        Node::Partial { wrt, a } => format!("partial({}, {})", wrt, formula(a)),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn lag_and_diff_are_causal() {
        let terminals = vec![vec![1.0, 2.0, 4.0, 7.0]];
        let lag = Node::Tmp {
            f: Tmp::Lag,
            w: 1,
            a: Box::new(Node::Var { idx: 0 }),
        };
        let diff = Node::Tmp {
            f: Tmp::Diff,
            w: 1,
            a: Box::new(Node::Var { idx: 0 }),
        };
        assert!(eval_node(&lag, &terminals)[0].is_nan());
        assert_eq!(eval_node(&lag, &terminals)[2], 2.0);
        assert_eq!(eval_node(&diff, &terminals)[3], 3.0);
    }

    #[test]
    fn protected_division_is_neutral_for_zero_denominator() {
        let terminals = vec![vec![1.0, 2.0, f64::NAN], vec![0.0, 2.0, 2.0]];
        let node = Node::Bin {
            f: Bin::Div,
            a: Box::new(Node::Var { idx: 0 }),
            b: Box::new(Node::Var { idx: 1 }),
        };
        let values = eval_node(&node, &terminals);
        assert_eq!(values[0], 0.0);
        assert_eq!(values[1], 1.0);
        assert!(values[2].is_nan());
    }

    #[test]
    fn subtree_addressing_roundtrips() {
        // ((x0 + x1) * sqrt(x2))   pre-order: 0:*  1:+  2:x0  3:x1  4:sqrt  5:x2
        let x = |i| Box::new(Node::Var { idx: i });
        let tree = Node::Bin {
            f: Bin::Mul,
            a: Box::new(Node::Bin {
                f: Bin::Add,
                a: x(0),
                b: x(1),
            }),
            b: Box::new(Node::Un {
                f: Un::Sqrt,
                a: x(2),
            }),
        };
        assert_eq!(node_count(&tree), 6);
        assert_eq!(subtree_at(&tree, 3), Some(&Node::Var { idx: 1 }));
        assert_eq!(level_at(&tree, 5), Some(3));
        // replacing the left subtree must not disturb the right subtree's addressing
        let swapped = replace_at(&tree, 1, &Node::Const { value: 9.0 });
        assert_eq!(formula(&swapped), "(9.000000000000 * sqrt(x2))");
        let swapped_right = replace_at(&tree, 4, &Node::Var { idx: 7 });
        assert_eq!(formula(&swapped_right), "((x0 + x1) * x7)");
        assert!(subtree_at(&tree, 6).is_none());
    }
}
