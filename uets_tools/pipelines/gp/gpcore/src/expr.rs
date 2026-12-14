//! Expression trees and causal kernels used by the native GP engine.

use serde::{Deserialize, Serialize};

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
        Node::Un { a, .. } | Node::Tmp { a, .. } | Node::Partial { a, .. } => valid_index(a, n_vars),
        Node::Bin { a, b, .. } => valid_index(a, n_vars) && valid_index(b, n_vars),
    }
}

pub fn eval_node(node: &Node, terminals: &[Vec<f64>]) -> Vec<f64> {
    let rows = terminals.first().map(Vec::len).unwrap_or(0);
    match node {
        Node::Var { idx } => terminals
            .get(*idx)
            .cloned()
            .unwrap_or_else(|| vec![f64::NAN; rows]),
        Node::Const { value } => vec![*value; rows],
        Node::Un { f, a } => {
            let values = eval_node(a, terminals);
            values
                .into_iter()
                .map(|value| match f {
                    Un::Sin => value.sin(),
                    Un::Cos => value.cos(),
                    Un::Sqrt => if value.is_finite() { value.abs().sqrt() } else { f64::NAN },
                    Un::Pow2 => if value.is_finite() { value * value } else { f64::NAN },
                    Un::Pow3 => if value.is_finite() { value * value * value } else { f64::NAN },
                    Un::Abs => value.abs(),
                    Un::SLog => if value.is_finite() {
                        if value.abs() < 1.0e-12 { 0.0 } else { value.abs().ln() }
                    } else { f64::NAN },
                    Un::Neg => -value,
                    Un::Log => if value.is_finite() && value.abs() > 1.0e-12 {
                        value.abs().ln()
                    } else if value.is_finite() {
                        0.0
                    } else {
                        f64::NAN
                    },
                })
                .collect()
        }
        Node::Bin { f, a, b } => {
            let left = eval_node(a, terminals);
            let right = eval_node(b, terminals);
            left.into_iter()
                .zip(right)
                .map(|(a, b)| match f {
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
                                0.0
                            }
                        } else {
                            f64::NAN
                        }
                    }
                })
                .collect()
        }
        Node::Tmp { f, w, a } => {
            let values = eval_node(a, terminals);
            eval_temporal(f, *w as usize, &values)
        }
        Node::Partial { wrt: _, a } => eval_node(a, terminals),
    }
}

fn eval_temporal(op: &Tmp, window: usize, values: &[f64]) -> Vec<f64> {
    match op {
        Tmp::Lag => {
            let mut out = vec![f64::NAN; values.len()];
            for i in window..values.len() {
                out[i] = values[i - window];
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

fn rolling(values: &[f64], window: usize, std: bool) -> Vec<f64> {
    if window == 0 {
        return vec![f64::NAN; values.len()];
    }
    let mut out = vec![f64::NAN; values.len()];
    for end in window - 1..values.len() {
        let start = end + 1 - window;
        let mut sum = 0.0f64;
        let mut count = 0usize;
        let mut items = Vec::with_capacity(window);
        for &value in &values[start..=end] {
            if value.is_finite() {
                sum += value;
                count += 1;
                items.push(value);
            }
        }
        if count == window {
            let mean = sum / count as f64;
            if std {
                let mut variance = 0.0;
                for value in items {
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
        let lag = Node::Tmp { f: Tmp::Lag, w: 1, a: Box::new(Node::Var { idx: 0 }) };
        let diff = Node::Tmp { f: Tmp::Diff, w: 1, a: Box::new(Node::Var { idx: 0 }) };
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
}
