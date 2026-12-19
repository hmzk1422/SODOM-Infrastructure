//! PyO3 boundary for the native causal GP engine.

pub mod expr;
pub mod search;
pub mod sim;

use expr::{eval_node, Node};
use numpy::{PyArray1, PyArray2, PyReadonlyArray1, PyReadonlyArray2};
use pyo3::prelude::*;
use rand::SeedableRng;
use search::Cfg;

fn normalize_columns(
    raw: &[Vec<f64>],
    window: usize,
    min_periods: usize,
    clip_z: f64,
) -> Vec<Vec<f64>> {
    raw.iter()
        .map(|column| {
            let mut out = vec![f64::NAN; column.len()];
            if window == 0 {
                return out;
            }
            for end in 0..column.len() {
                let start = end.saturating_sub(window - 1);
                let mut sum = 0.0;
                let mut sum_sq = 0.0;
                let mut count = 0usize;
                for &value in &column[start..=end] {
                    if value.is_finite() {
                        sum += value;
                        sum_sq += value * value;
                        count += 1;
                    }
                }
                let required = min_periods.max(1);
                if count >= required {
                    let mean = sum / count as f64;
                    let variance = (sum_sq / count as f64 - mean * mean).max(0.0);
                    let value = column[end];
                    if value.is_finite() {
                        if variance > 1.0e-18 {
                            let z = (value - mean) / variance.sqrt();
                            out[end] = z.clamp(-clip_z, clip_z);
                        } else {
                            // A constant window has zero standard deviation: every
                            // observation is exactly at the mean, so its z-score is 0.
                            // Emitting NaN here used to poison every formula built on a
                            // sparse/zero-inflated terminal (e.g. a flow feature that is
                            // zero for most of the session), which then dropped ~97% of
                            // rows from the OOD encoder's complete-window mask.
                            out[end] = 0.0;
                        }
                    }
                }
            }
            out
        })
        .collect()
}

fn matrix_columns(values: PyReadonlyArray2<'_, f64>) -> PyResult<(usize, usize, Vec<Vec<f64>>)> {
    let array = values.as_array();
    let rows = array.nrows();
    let cols = array.ncols();
    let mut columns = Vec::with_capacity(cols);
    for column in 0..cols {
        columns.push(array.column(column).iter().copied().collect());
    }
    Ok((rows, cols, columns))
}

#[pyfunction]
#[pyo3(signature = (values, threshold, metric, verify_rows=12000, threads=0))]
fn correlation_prune(
    py: Python<'_>,
    values: PyReadonlyArray2<'_, f64>,
    threshold: f64,
    metric: &str,
    verify_rows: usize,
    threads: usize,
) -> PyResult<Vec<usize>> {
    let (_rows, _cols, columns) = matrix_columns(values)?;
    let kept = sim::redundancy_prune(&columns, threshold, metric, verify_rows);
    let _ = py;
    let _ = threads;
    Ok(kept)
}

#[pyfunction]
#[pyo3(signature = (raw, names, input_columns=None, window=500, min_periods=50, clip_z=8.0))]
fn prepare_terminals<'py>(
    py: Python<'py>,
    raw: PyReadonlyArray2<'py, f64>,
    names: Vec<String>,
    input_columns: Option<Vec<String>>,
    window: usize,
    min_periods: usize,
    clip_z: f64,
) -> PyResult<(Bound<'py, PyArray2<f64>>, Vec<String>)> {
    let array = raw.as_array();
    let rows = array.nrows();
    let mut columns = Vec::new();
    let mut selected_names = Vec::new();
    for (index, name) in names.iter().enumerate() {
        if let Some(allowed) = &input_columns {
            if !allowed.contains(name) {
                continue;
            }
        }
        if index < array.ncols() {
            selected_names.push(name.clone());
            columns.push(array.column(index).iter().copied().collect::<Vec<_>>());
        }
    }
    let normalized = normalize_columns(&columns, window, min_periods, clip_z);
    let mut matrix = vec![vec![f64::NAN; selected_names.len()]; rows];
    for (column, values) in normalized.iter().enumerate() {
        for (row, &value) in values.iter().enumerate() {
            matrix[row][column] = value;
        }
    }
    let result = PyArray2::from_vec2_bound(py, &matrix)
        .map_err(|error| PyErr::new::<pyo3::exceptions::PyValueError, _>(error.to_string()))?;
    Ok((result, selected_names))
}

#[pyfunction]
fn default_config_json() -> PyResult<String> {
    serde_json::to_string(&Cfg::default())
        .map_err(|error| PyErr::new::<pyo3::exceptions::PyValueError, _>(error.to_string()))
}

#[pyfunction]
#[pyo3(name = "search", signature = (terminals, names, cfg_json, target=None))]
fn run_search(
    py: Python<'_>,
    terminals: PyReadonlyArray2<'_, f64>,
    names: Vec<String>,
    cfg_json: &str,
    target: Option<PyReadonlyArray1<'_, f64>>,
) -> PyResult<String> {
    let cfg: Cfg = serde_json::from_str(cfg_json)
        .map_err(|error| PyErr::new::<pyo3::exceptions::PyValueError, _>(error.to_string()))?;
    let (_rows, _cols, columns) = matrix_columns(terminals)?;
    let target_values = target.map(|values| values.as_array().iter().copied().collect::<Vec<_>>());
    let library = search::search(&columns, &names, &cfg, target_values.as_deref())
        .map_err(|error| PyErr::new::<pyo3::exceptions::PyValueError, _>(error))?;
    let result = serde_json::to_string(&library)
        .map_err(|error| PyErr::new::<pyo3::exceptions::PyValueError, _>(error.to_string()));
    let _ = py;
    result
}

#[pyfunction]
#[pyo3(signature = (terminals, library_json, threads=0))]
fn transform<'py>(
    py: Python<'py>,
    terminals: PyReadonlyArray2<'py, f64>,
    library_json: &str,
    threads: usize,
) -> PyResult<Bound<'py, PyArray2<f32>>> {
    let library: serde_json::Value = serde_json::from_str(library_json)
        .map_err(|error| PyErr::new::<pyo3::exceptions::PyValueError, _>(error.to_string()))?;
    let (_rows, _cols, columns) = matrix_columns(terminals)?;
    let features = library
        .get("features")
        .and_then(|value| value.as_array())
        .ok_or_else(|| {
            PyErr::new::<pyo3::exceptions::PyValueError, _>("library features must be an array")
        })?;
    let rows = columns.first().map(Vec::len).unwrap_or(0);
    let mut values = vec![vec![0.0f32; features.len()]; rows];
    for (feature_index, feature) in features.iter().enumerate() {
        let tree = feature.get("tree").ok_or_else(|| {
            PyErr::new::<pyo3::exceptions::PyValueError, _>("feature tree is missing")
        })?;
        let node: Node = serde_json::from_value(tree.clone())
            .map_err(|error| PyErr::new::<pyo3::exceptions::PyValueError, _>(error.to_string()))?;
        let output = eval_node(&node, &columns);
        for (row, &value) in output.iter().enumerate() {
            values[row][feature_index] = if value.is_finite() {
                value as f32
            } else {
                f32::NAN
            };
        }
    }
    let _ = threads;
    let result = PyArray2::from_vec2_bound(py, &values)
        .map_err(|error| PyErr::new::<pyo3::exceptions::PyValueError, _>(error.to_string()))?;
    Ok(result)
}

#[pyfunction]
fn eval_tree<'py>(
    py: Python<'py>,
    tree_json: &str,
    terminals: PyReadonlyArray2<'py, f64>,
) -> PyResult<Bound<'py, PyArray1<f64>>> {
    let node: Node = serde_json::from_str(tree_json)
        .map_err(|error| PyErr::new::<pyo3::exceptions::PyValueError, _>(error.to_string()))?;
    let (_rows, _cols, columns) = matrix_columns(terminals)?;
    let values = eval_node(&node, &columns);
    Ok(PyArray1::from_vec_bound(py, values))
}

#[pyfunction]
fn eval_trees(
    py: Python<'_>,
    trees: Vec<String>,
    terminals: PyReadonlyArray2<'_, f64>,
    threads: usize,
) -> PyResult<f64> {
    let (_rows, _cols, columns) = matrix_columns(terminals)?;
    let mut sum = 0.0;
    let mut count = 0usize;
    for tree_json in trees {
        let node: Node = serde_json::from_str(&tree_json)
            .map_err(|error| PyErr::new::<pyo3::exceptions::PyValueError, _>(error.to_string()))?;
        let values = eval_node(&node, &columns);
        let variance = sim::variance(&values);
        if variance > 0.0 {
            sum += variance.sqrt();
            count += 1;
        }
    }
    let _ = py;
    let _ = threads;
    Ok(if count == 0 { 0.0 } else { sum / count as f64 })
}

#[pyfunction]
fn sample_trees(n_vars: usize, count: usize, depth: u32, cfg_json: &str) -> PyResult<Vec<String>> {
    let cfg: Cfg = serde_json::from_str(cfg_json)
        .map_err(|error| PyErr::new::<pyo3::exceptions::PyValueError, _>(error.to_string()))?;
    let dummy: Vec<Vec<f64>> = (0..n_vars).map(|_| Vec::new()).collect();
    let mut rng = rand::rngs::StdRng::seed_from_u64(cfg.seed);
    let archive = Vec::new();
    let mut result = Vec::new();
    for _ in 0..count {
        let node = search::random_node_public(&mut rng, &dummy, &archive, &cfg, depth);
        result.push(
            serde_json::to_string(&node).map_err(|error| {
                PyErr::new::<pyo3::exceptions::PyValueError, _>(error.to_string())
            })?,
        );
    }
    Ok(result)
}

#[pyfunction]
fn dedupe(
    py: Python<'_>,
    values: PyReadonlyArray2<'_, f64>,
    cfg_json: &str,
) -> PyResult<(Vec<usize>, Vec<usize>, String)> {
    let cfg: Cfg = serde_json::from_str(cfg_json)
        .map_err(|error| PyErr::new::<pyo3::exceptions::PyValueError, _>(error.to_string()))?;
    let (_rows, cols, columns) = matrix_columns(values)?;
    let kept = sim::redundancy_prune(
        &columns,
        cfg.correlation_threshold,
        &cfg.primary_metric,
        cfg.verify_rows,
    );
    let kept_set: std::collections::BTreeSet<usize> = kept.iter().copied().collect();
    let rejected: Vec<usize> = (0..cols)
        .filter(|index| !kept_set.contains(index))
        .collect();
    let json = serde_json::json!({
        "kept": kept,
        "rejected": rejected,
        "threshold": cfg.correlation_threshold,
        "metric": cfg.primary_metric
    })
    .to_string();
    let _ = py;
    Ok((kept, rejected, json))
}

#[pyfunction]
fn normalize<'py>(
    py: Python<'py>,
    x: PyReadonlyArray2<'py, f64>,
    window: usize,
    min_periods: usize,
    clip_z: f64,
) -> PyResult<Bound<'py, PyArray2<f64>>> {
    let (_rows, _cols, columns) = matrix_columns(x)?;
    let normalized = normalize_columns(&columns, window, min_periods, clip_z);
    let row_count = columns.first().map(Vec::len).unwrap_or(0);
    let mut matrix = vec![vec![f64::NAN; normalized.len()]; row_count];
    for (column, values) in normalized.iter().enumerate() {
        for (row, &value) in values.iter().enumerate() {
            matrix[row][column] = value;
        }
    }
    let result = PyArray2::from_vec2_bound(py, &matrix)
        .map_err(|error| PyErr::new::<pyo3::exceptions::PyValueError, _>(error.to_string()))?;
    Ok(result)
}

#[pymodule]
fn gpcore(module: &Bound<'_, PyModule>) -> PyResult<()> {
    module.add_function(wrap_pyfunction!(prepare_terminals, module)?)?;
    module.add_function(wrap_pyfunction!(default_config_json, module)?)?;
    module.add_function(wrap_pyfunction!(correlation_prune, module)?)?;
    module.add_function(wrap_pyfunction!(run_search, module)?)?;
    module.add_function(wrap_pyfunction!(transform, module)?)?;
    module.add_function(wrap_pyfunction!(eval_tree, module)?)?;
    module.add_function(wrap_pyfunction!(eval_trees, module)?)?;
    module.add_function(wrap_pyfunction!(sample_trees, module)?)?;
    module.add_function(wrap_pyfunction!(dedupe, module)?)?;
    module.add_function(wrap_pyfunction!(normalize, module)?)?;
    Ok(())
}
