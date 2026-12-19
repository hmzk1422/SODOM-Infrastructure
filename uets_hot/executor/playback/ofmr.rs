use std::collections::BTreeMap;
use std::fs::{self, File};
use std::io::{BufWriter, Write};
use std::path::{Path, PathBuf};

use super::crypto_l2::{EventType, MergedRow, load_merged_parquet, prepare_playback};
use crate::core::feature::FeatureRow;
use crate::core::strategy::{Decision, MarketState, Position};
use crate::strategy::ofmr::{
    features::OfmrFeatures,
    settings::Settings,
    strategy::{OfmrStrategy, execution_barrier_fractions_from_features},
};
use crate::strategy::{ComputeFeatures, StateBuilder};
use arrow::array::{
    Array, BooleanArray, Float64Array, Int32Array, Int64Array, LargeStringArray, StringArray,
    TimestampMicrosecondArray, UInt64Array,
};
use arrow::record_batch::RecordBatch;
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;

const STATE_SPACE_FEATURES: [&str; 15] = [
    "spread_bps_z",
    "ma_slope_5",
    "rsi_x_ma",
    "ma_accel",
    "price_roc_3",
    "rsi_2",
    "sma_14",
    "ofi_z",
    "cvd_delta_z",
    "cvd_slope_z",
    "absorption_z",
    "tick_autocorr",
    "inst_ratio",
    "delta_divergence_z",
    "depth_imbalance_z",
];

struct StateSpaceRow {
    timestamp_ms: i64,
    session_id: i32,
    price: f64,
    volume: f64,
    bar_vol_std: f64,
    features: [f64; 15],
}

struct FoldSpec {
    start_ms: i64,
    end_ms: i64,
    model_path: PathBuf,
    expected_test_rows: Option<usize>,
    expected_train_rows: Option<usize>,
}

struct FoldModel {
    start_ms: i64,
    end_ms: i64,
    strategy: OfmrStrategy,
    expected_test_rows: Option<usize>,
    expected_train_rows: Option<usize>,
}

#[derive(Clone, Copy)]
struct ActiveBarriers {
    stop: f64,
    target: f64,
    risk_fraction: f64,
    long: bool,
}

impl ActiveBarriers {
    fn new(entry: f64, position: Position, stop_fraction: f64, target_fraction: f64) -> Self {
        let long = position == Position::Long;
        Self {
            stop: if long {
                entry * (1.0 - stop_fraction)
            } else {
                entry * (1.0 + stop_fraction)
            },
            target: if long {
                entry * (1.0 + target_fraction)
            } else {
                entry * (1.0 - target_fraction)
            },
            risk_fraction: stop_fraction,
            long,
        }
    }

    fn hit(self, price: f64) -> bool {
        if self.long {
            price <= self.stop || price >= self.target
        } else {
            price >= self.stop || price <= self.target
        }
    }
}

struct ParityTradeState {
    position: Position,
    entry_price: f64,
    entry_timestamp_ms: i64,
    last_exit_time_ms: i64,
    trades_this_hour: u32,
    current_hour: Option<i64>,
}

impl Default for ParityTradeState {
    fn default() -> Self {
        Self {
            position: Position::Flat,
            entry_price: 0.0,
            entry_timestamp_ms: 0,
            last_exit_time_ms: 0,
            trades_this_hour: 0,
            current_hour: None,
        }
    }
}

fn parity_update(
    strategy: &OfmrStrategy,
    state: &mut ParityTradeState,
    features: &FeatureRow,
    timestamp_ms: i64,
    price: f64,
    settings: &Settings,
) -> (i32, f64) {
    let hour = timestamp_ms.div_euclid(3_600_000);
    if state.current_hour != Some(hour) {
        state.trades_this_hour = 0;
        state.current_hour = Some(hour);
    }

    match state.position {
        Position::Flat => {
            if timestamp_ms - state.last_exit_time_ms
                < (settings.trade.lockout_seconds * 1_000.0) as i64
                || state.trades_this_hour >= settings.trade.max_trades_per_hour
            {
                return (0, 0.0);
            }
            let market = MarketState {
                features: features.clone(),
                position: Position::Flat,
                sequence: timestamp_ms.div_euclid(1_000) as u64,
            };
            if strategy.strategy(&market) != Decision::EnterLong {
                return (0, 0.0);
            }
            let (stop_fraction, _) = execution_barrier_fractions_from_features(features, settings);
            state.position = Position::Long;
            state.entry_price = price;
            state.entry_timestamp_ms = timestamp_ms;
            state.trades_this_hour += 1;
            (1, stop_fraction)
        }
        Position::Long => {
            let entry_price = state.entry_price;
            let (stop_fraction, target_fraction) =
                execution_barrier_fractions_from_features(features, settings);
            let stop_price = entry_price * (1.0 - stop_fraction);
            let target_price = entry_price * (1.0 + target_fraction);
            let barrier_hit = price <= stop_price || price >= target_price;
            let timeout = timestamp_ms - state.entry_timestamp_ms
                > settings.feature.htf_timeframe_secs as i64 * 1_000;
            if barrier_hit || timeout {
                state.position = Position::Flat;
                state.entry_price = 0.0;
                state.entry_timestamp_ms = 0;
                state.last_exit_time_ms = timestamp_ms;
                (2, 0.0)
            } else {
                (0, stop_fraction)
            }
        }
        Position::Short => (0, 0.0),
    }
}

fn fold_at(models: &[FoldModel], timestamp_ms: i64) -> Option<usize> {
    models
        .iter()
        .position(|model| model.start_ms <= timestamp_ms && timestamp_ms <= model.end_ms)
}

fn read_state_space(path: &PathBuf) -> Result<Vec<StateSpaceRow>, Box<dyn std::error::Error>> {
    let file = File::open(path)?;
    let builder = ParquetRecordBatchReaderBuilder::try_new(file)?;
    let schema = builder.schema();
    let indices = |name: &str| {
        schema.index_of(name).map_err(|error| {
            format!("state-space Parquet is missing required column {name}: {error}")
        })
    };
    let datetime_index = indices("datetime")?;
    let session_index = indices("session_id")?;
    let price_index = indices("execution_price")?;
    let volume_index = indices("volume")?;
    let volatility_index = indices("bar_vol_std")?;
    let feature_indices = STATE_SPACE_FEATURES
        .iter()
        .map(|name| indices(name))
        .collect::<Result<Vec<_>, _>>()?;
    let mut reader = builder.with_batch_size(65_536).build()?;
    let mut rows = Vec::new();
    for batch in &mut reader {
        let batch = batch?;
        let timestamps = batch
            .column(datetime_index)
            .as_any()
            .downcast_ref::<TimestampMicrosecondArray>()
            .ok_or("state-space datetime must be timestamp[us]")?;
        let sessions = batch
            .column(session_index)
            .as_any()
            .downcast_ref::<Int32Array>()
            .ok_or("state-space session_id must be int32")?;
        let prices = batch
            .column(price_index)
            .as_any()
            .downcast_ref::<Float64Array>()
            .ok_or("state-space execution_price must be float64")?;
        let volumes = batch
            .column(volume_index)
            .as_any()
            .downcast_ref::<Float64Array>()
            .ok_or("state-space volume must be float64")?;
        let volatility = batch
            .column(volatility_index)
            .as_any()
            .downcast_ref::<Float64Array>()
            .ok_or("state-space bar_vol_std must be float64")?;
        let features = feature_indices
            .iter()
            .map(|index| {
                batch
                    .column(*index)
                    .as_any()
                    .downcast_ref::<Float64Array>()
                    .ok_or_else(|| format!("state-space feature {} must be float64", *index))
            })
            .collect::<Result<Vec<_>, _>>()?;

        for row_index in 0..batch.num_rows() {
            if timestamps.is_null(row_index)
                || sessions.is_null(row_index)
                || prices.is_null(row_index)
                || volumes.is_null(row_index)
                || volatility.is_null(row_index)
                || features.iter().any(|column| column.is_null(row_index))
            {
                return Err(format!(
                    "state-space Parquet contains a null required value at batch row {row_index}"
                )
                .into());
            }
            let mut row_features = [0.0; 15];
            for (index, column) in features.iter().enumerate() {
                row_features[index] = column.value(row_index);
            }
            rows.push(StateSpaceRow {
                timestamp_ms: timestamps.value(row_index).div_euclid(1_000),
                session_id: sessions.value(row_index),
                price: prices.value(row_index),
                volume: volumes.value(row_index),
                bar_vol_std: volatility.value(row_index),
                features: row_features,
            });
        }
    }
    if rows.is_empty() {
        return Err(format!("state-space Parquet contains no rows: {}", path.display()).into());
    }
    if rows
        .windows(2)
        .any(|pair| pair[0].timestamp_ms > pair[1].timestamp_ms)
    {
        return Err("state-space Parquet rows must be ordered by datetime".into());
    }
    Ok(rows)
}

fn research_candidates(rows: &[StateSpaceRow], settings: &Settings) -> Vec<(i64, usize)> {
    let interval_ms = settings.feature.htf_timeframe_secs as i64 * 1_000;
    let mut candidates = Vec::new();
    let mut active_bucket: Option<i64> = None;
    let mut last_volume_row: Option<usize> = None;

    for (index, row) in rows.iter().enumerate() {
        if row.volume <= 0.0 {
            continue;
        }
        let bucket = row.timestamp_ms.div_euclid(interval_ms) * interval_ms;
        if active_bucket.is_some_and(|previous| previous != bucket) {
            if let (Some(previous_bucket), Some(previous_index)) =
                (active_bucket, last_volume_row.take())
            {
                candidates.push((previous_bucket, previous_index));
            }
        }
        active_bucket = Some(bucket);
        last_volume_row = Some(index);
    }
    if let (Some(bucket), Some(index)) = (active_bucket, last_volume_row) {
        candidates.push((bucket, index));
    }

    let mut session_ends = BTreeMap::new();
    for (index, row) in rows.iter().enumerate() {
        session_ends.insert(row.session_id, index + 1);
    }
    let horizon = settings.trade.label_horizon_seconds as usize;
    candidates
        .into_iter()
        .filter(|(_, index)| {
            let row = &rows[*index];
            let Some(session_end) = session_ends.get(&row.session_id) else {
                return false;
            };
            index.saturating_add(horizon) < *session_end
                && row.features[5] < settings.trade.rsi_filter_threshold
        })
        .collect()
}

#[derive(Clone, Copy)]
struct PotentialTrade {
    entry_index: usize,
    exit_index: usize,
    side: f64,
    risk_fraction: f64,
    net_return_r: f64,
}

#[derive(Clone, Copy)]
struct ExecutedTrade {
    entry_index: usize,
    exit_index: usize,
    side: f64,
    notional: f64,
    net_return_r: f64,
}

#[derive(Clone, Default)]
struct HotFoldMetrics {
    equity: f64,
    peak: f64,
    max_drawdown: f64,
    r_sum: f64,
    trades: usize,
    trade_returns: Vec<f64>,
    equity_curve: Vec<f64>,
}

impl HotFoldMetrics {
    fn fresh(starting_capital: f64) -> Self {
        Self {
            equity: starting_capital,
            peak: starting_capital,
            max_drawdown: 0.0,
            r_sum: 0.0,
            trades: 0,
            trade_returns: Vec::new(),
            equity_curve: vec![1.0],
        }
    }
}

fn downsample_curve(values: &[f64], limit: usize) -> Vec<f64> {
    if values.len() <= limit || limit < 2 {
        return values.to_vec();
    }
    let last = values.len() - 1;
    (0..limit)
        .map(|index| values[index * last / (limit - 1)])
        .collect()
}
#[derive(Clone, Copy)]
struct PathMetrics {
    cumulative_return: f64,
    expectancy_per_trade: f64,
    max_drawdown: f64,
    sortino: f64,
    trades: usize,
}

fn evaluate_state_space_fold(
    rows: &[StateSpaceRow],
    candidates: &[(i64, usize)],
    session_ends: &BTreeMap<i32, usize>,
    fold: &FoldModel,
    fold_index: usize,
    settings: &Settings,
    starting_capital: f64,
    fee_bps: f64,
    periods_per_year: f64,
) -> Result<PathMetrics, Box<dyn std::error::Error>> {
    if !starting_capital.is_finite() || starting_capital <= 0.0 {
        return Err("starting capital must be positive and finite".into());
    }
    let fold_candidates: Vec<_> = candidates
        .iter()
        .filter(|(timestamp_ms, _)| fold.start_ms <= *timestamp_ms && *timestamp_ms <= fold.end_ms)
        .copied()
        .collect();
    if let Some(expected) = fold.expected_test_rows
        && fold_candidates.len() != expected
    {
        return Err(format!(
            "state-space fold {} contains {} eligible test rows, expected {} from the fold catalog; data/catalog mismatch",
            fold_index + 1,
            fold_candidates.len(),
            expected
        )
        .into());
    }
    if fold_candidates.is_empty() {
        return Err(format!(
            "state-space data has no eligible research rows for fold {}",
            fold_index + 1
        )
        .into());
    }
    if fold_candidates[0].0 != fold.start_ms
        || fold_candidates.last().map(|candidate| candidate.0) != Some(fold.end_ms)
    {
        return Err(format!(
            "state-space fold {} timestamps do not match the catalog window {}..{}",
            fold_index + 1,
            fold.start_ms,
            fold.end_ms
        )
        .into());
    }

    let mut opportunities = Vec::new();
    for (candidate_time_ms, entry_index) in fold_candidates {
        let row = &rows[entry_index];
        if row.features.iter().any(|value| !value.is_finite()) {
            return Err(format!(
                "state-space candidate at row {entry_index} contains a non-finite model feature"
            )
            .into());
        }
        let stop_fraction = if row.bar_vol_std.is_finite() && row.bar_vol_std > 0.0 {
            row.bar_vol_std
        } else {
            0.001
        }
        .max(0.001)
            * settings.trade.barrier_multiplier;
        if !(settings.trade.min_barrier_pct..=settings.trade.max_barrier_pct)
            .contains(&stop_fraction)
        {
            continue;
        }
        let mut feature_row = FeatureRow::new();
        for (index, value) in row.features.iter().enumerate() {
            feature_row.insert(format!("Column_{index}"), *value);
        }
        let market = MarketState {
            features: feature_row,
            position: Position::Flat,
            sequence: candidate_time_ms.max(0) as u64,
        };
        let side = match fold.strategy.strategy(&market) {
            Decision::EnterLong => 1.0,
            Decision::EnterShort => -1.0,
            _ => continue,
        };
        if !row.price.is_finite() || row.price <= 0.0 {
            return Err(format!("invalid state-space execution_price at row {entry_index}").into());
        }
        let target_fraction = stop_fraction * settings.trade.rr_ratio;
        let target = row.price * (1.0 + side * target_fraction);
        let stop = row.price * (1.0 - side * stop_fraction);
        let session_end = *session_ends
            .get(&row.session_id)
            .ok_or("state-space candidate has no session end")?;
        let exit_limit = entry_index
            .saturating_add(settings.trade.label_horizon_seconds as usize)
            .min(session_end.saturating_sub(1));
        if exit_limit <= entry_index {
            continue;
        }
        let mut exit_index = exit_limit;
        let mut hit_target = false;
        let mut hit_stop = false;
        for (future_index, future) in rows
            .iter()
            .enumerate()
            .take(exit_limit + 1)
            .skip(entry_index + 1)
        {
            let future_hit_target = if side > 0.0 {
                future.price >= target
            } else {
                future.price <= target
            };
            let future_hit_stop = if side > 0.0 {
                future.price <= stop
            } else {
                future.price >= stop
            };
            if future_hit_target || future_hit_stop {
                exit_index = future_index;
                hit_target = future_hit_target;
                hit_stop = future_hit_stop;
                break;
            }
        }
        let fee_adjusted_r = (2.0 * fee_bps / 10_000.0) / stop_fraction;
        let entry_price = row.price;
        let exit_price = rows[exit_index].price;
        let price_return = checked_relative_return(exit_price, entry_price, "trade price")?;
        let net_return_r = if hit_target {
            settings.trade.rr_ratio - fee_adjusted_r
        } else if hit_stop {
            -1.0 - fee_adjusted_r
        } else {
            (side * price_return - 2.0 * fee_bps / 10_000.0) / stop_fraction
        };
        opportunities.push(PotentialTrade {
            entry_index,
            exit_index,
            side,
            risk_fraction: stop_fraction,
            net_return_r,
        });
    }

    let first_index = rows.partition_point(|row| row.timestamp_ms < fold.start_ms);
    let last_candidate_index = candidates
        .iter()
        .filter(|(timestamp_ms, _)| fold.start_ms <= *timestamp_ms && *timestamp_ms <= fold.end_ms)
        .map(|(_, index)| *index)
        .max()
        .unwrap_or(first_index);
    let last_index = opportunities
        .iter()
        .map(|trade| trade.exit_index)
        .max()
        .unwrap_or(last_candidate_index)
        .max(last_candidate_index);
    if last_index <= first_index {
        return Err(format!(
            "fold {} has fewer than two state-space prices",
            fold_index + 1
        )
        .into());
    }

    let fee_rate = fee_bps / 10_000.0;
    let risk_pct = settings.trade.risk_pct_per_trade;
    let max_leverage = settings.trade.max_leverage;
    let lockout_ms = (settings.trade.lockout_seconds * 1_000.0) as i64;
    let concurrency_cap = settings.trade.max_concurrent_positions;
    let mut cash = starting_capital;
    let mut trades = Vec::new();
    let mut active: Vec<ExecutedTrade> = Vec::new();
    let mut occupied_until_ms = Vec::new();
    for opportunity in opportunities {
        let candidate_time_ms = rows[opportunity.entry_index].timestamp_ms;
        let mut remaining = Vec::with_capacity(active.len());
        for trade in active.drain(..) {
            if trade.exit_index <= opportunity.entry_index {
                let entry_price = rows[trade.entry_index].price;
                let exit_price = rows[trade.exit_index].price;
                let price_return = checked_relative_return(exit_price, entry_price, "trade price")?;
                cash += trade.notional * (trade.side * price_return - fee_rate);
            } else {
                remaining.push(trade);
            }
        }
        active = remaining;
        occupied_until_ms.retain(|until| candidate_time_ms < *until);
        if concurrency_cap > 0 && occupied_until_ms.len() >= concurrency_cap {
            continue;
        }
        if active.iter().any(|trade| trade.side != opportunity.side) {
            continue;
        }
        let price = rows[opportunity.entry_index].price;
        if !price.is_finite() || price <= 0.0 {
            return Err(format!(
                "invalid state-space execution_price at row {}",
                opportunity.entry_index
            )
            .into());
        }
        let unrealized: f64 = active
            .iter()
            .map(|trade| {
                let entry_price = rows[trade.entry_index].price;
                trade.notional * trade.side * (price / entry_price - 1.0)
            })
            .sum();
        let equity = cash + unrealized;
        if !equity.is_finite() || equity <= 0.0 {
            return Err("state-space sizing equity became non-positive or non-finite".into());
        }
        let gross_exposure: f64 = active
            .iter()
            .map(|trade| trade.notional * price / rows[trade.entry_index].price)
            .sum();
        let requested_notional = equity * risk_pct / opportunity.risk_fraction;
        let available_notional = (equity * max_leverage - gross_exposure).max(0.0);
        let notional = requested_notional.min(available_notional);
        if !notional.is_finite() || notional <= 0.0 {
            continue;
        }
        let trade = ExecutedTrade {
            entry_index: opportunity.entry_index,
            exit_index: opportunity.exit_index,
            side: opportunity.side,
            notional,
            net_return_r: opportunity.net_return_r,
        };
        cash -= notional * fee_rate;
        active.push(trade);
        trades.push(trade);
        if concurrency_cap > 0 {
            let cooldown_ms = rows[opportunity.exit_index]
                .timestamp_ms
                .saturating_add(1_000)
                .saturating_add(lockout_ms);
            occupied_until_ms.push(cooldown_ms);
        }
    }

    cash = starting_capital;
    let mut equity = starting_capital;
    let mut peak = starting_capital;
    let mut max_drawdown = 0.0_f64;
    let mut daily_returns: Vec<f64> = Vec::new();
    let mut day_start_equity = starting_capital;
    let mut current_day = rows[first_index].timestamp_ms.div_euclid(86_400_000);
    let trade_returns = trades
        .iter()
        .map(|trade| trade.net_return_r)
        .collect::<Vec<_>>();
    let mut marked_positions: Vec<ExecutedTrade> = Vec::new();
    let mut trade_cursor = 0;
    for index in first_index..=last_index {
        if index > first_index {
            let day = rows[index].timestamp_ms.div_euclid(86_400_000);
            if day != current_day {
                daily_returns.push(checked_relative_return(
                    equity,
                    day_start_equity,
                    "daily equity",
                )?);
                day_start_equity = equity;
                current_day = day;
            }
        }
        let price = rows[index].price;
        if !price.is_finite() || price <= 0.0 {
            return Err(format!("invalid state-space price at row {index}").into());
        }
        let mut remaining = Vec::with_capacity(marked_positions.len());
        for trade in marked_positions.drain(..) {
            if trade.exit_index == index {
                let entry_price = rows[trade.entry_index].price;
                let price_return = checked_relative_return(price, entry_price, "trade price")?;
                cash += trade.notional * (trade.side * price_return - fee_rate);
            } else {
                remaining.push(trade);
            }
        }
        marked_positions = remaining;
        while trade_cursor < trades.len() && trades[trade_cursor].entry_index == index {
            let trade = trades[trade_cursor];
            cash -= trade.notional * fee_rate;
            marked_positions.push(trade);
            trade_cursor += 1;
        }
        let unrealized: f64 = marked_positions
            .iter()
            .map(|trade| {
                trade.notional * trade.side * (price / rows[trade.entry_index].price - 1.0)
            })
            .sum();
        equity = cash + unrealized;
        if !equity.is_finite() || equity <= 0.0 {
            return Err("state-space portfolio equity became non-positive or non-finite".into());
        }
        peak = peak.max(equity);
        max_drawdown = max_drawdown.max((peak - equity) / peak);
    }
    daily_returns.push(checked_relative_return(
        equity,
        day_start_equity,
        "daily equity",
    )?);
    let downside_square_sum: f64 = daily_returns
        .iter()
        .map(|daily_return| daily_return.min(0.0).powi(2))
        .sum();
    let mean_return = daily_returns.iter().sum::<f64>() / daily_returns.len().max(1) as f64;
    let downside_deviation = (downside_square_sum / daily_returns.len().max(1) as f64).sqrt();
    let sortino = if downside_deviation > 0.0 {
        mean_return / downside_deviation * periods_per_year.sqrt()
    } else if mean_return > 0.0 {
        f64::INFINITY
    } else {
        0.0
    };
    let expectancy = if trade_returns.is_empty() {
        0.0
    } else {
        trade_returns.iter().sum::<f64>() / trade_returns.len() as f64
    };
    Ok(PathMetrics {
        cumulative_return: checked_relative_return(equity, starting_capital, "starting capital")?,
        expectancy_per_trade: expectancy,
        max_drawdown,
        sortino,
        trades: trade_returns.len(),
    })
}

fn checked_relative_return(
    value: f64,
    base: f64,
    label: &str,
) -> Result<f64, Box<dyn std::error::Error>> {
    if !value.is_finite() || value <= 0.0 || !base.is_finite() || base <= 0.0 {
        return Err(
            format!("{label} numerator and denominator must be positive and finite").into(),
        );
    }
    let result = value / base - 1.0;
    if !result.is_finite() {
        return Err(format!("{label} return is not finite").into());
    }
    Ok(result)
}

fn run_state_space(
    path: &PathBuf,
    models: &[FoldModel],
    settings: &Settings,
) -> Result<(), Box<dyn std::error::Error>> {
    let rows = read_state_space(path)?;
    let candidates = research_candidates(&rows, settings);
    if models
        .iter()
        .any(|model| model.expected_train_rows.is_some())
    {
        let purge_window_seconds = settings
            .trade
            .label_horizon_seconds
            .checked_add(settings.trade.embargo_seconds)
            .and_then(|seconds| i64::try_from(seconds).ok())
            .and_then(|seconds| seconds.checked_mul(1_000))
            .ok_or("walk-forward purge window overflows milliseconds")?;
        let test_rows = models
            .first()
            .and_then(|model| model.expected_test_rows)
            .ok_or("fold catalog must include test_rows to validate purged splits")?;
        if models
            .iter()
            .any(|model| model.expected_test_rows != Some(test_rows))
        {
            return Err("state-space purged WF requires equal test_rows per fold".into());
        }
        let initial_train = (candidates.len() as f64 * 0.35) as usize;
        let available_test = candidates
            .len()
            .saturating_sub(initial_train)
            .saturating_sub(test_rows);
        if available_test == 0 {
            return Err("state-space data is too narrow for catalogued walk-forward folds".into());
        }
        let step = available_test / models.len();
        for (fold_index, model) in models.iter().enumerate() {
            let start = initial_train + fold_index * step;
            let end = start + test_rows;
            let test = candidates
                .get(start..end)
                .ok_or("state-space data does not contain the catalogued test split")?;
            if test.first().map(|candidate| candidate.0) != Some(model.start_ms)
                || test.last().map(|candidate| candidate.0) != Some(model.end_ms)
            {
                return Err(format!(
                    "state-space fold {} does not match its chronological split window; fold models may be stale",
                    fold_index + 1
                )
                .into());
            }
            let test_start = test[0].0;
            let purged_train_rows = candidates[..start]
                .iter()
                .filter(|(timestamp_ms, _)| {
                    timestamp_ms.saturating_add(purge_window_seconds) < test_start
                })
                .count();
            if model.expected_train_rows != Some(purged_train_rows) {
                return Err(format!(
                    "state-space fold {} has {} purged training rows; catalog expects {:?}; models and dataset do not match",
                    fold_index + 1,
                    purged_train_rows,
                    model.expected_train_rows
                )
                .into());
            }
        }
    }
    let mut session_ends = BTreeMap::new();
    for (index, row) in rows.iter().enumerate() {
        session_ends.insert(row.session_id, index + 1);
    }
    let starting_capital = std::env::var("UETS_STARTING_CAPITAL")
        .unwrap_or_else(|_| "10000".into())
        .parse::<f64>()?;
    let fee_bps = std::env::var("UETS_FEE_BPS")
        .unwrap_or_else(|_| "4".into())
        .parse::<f64>()?;
    let periods_per_year = std::env::var("UETS_PERIODS_PER_YEAR")
        .unwrap_or_else(|_| "252".into())
        .parse::<f64>()?;
    if !starting_capital.is_finite()
        || starting_capital <= 0.0
        || !fee_bps.is_finite()
        || fee_bps < 0.0
        || !periods_per_year.is_finite()
        || periods_per_year <= 0.0
    {
        return Err("invalid state-space playback capital, fees, or annualization periods".into());
    }
    for (index, model) in models.iter().enumerate() {
        let metrics = evaluate_state_space_fold(
            &rows,
            &candidates,
            &session_ends,
            model,
            index,
            settings,
            starting_capital,
            fee_bps,
            periods_per_year,
        )?;
        println!(
            "{}",
            serde_json::json!({
                "fold": index + 1,
                "cumulative_return": metrics.cumulative_return,
                "expectancy_per_trade": metrics.expectancy_per_trade,
                "max_drawdown": metrics.max_drawdown,
                "sortino": metrics.sortino,
                "trades": metrics.trades,
            })
        );
    }
    Ok(())
}

fn load_matched_parquet(
    path: &Path,
) -> Result<Vec<(i64, u64, MergedRow)>, Box<dyn std::error::Error>> {
    let file = File::open(path)?;
    let builder = ParquetRecordBatchReaderBuilder::try_new(file)?;
    let mut reader = builder.with_batch_size(65_536).build()?;
    let mut rows = Vec::new();

    for batch in &mut reader {
        let batch = batch?;
        let timestamps = required_i64(&batch, "timestamp")?;
        let sequences = required_u64(&batch, "event_sequence")?;
        let event_types = required_array(&batch, "event_type")?;
        let bid_prices = required_f64(&batch, "book_state__best_bid_price")?;
        let bid_quantities = required_f64(&batch, "book_state__best_bid_qty")?;
        let ask_prices = required_f64(&batch, "book_state__best_ask_price")?;
        let ask_quantities = required_f64(&batch, "book_state__best_ask_qty")?;
        let trade_ids = required_i64(&batch, "agg__agg_trade_id")?;
        let trade_prices = required_f64(&batch, "agg__price")?;
        let trade_quantities = required_f64(&batch, "agg__quantity")?;
        let buyer_makers = required_bool(&batch, "agg__is_buyer_maker")?;

        for index in 0..batch.num_rows() {
            if timestamps.is_null(index) || sequences.is_null(index) {
                return Err(
                    invalid_data("matched row has a null timestamp or event_sequence").into(),
                );
            }
            let timestamp_ns = timestamps.value(index);
            if timestamp_ns < 0 {
                return Err(invalid_data("matched row has a negative timestamp").into());
            }
            let raw_event_type = string_value(event_types, index)?;
            let event_type = match raw_event_type.as_str() {
                "LOB" => EventType::Lob,
                "TRADE" => EventType::Trade,
                "BOOKDEPTH" => EventType::Depth,
                other => {
                    return Err(
                        invalid_data(format!("unsupported matched event_type {other:?}")).into(),
                    );
                }
            };
            let row = MergedRow {
                timestamp_ms: timestamp_ns.div_euclid(1_000_000),
                event_type: Some(event_type),
                event_type_raw: raw_event_type,
                best_bid_price: optional_f64(bid_prices, index),
                best_bid_qty: optional_f64(bid_quantities, index),
                best_ask_price: optional_f64(ask_prices, index),
                best_ask_qty: optional_f64(ask_quantities, index),
                agg_trade_id: optional_i64(trade_ids, index),
                trade_price: optional_f64(trade_prices, index),
                trade_qty: optional_f64(trade_quantities, index),
                is_buyer_maker: optional_bool(buyer_makers, index),
                ..MergedRow::default()
            };
            rows.push((timestamp_ns, sequences.value(index), row));
        }
    }
    Ok(rows)
}

fn required_array<'a>(batch: &'a RecordBatch, name: &str) -> Result<&'a dyn Array, std::io::Error> {
    batch
        .column_by_name(name)
        .map(|column| column.as_ref())
        .ok_or_else(|| invalid_data(format!("matched Parquet is missing column {name:?}")))
}

fn required_f64<'a>(
    batch: &'a RecordBatch,
    name: &str,
) -> Result<&'a Float64Array, std::io::Error> {
    required_array(batch, name)?
        .as_any()
        .downcast_ref::<Float64Array>()
        .ok_or_else(|| invalid_data(format!("matched column {name:?} must be Float64")))
}

fn required_i64<'a>(batch: &'a RecordBatch, name: &str) -> Result<&'a Int64Array, std::io::Error> {
    required_array(batch, name)?
        .as_any()
        .downcast_ref::<Int64Array>()
        .ok_or_else(|| invalid_data(format!("matched column {name:?} must be Int64")))
}

fn required_u64<'a>(batch: &'a RecordBatch, name: &str) -> Result<&'a UInt64Array, std::io::Error> {
    required_array(batch, name)?
        .as_any()
        .downcast_ref::<UInt64Array>()
        .ok_or_else(|| invalid_data(format!("matched column {name:?} must be UInt64")))
}

fn required_bool<'a>(
    batch: &'a RecordBatch,
    name: &str,
) -> Result<&'a BooleanArray, std::io::Error> {
    required_array(batch, name)?
        .as_any()
        .downcast_ref::<BooleanArray>()
        .ok_or_else(|| invalid_data(format!("matched column {name:?} must be Boolean")))
}

fn string_value(array: &dyn Array, index: usize) -> Result<String, std::io::Error> {
    if let Some(values) = array.as_any().downcast_ref::<StringArray>() {
        return if values.is_null(index) {
            Err(invalid_data("matched row has a null event_type"))
        } else {
            Ok(values.value(index).to_string())
        };
    }
    if let Some(values) = array.as_any().downcast_ref::<LargeStringArray>() {
        return if values.is_null(index) {
            Err(invalid_data("matched row has a null event_type"))
        } else {
            Ok(values.value(index).to_string())
        };
    }
    Err(invalid_data(
        "matched column \"event_type\" must be String or LargeString",
    ))
}

fn optional_f64(array: &Float64Array, index: usize) -> Option<f64> {
    (!array.is_null(index)).then(|| array.value(index))
}

fn optional_i64(array: &Int64Array, index: usize) -> Option<i64> {
    (!array.is_null(index)).then(|| array.value(index))
}

fn optional_bool(array: &BooleanArray, index: usize) -> Option<bool> {
    (!array.is_null(index)).then(|| array.value(index))
}

fn invalid_data(message: impl Into<String>) -> std::io::Error {
    std::io::Error::new(std::io::ErrorKind::InvalidData, message.into())
}

/// Evaluate OFMR out-of-sample over purged walk-forward folds.
///
/// This is the historical-Parquet data source of playback mode: `dev_test
/// playback --folds ...` calls it, and the offline research evaluation
/// (`python -m uets_hot.playback`) drives it with one `--fold-model` per fold.
/// It prints one JSONL row per out-of-sample bar (`fold`, `timestamp_ms`,
/// `price`, `position`, `risk_fraction`) unless `--output`/`PARITY_RUST_OUT`
/// sends the rows to a parity CSV file (`timestamp_ms`, `price`, `decision`,
/// `position`, `risk_fraction`, `Column_0`..`Column_14`) instead, which is the
/// schema the Python counterpart writes for the Python/Rust comparator.
const RESEARCH_EPS: f64 = 1e-9;
const RESEARCH_WARMUP_BARS: i64 = 400;
const RESEARCH_HORIZON_MS: i64 = 14_400_000;

#[derive(Clone, Debug)]
struct ResearchBarRecord {
    timestamp_ms: i64,
    price: f64,
    stop_fraction: f64,
    hunting: bool,
    in_fold: bool,
    signal_side: Option<f64>,
}

#[derive(Clone, Copy, Debug)]
struct ResearchLabel {
    bars_to_exit: i64,
    normalized_return: f64,
}

#[derive(Clone, Copy, Debug)]
struct SelectedResearchTrade {
    timestamp_ms: i64,
    stop_fraction: f64,
    side: f64,
    bars_to_exit: i64,
}

struct ResearchFoldMetrics {
    cumulative_return: f64,
    expectancy_per_trade: f64,
    max_drawdown: f64,
    sortino: f64,
    trades: usize,
    trade_returns: Vec<f64>,
    equity_path: Vec<f64>,
}

fn research_side(settings: &Settings) -> f64 {
    if settings.model.trade_direction.eq_ignore_ascii_case("short") {
        -1.0
    } else {
        1.0
    }
}

fn path_date_in_range(
    path: &Path,
    start_day: Option<&str>,
    end_day: Option<&str>,
) -> bool {
    let (Some(start), Some(end)) = (start_day, end_day) else {
        return true;
    };
    let name = path
        .file_name()
        .and_then(|value| value.to_str())
        .unwrap_or("");
    let rest = name.strip_prefix("merged_").unwrap_or(name);
    if rest.len() >= 10 {
        let prefix = &rest[..10];
        let bytes = prefix.as_bytes();
        let is_date = bytes.len() == 10
            && bytes[4] == b'-'
            && bytes[7] == b'-'
            && bytes[..4].iter().all(u8::is_ascii_digit)
            && bytes[5..7].iter().all(u8::is_ascii_digit)
            && bytes[8..10].iter().all(u8::is_ascii_digit);
        if is_date {
            return prefix >= start && prefix <= end;
        }
    }
    true
}

fn load_research_fold_rows(
    paths: &[PathBuf],
    is_matched_input: bool,
    symbol: &str,
    fold_start_ms: i64,
    fold_end_ms: i64,
) -> Result<Vec<MergedRow>, Box<dyn std::error::Error>> {
    let warmup_ms = RESEARCH_WARMUP_BARS.saturating_mul(300_000);
    let load_start_ms = fold_start_ms.saturating_sub(warmup_ms);
    let load_end_ms = fold_end_ms.saturating_add(RESEARCH_HORIZON_MS);
    let start_day = chrono::DateTime::<chrono::Utc>::from_timestamp_millis(load_start_ms)
        .map(|value| value.format("%Y-%m-%d").to_string());
    let end_day = chrono::DateTime::<chrono::Utc>::from_timestamp_millis(load_end_ms)
        .map(|value| value.format("%Y-%m-%d").to_string());
    let selected_paths: Vec<&PathBuf> = paths
        .iter()
        .filter(|path| {
            path_date_in_range(path, start_day.as_deref(), end_day.as_deref())
        })
        .collect();
    if selected_paths.is_empty() {
        return Err(format!(
            "no matched files cover fold window {fold_start_ms}..{fold_end_ms}"
        )
        .into());
    }
    if is_matched_input {
        let mut ordered: Vec<(i64, u64, MergedRow)> = Vec::new();
        for path in &selected_paths {
            ordered.extend(load_matched_parquet(path)?);
        }
        ordered.sort_by_key(|(timestamp_ns, sequence, _)| (*timestamp_ns, *sequence));
        Ok(ordered
            .into_iter()
            .filter_map(|(timestamp_ns, _, row)| {
                let timestamp_ms = timestamp_ns.div_euclid(1_000_000);
                (timestamp_ms >= load_start_ms && timestamp_ms <= load_end_ms)
                    .then_some(row)
            })
            .collect())
    } else {
        let mut merged = Vec::new();
        for path in selected_paths {
            merged.extend(load_merged_parquet(path, symbol)?);
        }
        Ok(prepare_playback(merged, symbol)
            .rows
            .into_iter()
            .filter(|row| {
                row.timestamp_ms >= load_start_ms && row.timestamp_ms <= load_end_ms
            })
            .collect())
    }
}

fn collect_research_bars(
    rows: &[MergedRow],
    settings: &Settings,
    model: &FoldModel,
) -> Result<Vec<ResearchBarRecord>, Box<dyn std::error::Error>> {
    let mut features = OfmrFeatures::with_settings(settings.clone());
    let mut records: Vec<ResearchBarRecord> = Vec::new();
    let mut last_bid_price = None;
    let mut last_bid_amount = None;
    let mut last_ask_price = None;
    let mut last_ask_amount = None;
    let mut last_trade_price: Option<f64> = None;
    let mut current_second: Option<i64> = None;
    let mut bar_features: Option<FeatureRow> = None;
    let mut bar_mid = 0.0_f64;
    for row in rows {
        if row.event_type == Some(EventType::Lob) {
            if row.best_bid_price.is_some() {
                last_bid_price = row.best_bid_price;
            }
            if row.best_bid_qty.is_some() {
                last_bid_amount = row.best_bid_qty;
            }
            if row.best_ask_price.is_some() {
                last_ask_price = row.best_ask_price;
            }
            if row.best_ask_qty.is_some() {
                last_ask_amount = row.best_ask_qty;
            }
        }
        let second = row.timestamp_ms.div_euclid(300_000) * 300;
        if current_second.is_some_and(|previous| previous != second) {
            let bar_second = current_second
                .ok_or("previous bar timestamp missing while closing a bar")?;
            if let Some(computed) = bar_features.take()
                && features_ready(&computed)
            {
                let price = last_trade_price.unwrap_or(bar_mid);
                if price.is_finite() && price > 0.0 {
                    let timestamp_ms = bar_second * 1_000;
                    let (stop_fraction, _) =
                        execution_barrier_fractions_from_features(&computed, settings);
                    let rsi = computed.get("Column_5").unwrap_or(f64::NAN);
                    let hunting = rsi.is_finite() && rsi < settings.trade.rsi_filter_threshold;
                    let in_fold = model.start_ms <= timestamp_ms && timestamp_ms <= model.end_ms;
                    let signal_side = if in_fold && hunting {
                        let decision = model.strategy.strategy(&MarketState {
                            features: computed.clone(),
                            position: Position::Flat,
                            sequence: second as u64,
                        });
                        match decision {
                            Decision::EnterLong => Some(1.0_f64),
                            Decision::EnterShort => Some(-1.0_f64),
                            _ => None,
                        }
                    } else {
                        None
                    };
                    records.push(ResearchBarRecord {
                        timestamp_ms,
                        price,
                        stop_fraction,
                        hunting,
                        in_fold,
                        signal_side,
                    });
                }
            }
        }
        current_second = Some(second);
        if let Some(price) = row.trade_price {
            last_trade_price = Some(price);
        }
        let mut raw = FeatureRow::new();
        raw.insert("event_time_ms", row.timestamp_ms as f64);
        raw.insert(
            "is_lob_event",
            if row.event_type == Some(EventType::Lob) {
                1.0
            } else {
                0.0
            },
        );
        if let Some(value) = last_bid_price {
            raw.insert("bid_price", value);
        }
        if let Some(value) = last_bid_amount {
            raw.insert("bid_amount", value);
        }
        if let Some(value) = last_ask_price {
            raw.insert("ask_price", value);
        }
        if let Some(value) = last_ask_amount {
            raw.insert("ask_amount", value);
        }
        if let Some(value) = row.trade_price {
            raw.insert("price", value);
        }
        if let Some(value) = row.trade_qty {
            raw.insert("amount", value);
        }
        if let Some(value) = row.is_buyer_maker {
            raw.insert("is_buyer_maker", if value { 1.0 } else { 0.0 });
        }
        let computed = features
            .compute_features(&raw)
            .map_err(|error| format!("OFMR feature computation failed: {error}"))?;
        let Some((bid, ask)) = last_bid_price.zip(last_ask_price) else {
            continue;
        };
        let mid = (bid + ask) / 2.0;
        if !mid.is_finite() || mid <= 0.0 {
            return Err(format!(
                "invalid CryptoL2 mid price at {}",
                row.timestamp_ms
            )
            .into());
        }
        bar_mid = mid;
        bar_features = Some(computed);
    }
    Ok(records)
}

fn research_price_grid(rows: &[MergedRow]) -> Option<(i64, Vec<f64>)> {
    let mut trades: Vec<(i64, f64)> = Vec::new();
    for row in rows {
        if let Some(price) = row.trade_price {
            if price.is_finite() && price > 0.0 {
                trades.push((row.timestamp_ms.div_euclid(1_000), price));
            }
        }
    }
    if trades.is_empty() {
        return None;
    }
    let first_sec = trades.iter().map(|(second, _)| *second).min()?;
    let last_sec = trades.iter().map(|(second, _)| *second).max()?;
    let length = (last_sec - first_sec).checked_add(1)?;
    let length = usize::try_from(length).ok()?;
    let mut grid = vec![f64::NAN; length];
    for (second, price) in trades {
        let index = usize::try_from(second - first_sec).ok()?;
        if index < grid.len() {
            grid[index] = price;
        }
    }
    let mut last = f64::NAN;
    for value in grid.iter_mut() {
        if value.is_finite() {
            last = *value;
        } else if last.is_finite() {
            *value = last;
        }
    }
    Some((first_sec, grid))
}

fn research_label_for_bar(
    bar: &ResearchBarRecord,
    side: f64,
    settings: &Settings,
    fee_bps: f64,
    grid: &(i64, Vec<f64>),
) -> Option<ResearchLabel> {
    let lookahead = usize::try_from(settings.trade.label_horizon_seconds).ok()?;
    if lookahead == 0 || bar.stop_fraction <= 0.0 || !bar.stop_fraction.is_finite() {
        return None;
    }
    let (first_sec, prices) = grid;
    let start_sec = bar.timestamp_ms.div_euclid(1_000).checked_add(299)?;
    let raw_index = start_sec.checked_sub(*first_sec)?;
    let raw_index = usize::try_from(raw_index).ok()?;
    if raw_index + lookahead >= prices.len() {
        return None;
    }
    let p0 = bar.price;
    let rr = settings.trade.rr_ratio;
    let stop = bar.stop_fraction;
    let (target, stop_price) = if side > 0.0 {
        (p0 * (1.0 + stop * rr), p0 * (1.0 - stop))
    } else {
        (p0 * (1.0 - stop * rr), p0 * (1.0 + stop))
    };
    let mut first_target: Option<usize> = None;
    let mut first_stop: Option<usize> = None;
    for offset in 0..lookahead {
        let price = prices[raw_index + 1 + offset];
        if !price.is_finite() {
            return None;
        }
        if first_target.is_none()
            && ((side > 0.0 && price >= target) || (side < 0.0 && price <= target))
        {
            first_target = Some(offset);
        }
        if first_stop.is_none()
            && ((side > 0.0 && price <= stop_price) || (side < 0.0 && price >= stop_price))
        {
            first_stop = Some(offset);
        }
    }
    let win = first_target.is_some_and(|target_offset| {
        first_stop.is_none_or(|stop_offset| target_offset < stop_offset)
    });
    let loss = first_stop.is_some_and(|stop_offset| {
        first_target.is_none_or(|target_offset| stop_offset < target_offset)
    });
    let final_price = prices[raw_index + lookahead];
    let fee_in_r = (2.0 * fee_bps / 10_000.0) / (stop + RESEARCH_EPS);
    let (bars_to_exit, normalized_return) = if win {
        (
            i64::try_from(first_target.unwrap_or(0)).ok()?,
            rr - fee_in_r,
        )
    } else if loss {
        (
            i64::try_from(first_stop.unwrap_or(0)).ok()?,
            -1.0 - fee_in_r,
        )
    } else {
        let raw_return = (final_price - p0) / p0;
        let normalized = raw_return * side / (stop + RESEARCH_EPS) - fee_in_r;
        (
            i64::try_from(lookahead.saturating_sub(1)).ok()?,
            normalized,
        )
    };
    if !normalized_return.is_finite() {
        return None;
    }
    Some(ResearchLabel {
        bars_to_exit,
        normalized_return,
    })
}

struct PendingExit {
    exit_ns: i64,
    trade_id: usize,
    exit_index: usize,
    notional: f64,
    side: f64,
    entry_price: f64,
}

struct OpenPosition {
    trade_id: usize,
    notional: f64,
    side: f64,
    entry_price: f64,
}

#[allow(clippy::too_many_arguments)]
fn process_research_exit(
    pending: &mut Vec<PendingExit>,
    open_positions: &mut Vec<OpenPosition>,
    lookup_prices: &[f64],
    fee_rate: f64,
    cash: &mut f64,
    equity: &mut f64,
    peak: &mut f64,
    drawdown: &mut f64,
    realized_equity: &mut Vec<f64>,
) {
    let mut best_index = 0usize;
    for (index, item) in pending.iter().enumerate().skip(1) {
        let best = &pending[best_index];
        if (item.exit_ns, item.trade_id) < (best.exit_ns, best.trade_id) {
            best_index = index;
        }
    }
    let exit = pending.remove(best_index);
    let exit_price = if lookup_prices.is_empty() {
        exit.entry_price
    } else {
        lookup_prices[exit.exit_index.min(lookup_prices.len() - 1)]
    };
    *cash += exit.notional
        * (exit.side * (exit_price / exit.entry_price - 1.0) - fee_rate);
    if let Some(index) = open_positions
        .iter()
        .position(|position| position.trade_id == exit.trade_id)
    {
        open_positions.remove(index);
    }
    let unrealized: f64 = open_positions
        .iter()
        .map(|position| {
            position.notional
                * position.side
                * (exit_price / position.entry_price - 1.0)
        })
        .sum();
    *equity = *cash + unrealized;
    realized_equity.push(*equity);
    if *equity > *peak {
        *peak = *equity;
    }
    if *peak > 0.0 {
        let current_drawdown = (*peak - *equity) / *peak;
        if current_drawdown > *drawdown {
            *drawdown = current_drawdown;
        }
    }
}

#[allow(clippy::too_many_arguments)]
fn research_fold_metrics(
    bars: &[ResearchBarRecord],
    rows: &[MergedRow],
    settings: &Settings,
    fee_bps: f64,
    expected_test_rows: Option<usize>,
) -> Result<(ResearchFoldMetrics, Vec<SelectedResearchTrade>), Box<dyn std::error::Error>> {
    let side = research_side(settings);
    let grid = research_price_grid(rows);
    let mut lookup: Vec<(i64, f64)> = bars
        .iter()
        .filter(|bar| bar.hunting && bar.price.is_finite() && bar.price > 0.0)
        .map(|bar| (bar.timestamp_ms.saturating_mul(1_000_000), bar.price))
        .collect();
    lookup.sort_by_key(|(timestamp_ns, _)| *timestamp_ns);
    let lookup_timestamps: Vec<i64> = lookup.iter().map(|(ts, _)| *ts).collect();
    let lookup_prices: Vec<f64> = lookup.iter().map(|(_, price)| *price).collect();

    let mut fold_candidates: Vec<(&ResearchBarRecord, ResearchLabel)> = Vec::new();
    if let Some(grid) = grid.as_ref() {
        for bar in bars.iter().filter(|bar| bar.in_fold && bar.hunting) {
            if let Some(label) = research_label_for_bar(bar, side, settings, fee_bps, grid) {
                fold_candidates.push((bar, label));
            }
        }
        fold_candidates.sort_by_key(|(bar, _)| bar.timestamp_ms);
    }
    if let Some(expected) = expected_test_rows
        && fold_candidates.len() != expected
    {
        return Err(format!(
            "OFMR fold has {} test rows, catalog expects {expected}; data/catalog mismatch",
            fold_candidates.len()
        )
        .into());
    }

    let concurrency_cap = settings.trade.max_concurrent_positions;
    let cooldown_ns = (settings.trade.lockout_seconds.max(0.0) * 1_000_000_000.0) as i64;
    let risk_pct = settings.trade.risk_pct_per_trade;
    let max_leverage = settings.trade.max_leverage;
    let fee_rate = fee_bps / 10_000.0;
    let min_barrier = settings.trade.min_barrier_pct;
    let max_barrier = settings.trade.max_barrier_pct;

    let mut selected_trades: Vec<SelectedResearchTrade> = Vec::new();
    let mut trade_returns: Vec<f64> = Vec::new();
    let mut active_until_ns: Vec<i64> = Vec::new();
    let mut pending: Vec<PendingExit> = Vec::new();
    let mut open_positions: Vec<OpenPosition> = Vec::new();
    let mut cash = 1.0_f64;
    let mut equity = 1.0_f64;
    let mut peak = 1.0_f64;
    let mut drawdown = 0.0_f64;
    let mut realized_equity: Vec<f64> = vec![1.0];

    for (bar, label) in &fold_candidates {
        if bar.signal_side.is_none() {
            continue;
        }
        let timestamp_ms = bar.timestamp_ms;
        let timestamp_ns = timestamp_ms.saturating_mul(1_000_000);
        while pending
            .iter()
            .any(|item| item.exit_ns <= timestamp_ns)
        {
            process_research_exit(
                &mut pending,
                &mut open_positions,
                &lookup_prices,
                fee_rate,
                &mut cash,
                &mut equity,
                &mut peak,
                &mut drawdown,
                &mut realized_equity,
            );
        }
        active_until_ns.retain(|expiry| timestamp_ns < *expiry);
        if concurrency_cap > 0 && active_until_ns.len() >= concurrency_cap {
            continue;
        }
        if !(min_barrier <= bar.stop_fraction && bar.stop_fraction <= max_barrier) {
            continue;
        }
        if !label.normalized_return.is_finite() {
            continue;
        }
        let mark_price = bar.price;
        if !mark_price.is_finite() || mark_price <= 0.0 {
            return Err("invalid OFMR execution price in fold".into());
        }
        let unrealized: f64 = open_positions
            .iter()
            .map(|position| {
                position.notional
                    * position.side
                    * (mark_price / position.entry_price - 1.0)
            })
            .sum();
        equity = cash + unrealized;
        if !equity.is_finite() || equity <= 0.0 {
            return Err("OFMR playback equity became non-positive or non-finite".into());
        }
        let open_notional: f64 = open_positions
            .iter()
            .map(|position| position.notional * mark_price / position.entry_price)
            .sum();
        let requested_notional = equity * risk_pct / bar.stop_fraction;
        let available_notional = (equity * max_leverage - open_notional).max(0.0);
        let notional = requested_notional.min(available_notional);
        if notional <= 0.0 {
            continue;
        }
        selected_trades.push(SelectedResearchTrade {
            timestamp_ms,
            stop_fraction: bar.stop_fraction,
            side,
            bars_to_exit: label.bars_to_exit,
        });
        trade_returns.push(label.normalized_return);
        let duration_ns = (label.bars_to_exit + 1).saturating_mul(1_000_000_000);
        if concurrency_cap > 0 {
            active_until_ns.push(timestamp_ns.saturating_add(duration_ns).saturating_add(cooldown_ns));
        }
        let exit_ns = timestamp_ns.saturating_add(duration_ns);
        let trade_id = selected_trades.len();
        open_positions.push(OpenPosition {
            trade_id,
            notional,
            side,
            entry_price: mark_price,
        });
        cash -= notional * fee_rate;
        equity = cash + unrealized;
        realized_equity.push(equity);
        if equity > peak {
            peak = equity;
        }
        if peak > 0.0 {
            drawdown = drawdown.max((peak - equity) / peak);
        }
        let exit_index = if lookup_timestamps.is_empty() {
            0
        } else {
            lookup_timestamps
                .partition_point(|timestamp| *timestamp < exit_ns)
                .min(lookup_timestamps.len() - 1)
        };
        pending.push(PendingExit {
            exit_ns,
            trade_id,
            exit_index,
            notional,
            side,
            entry_price: mark_price,
        });
    }
    while !pending.is_empty() {
        process_research_exit(
            &mut pending,
            &mut open_positions,
            &lookup_prices,
            fee_rate,
            &mut cash,
            &mut equity,
            &mut peak,
            &mut drawdown,
            &mut realized_equity,
        );
    }
    let trades = trade_returns.len();
    let expectancy_per_trade = if trades > 0 {
        trade_returns.iter().sum::<f64>() / trades as f64
    } else {
        0.0
    };
    let sortino = if trades > 0 {
        let downside_dev = (trade_returns
            .iter()
            .map(|value| value.min(0.0))
            .map(|value| value * value)
            .sum::<f64>()
            / trades as f64)
            .sqrt();
        if downside_dev > 0.0 {
            expectancy_per_trade / downside_dev
        } else {
            0.0
        }
    } else {
        0.0
    };
    Ok((
        ResearchFoldMetrics {
            cumulative_return: equity - 1.0,
            expectancy_per_trade,
            max_drawdown: drawdown,
            sortino,
            trades,
            trade_returns,
            equity_path: downsample_curve(&realized_equity, 80),
        },
        selected_trades,
    ))
}

pub fn run(args: impl IntoIterator<Item = String>) -> Result<(), Box<dyn std::error::Error>> {
    let mut args = args.into_iter();
    let mut fold_number_override: Option<usize> = None;
    let mut current_symbol = std::env::var("PARITY_SYMBOL")
        .ok()
        .filter(|value| !value.is_empty())
        .map(|value| value.to_ascii_uppercase());
    let mut files: BTreeMap<String, Vec<PathBuf>> = BTreeMap::new();
    let mut state_space_path = None;
    let mut fold_specs: Vec<FoldSpec> = Vec::new();
    let mut single_model: Option<PathBuf> = None;
    let mut matched_root = std::env::var("PARITY_DATA_PATH")
        .ok()
        .filter(|value| !value.is_empty())
        .map(PathBuf::from);
    let mut tag = std::env::var("PARITY_TAG")
        .ok()
        .filter(|value| !value.is_empty());
    let mut output_path = std::env::var("PARITY_RUST_OUT")
        .ok()
        .filter(|value| !value.is_empty())
        .map(PathBuf::from);
    let mut is_matched_input = false;
    while let Some(argument) = args.next() {
        match argument.as_str() {
            "--fold-number" => {
                fold_number_override = Some(
                    args.next()
                        .ok_or("--fold-number requires a positive catalog fold number")?
                        .parse::<usize>()?,
                );
            }
            "--state-space" => {
                state_space_path = Some(PathBuf::from(
                    args.next().ok_or("--state-space requires a Parquet path")?,
                ));
            }
            "--matched-root" => {
                matched_root = Some(PathBuf::from(
                    args.next().ok_or("--matched-root requires a directory")?,
                ));
            }
            "--tag" => {
                tag = Some(args.next().ok_or("--tag requires a tag")?);
            }
            "--output" => {
                output_path = Some(PathBuf::from(
                    args.next().ok_or("--output requires a CSV path")?,
                ));
            }
            "--model" => {
                single_model = Some(PathBuf::from(
                    args.next()
                        .ok_or("--model requires a LightGBM model path")?,
                ));
            }
            "--symbol" => {
                let symbol = args.next().ok_or("--symbol requires a symbol")?;
                current_symbol = Some(symbol.to_ascii_uppercase());
            }
            "--file" => {
                let path = args.next().ok_or("--file requires a Parquet path")?;
                let symbol = current_symbol
                    .as_ref()
                    .ok_or("--symbol must precede each --file group")?;
                files
                    .entry(symbol.clone())
                    .or_default()
                    .push(PathBuf::from(path));
            }
            "--fold-model" => {
                let start_ms = args
                    .next()
                    .ok_or("--fold-model requires START_MS END_MS MODEL_PATH")?
                    .parse::<i64>()?;
                let end_ms = args
                    .next()
                    .ok_or("--fold-model requires START_MS END_MS MODEL_PATH")?
                    .parse::<i64>()?;
                let model_path = args
                    .next()
                    .ok_or("--fold-model requires START_MS END_MS MODEL_PATH")?;
                if start_ms > end_ms {
                    return Err(
                        format!("invalid fold model interval: {start_ms} > {end_ms}").into(),
                    );
                }
                fold_specs.push(FoldSpec {
                    start_ms,
                    end_ms,
                    model_path: PathBuf::from(model_path),
                    expected_test_rows: None,
                    expected_train_rows: None,
                });
            }
            "--fold-test-rows" => {
                let expected = args.next().ok_or("--fold-test-rows requires a count")?;
                let last_fold = fold_specs
                    .last_mut()
                    .ok_or("--fold-test-rows must follow --fold-model")?;
                last_fold.expected_test_rows = Some(expected.parse::<usize>()?);
            }
            "--fold-train-rows" => {
                let expected = args.next().ok_or("--fold-train-rows requires a count")?;
                let last_fold = fold_specs
                    .last_mut()
                    .ok_or("--fold-train-rows must follow --fold-model")?;
                last_fold.expected_train_rows = Some(expected.parse::<usize>()?);
            }
            other => return Err(format!("unknown argument {other:?}").into()),
        }
    }
    if let Some(model_path) = single_model {
        if !fold_specs.is_empty() {
            return Err("--model cannot be combined with --fold-model".into());
        }
        fold_specs.push(FoldSpec {
            start_ms: i64::MIN,
            end_ms: i64::MAX,
            model_path,
            expected_test_rows: None,
            expected_train_rows: None,
        });
    }
    if let Some(root) = matched_root {
        is_matched_input = true;
        if state_space_path.is_some() {
            return Err("--matched-root cannot be combined with --state-space".into());
        }
        if !files.is_empty() {
            return Err("--matched-root cannot be combined with --file".into());
        }
        let symbol = if let Some(symbol) = current_symbol.as_ref() {
            symbol.clone()
        } else {
            let root_name = root
                .file_name()
                .map(|name| name.to_string_lossy().to_ascii_uppercase())
                .unwrap_or_default();
            if root_name.len() > 2
                && std::fs::read_dir(&root).ok().is_some_and(|entries| {
                    entries
                        .filter_map(|entry| entry.ok())
                        .any(|entry| entry.file_name().to_string_lossy().starts_with("merged_"))
                })
            {
                root_name
            } else {
                let mut symbols = std::fs::read_dir(&root)
                    .map_err(|error| format!("read matched root {}: {error}", root.display()))?
                    .filter_map(|entry| entry.ok())
                    .filter(|entry| entry.path().is_dir())
                    .filter_map(|entry| {
                        let name = entry.file_name().to_string_lossy().to_ascii_uppercase();
                        let symbol_dir = entry.path();
                        let has_matched =
                            std::fs::read_dir(&symbol_dir).ok().is_some_and(|entries| {
                                entries.filter_map(|entry| entry.ok()).any(|entry| {
                                    entry.file_name().to_string_lossy().starts_with("merged_")
                                })
                            });
                        has_matched.then_some(name)
                    })
                    .collect::<Vec<_>>();
                symbols.sort();
                if symbols.len() != 1 {
                    return Err(format!(
                        "--symbol is required when matched root contains {} instruments: {}",
                        symbols.len(),
                        symbols.join(", ")
                    )
                    .into());
                }
                symbols.remove(0)
            }
        };
        let symbol_dir = if root
            .file_name()
            .is_some_and(|name| name.to_string_lossy().eq_ignore_ascii_case(&symbol))
        {
            root
        } else {
            root.join(&symbol)
        };
        let entries = fs::read_dir(&symbol_dir)
            .map_err(|error| format!("read matched directory {}: {error}", symbol_dir.display()))?;
        let mut matched_files = Vec::new();
        for entry in entries {
            let path = entry
                .map_err(|error| format!("read entry under {}: {error}", symbol_dir.display()))?
                .path();
            let matches = path.is_file()
                && path.file_name().is_some_and(|name| {
                    let name = name.to_string_lossy();
                    name.starts_with("merged_")
                        && name.ends_with(".parquet")
                        && tag.as_ref().is_none_or(|value| name.contains(value))
                });
            if matches {
                matched_files.push(path);
            }
        }
        matched_files.sort();
        if matched_files.is_empty() {
            return Err(format!(
                "no merged_*.parquet files for symbol {symbol:?}, tag {tag:?} under {}",
                symbol_dir.display()
            )
            .into());
        }
        files.insert(symbol.clone(), matched_files);
    }
    if fold_specs.is_empty() {
        return Err("provide a purged --fold-model or an explicit parity --model".into());
    }
    if state_space_path.is_none() && files.is_empty() {
        return Err("usage: dev_test playback --folds (--state-space PATH | --symbol SYMBOL --file PATH [--file PATH ...]) --fold-model START_MS END_MS MODEL_PATH [...]".into());
    }
    if state_space_path.is_some() && !files.is_empty() {
        return Err(
            "choose either --state-space or CryptoL2 --symbol/--file input, not both".into(),
        );
    }
    if state_space_path.is_some() && output_path.is_some() {
        return Err("--output is supported only for raw matched input".into());
    }
    fold_specs.sort_by_key(|fold| fold.start_ms);
    for pair in fold_specs.windows(2) {
        if pair[1].start_ms <= pair[0].end_ms {
            return Err(format!(
                "walk-forward model windows overlap: {}..{} and {}..{}",
                pair[0].start_ms, pair[0].end_ms, pair[1].start_ms, pair[1].end_ms
            )
            .into());
        }
    }

    let settings = Settings::try_load().map_err(|error| format!("load OFMR settings: {error}"))?;
    let mut models = Vec::with_capacity(fold_specs.len());
    for fold in fold_specs {
        let mut fold_settings = settings.clone();
        fold_settings.model.path = fold.model_path.to_string_lossy().into_owned();
        let strategy = OfmrStrategy::try_with_settings(fold_settings).map_err(|error| {
            format!(
                "load purged fold model {}: {error}",
                fold.model_path.display()
            )
        })?;
        models.push(FoldModel {
            start_ms: fold.start_ms,
            end_ms: fold.end_ms,
            strategy,
            expected_test_rows: fold.expected_test_rows,
            expected_train_rows: fold.expected_train_rows,
        });
    }
    if let Some(path) = state_space_path {
        return Err(format!(
            "OFMR playback rejects cold state-space input {}. Playback must use historical merged data through the hot OFMR runtime.",
            path.display()
        ).into());
    }
    let emit_stdout = output_path.is_none();
    let parity_mode = !emit_stdout;
    let emit_hot_metrics = emit_stdout && !parity_mode;
    let mut parity_output = if let Some(path) = output_path {
        if let Some(parent) = path
            .parent()
            .filter(|parent| !parent.as_os_str().is_empty())
        {
            fs::create_dir_all(parent)?;
        }
        let mut writer = BufWriter::new(File::create(&path)?);
        write_parity_header(&mut writer)?;
        Some(writer)
    } else {
        None
    };

    for (symbol, paths) in files {
        if !parity_mode {
            let hot_fee_bps = std::env::var("UETS_FEE_BPS")
                .ok()
                .and_then(|value| value.parse::<f64>().ok())
                .filter(|value| value.is_finite() && *value >= 0.0)
                .unwrap_or(0.0);
            let method = std::env::var("UETS_PLAYBACK_METHOD")
                .unwrap_or_else(|_| "pwf".to_string());
            for (fold_index, fold) in models.iter().enumerate() {
                let rows = load_research_fold_rows(
                    &paths,
                    is_matched_input,
                    &symbol,
                    fold.start_ms,
                    fold.end_ms,
                )?;
                let bars = collect_research_bars(&rows, &settings, fold)?;
                let (metrics, selected) = research_fold_metrics(
                    &bars,
                    &rows,
                    &settings,
                    hot_fee_bps,
                    fold.expected_test_rows,
                )?;
                let fold_label = fold_number_override.unwrap_or(fold_index + 1);
                for bar in bars.iter().filter(|bar| bar.in_fold) {
                    let bar_ns = bar.timestamp_ms.saturating_mul(1_000_000);
                    let mut position_side = 0i32;
                    let mut risk_fraction = 0.0_f64;
                    for trade in &selected {
                        let entry_ns = trade.timestamp_ms.saturating_mul(1_000_000);
                        let exit_ns = entry_ns.saturating_add(
                            (trade.bars_to_exit + 1).saturating_mul(1_000_000_000),
                        );
                        if entry_ns <= bar_ns && bar_ns < exit_ns {
                            position_side = if trade.side > 0.0 { 1 } else { -1 };
                            risk_fraction = trade.stop_fraction;
                        }
                    }
                    println!(
                        "{}",
                        serde_json::json!({
                            "symbol": symbol,
                            "fold": fold_label,
                            "timestamp_ms": bar.timestamp_ms,
                            "price": bar.price,
                            "position": position_side,
                            "risk_fraction": risk_fraction,
                        })
                    );
                }
                println!(
                    "{}",
                    serde_json::json!({
                        "cumulative_return": metrics.cumulative_return,
                        "expectancy_per_trade": metrics.expectancy_per_trade,
                        "fold": fold_label,
                        "max_drawdown": metrics.max_drawdown,
                        "sortino": metrics.sortino,
                        "trades": metrics.trades,
                        "trade_returns": metrics.trade_returns,
                        "equity_path": metrics.equity_path,
                        "method": method,
                    })
                );
            }
            continue;
        }
        let rows = if is_matched_input {
            let mut ordered = Vec::new();
            let first_ms = models
                .iter()
                .map(|model| model.start_ms)
                .min()
                .unwrap_or(i64::MIN);
            let last_ms = models
                .iter()
                .map(|model| model.end_ms)
                .max()
                .unwrap_or(i64::MAX);
            let first_day = chrono::DateTime::<chrono::Utc>::from_timestamp_millis(first_ms)
                .map(|value| value.format("%Y-%m-%d").to_string());
            let final_day = chrono::DateTime::<chrono::Utc>::from_timestamp_millis(last_ms)
                .map(|value| value.format("%Y-%m-%d").to_string());
            let mut loaded_files = 0usize;
            for path in paths {
                if let (Some(day), Some(last_day)) = (first_day.as_ref(), final_day.as_ref()) {
                    let name = path
                        .file_name()
                        .and_then(|value| value.to_str())
                        .unwrap_or("");
                    let date_match = name.contains(day)
                        || name.contains(last_day)
                        || name
                            .strip_prefix("merged_")
                            .and_then(|rest| rest.get(0..10))
                            .is_some_and(|candidate| {
                                candidate >= day.as_str() && candidate <= last_day.as_str()
                            });
                    if !date_match {
                        continue;
                    }
                }
                ordered.extend(load_matched_parquet(&path)?);
                loaded_files += 1;
                if loaded_files % 50 == 0 {
                    eprintln!(
                        "[hot-pwf] loaded {} matched files; decoded rows {}",
                        loaded_files,
                        ordered.len()
                    );
                }
            }
            ordered.sort_by_key(|(timestamp_ns, sequence, _)| (*timestamp_ns, *sequence));
            let first_ms = models
                .iter()
                .map(|model| model.start_ms)
                .min()
                .unwrap_or(i64::MIN);
            let last_ms = models
                .iter()
                .map(|model| model.end_ms)
                .max()
                .unwrap_or(i64::MAX);
            ordered
                .into_iter()
                .filter(|(timestamp_ns, _, _)| {
                    let timestamp_ms = *timestamp_ns / 1_000_000;
                    timestamp_ms >= first_ms && timestamp_ms <= last_ms
                })
                .map(|(_, _, row)| row)
                .collect::<Vec<_>>()
        } else {
            let mut rows = Vec::new();
            for path in paths {
                rows.extend(load_merged_parquet(&path, &symbol)?);
            }
            prepare_playback(rows, &symbol).rows
        };
        let rows = if parity_mode && is_matched_input {
            densify_seconds(rows)
        } else {
            rows
        };
        let mut features = OfmrFeatures::with_settings(settings.clone());
        if parity_mode && is_matched_input {
            if let Some(last_orderbook_time_ms) = rows
                .iter()
                .filter(|row| row.event_type == Some(EventType::Lob))
                .map(|row| row.timestamp_ms)
                .max()
            {
                features.set_terminal_orderbook_time_ms(last_orderbook_time_ms);
            }
        }
        let mut position = Position::Flat;
        let mut last_reported_position = Position::Flat;
        let mut parity_state = ParityTradeState::default();
        let mut barriers: Option<ActiveBarriers> = None;
        let mut active_fold: Option<usize> = None;
        let mut entry_timestamp_ms: Option<i64> = None;
        let mut hot_entry_price = 0.0_f64;
        let mut hot_stop_fraction = 0.0_f64;
        let mut hot_notional = 0.0_f64;
        let hot_starting_capital = std::env::var("UETS_STARTING_CAPITAL")
            .ok()
            .and_then(|value| value.parse::<f64>().ok())
            .filter(|value| value.is_finite() && *value > 0.0)
            .unwrap_or(10_000.0);
        let hot_fee_bps = std::env::var("UETS_FEE_BPS")
            .ok()
            .and_then(|value| value.parse::<f64>().ok())
            .filter(|value| value.is_finite() && *value >= 0.0)
            .unwrap_or(0.0);
        let mut hot_cash = hot_starting_capital;
        let mut hot_fold = HotFoldMetrics::fresh(hot_starting_capital);
        let mut hot_fold_metrics: BTreeMap<usize, HotFoldMetrics> = BTreeMap::new();
        let mut last_bid_price = None;
        let mut last_bid_amount = None;
        let mut last_ask_price = None;
        let mut last_ask_amount = None;
        let mut last_trade_price = None;
        let mut current_second = None;
        let mut bar_features: Option<FeatureRow> = None;
        let mut bar_mid = 0.0;
        let mut bar_exit_price: Option<f64> = None;

        for row in &rows {
            if row.event_type == Some(EventType::Lob) {
                if row.best_bid_price.is_some() {
                    last_bid_price = row.best_bid_price;
                }
                if row.best_bid_qty.is_some() {
                    last_bid_amount = row.best_bid_qty;
                }
                if row.best_ask_price.is_some() {
                    last_ask_price = row.best_ask_price;
                }
                if row.best_ask_qty.is_some() {
                    last_ask_amount = row.best_ask_qty;
                }
            }

            let second = row.timestamp_ms.div_euclid(300_000) * 300;
            if current_second.is_some_and(|previous| previous != second) {
                let bar_second =
                    current_second.ok_or("previous bar timestamp missing while closing a bar")?;
                if let (Some(computed), Some(fold_index)) = (
                    bar_features.take(),
                    current_second.and_then(|ms| fold_at(&models, ms * 1_000)),
                ) && features_ready(&computed)
                {
                    if active_fold != Some(fold_index) {
                        if let Some(previous) = active_fold {
                            hot_fold_metrics.insert(previous, hot_fold.clone());
                        }
                        hot_cash = hot_starting_capital;
                        hot_fold = HotFoldMetrics::fresh(hot_starting_capital);
                        position = Position::Flat;
                        parity_state.position = Position::Flat;
                        parity_state.entry_price = 0.0;
                        parity_state.entry_timestamp_ms = 0;
                        barriers = None;
                        entry_timestamp_ms = None;
                        active_fold = Some(fold_index);
                    }
                    let report_price = if parity_mode {
                        last_trade_price.unwrap_or(bar_mid)
                    } else {
                        bar_exit_price.unwrap_or(bar_mid)
                    };
                    let (action, risk) = if parity_mode {
                        let (action, risk) = parity_update(
                            &models[fold_index].strategy,
                            &mut parity_state,
                            &computed,
                            bar_second * 1_000,
                            report_price,
                            &settings,
                        );
                        position = parity_state.position;
                        (action, risk)
                    } else {
                        let state = MarketState {
                            features: computed.clone(),
                            position,
                            sequence: second as u64,
                        };
                        let decision = if bar_exit_price.is_none() {
                            models[fold_index].strategy.strategy(&state)
                        } else {
                            Decision::Hold
                        };
                        let (stop_fraction, target_fraction) =
                            execution_barrier_fractions_from_features(&computed, &settings);
                        let entry_allowed = computed
                            .get("Column_5")
                            .is_some_and(|rsi| rsi < settings.trade.rsi_filter_threshold);
                        let barrier_allowed = (settings.trade.min_barrier_pct
                            ..=settings.trade.max_barrier_pct)
                            .contains(&stop_fraction);
                        match (position, decision) {
                            (Position::Flat, Decision::EnterLong)
                                if entry_allowed && barrier_allowed =>
                            {
                                position = Position::Long;
                                entry_timestamp_ms = Some(bar_second * 1_000);
                                barriers = Some(ActiveBarriers::new(
                                    bar_mid,
                                    position,
                                    stop_fraction,
                                    target_fraction,
                                ));
                                let fee_rate = hot_fee_bps / 10_000.0;
                                let notional = (hot_cash * settings.trade.risk_pct_per_trade
                                    / stop_fraction)
                                    .min(hot_cash * settings.trade.max_leverage)
                                    .max(0.0);
                                hot_cash -= notional * fee_rate;
                                hot_entry_price = bar_mid;
                                hot_stop_fraction = stop_fraction;
                                hot_notional = notional;
                            }
                            (Position::Flat, Decision::EnterShort)
                                if entry_allowed && barrier_allowed =>
                            {
                                position = Position::Short;
                                entry_timestamp_ms = Some(bar_second * 1_000);
                                barriers = Some(ActiveBarriers::new(
                                    bar_mid,
                                    position,
                                    stop_fraction,
                                    target_fraction,
                                ));
                                let fee_rate = hot_fee_bps / 10_000.0;
                                let notional = (hot_cash * settings.trade.risk_pct_per_trade
                                    / stop_fraction)
                                    .min(hot_cash * settings.trade.max_leverage)
                                    .max(0.0);
                                hot_cash -= notional * fee_rate;
                                hot_entry_price = bar_mid;
                                hot_stop_fraction = stop_fraction;
                                hot_notional = notional;
                            }
                            (Position::Long | Position::Short, Decision::Exit) => {
                                position = Position::Flat;
                                barriers = None;
                                hot_notional = 0.0;
                                hot_entry_price = 0.0;
                                hot_stop_fraction = 0.0;
                                entry_timestamp_ms = None;
                                hot_notional = 0.0;
                                hot_entry_price = 0.0;
                                hot_stop_fraction = 0.0;
                            }
                            _ => {}
                        }
                        (
                            transition_code(last_reported_position, position),
                            barriers.map_or(0.0, |active| active.risk_fraction),
                        )
                    };
                    let side = match position {
                        Position::Flat => 0,
                        Position::Long => 1,
                        Position::Short => -1,
                    };
                    if emit_stdout {
                        println!(
                            "{}",
                            serde_json::json!({
                                "symbol": symbol,
                                "fold": fold_number_override.unwrap_or(fold_index + 1),
                                "timestamp_ms": bar_second * 1_000,
                                "price": report_price,
                                "position": side,
                                "risk_fraction": risk,
                            })
                        );
                    }
                    if let Some(writer) = parity_output.as_mut() {
                        write_parity_row(
                            writer,
                            bar_second * 1_000,
                            report_price,
                            action,
                            side,
                            risk,
                            &computed,
                        )?;
                    }
                    last_reported_position = position;
                } else {
                    position = Position::Flat;
                    parity_state.position = Position::Flat;
                    parity_state.entry_price = 0.0;
                    parity_state.entry_timestamp_ms = 0;
                    barriers = None;
                    active_fold = None;
                    entry_timestamp_ms = None;
                }
                bar_exit_price = None;
            }
            current_second = Some(second);
            if let Some(price) = row.trade_price {
                last_trade_price = Some(price);
            }

            let mut raw = FeatureRow::new();
            raw.insert("event_time_ms", row.timestamp_ms as f64);
            raw.insert(
                "is_lob_event",
                if row.event_type == Some(EventType::Lob) {
                    1.0
                } else {
                    0.0
                },
            );
            if let Some(value) = last_bid_price {
                raw.insert("bid_price", value);
            }
            if let Some(value) = last_bid_amount {
                raw.insert("bid_amount", value);
            }
            if let Some(value) = last_ask_price {
                raw.insert("ask_price", value);
            }
            if let Some(value) = last_ask_amount {
                raw.insert("ask_amount", value);
            }
            if let Some(value) = row.trade_price {
                raw.insert("price", value);
            }
            if let Some(value) = row.trade_qty {
                raw.insert("amount", value);
            }
            if let Some(value) = row.is_buyer_maker {
                raw.insert("is_buyer_maker", if value { 1.0 } else { 0.0 });
            }
            let computed = features.compute_features(&raw).map_err(|error| {
                format!("OFMR feature computation failed for {symbol}: {error}")
            })?;
            let Some((bid, ask)) = last_bid_price.zip(last_ask_price) else {
                continue;
            };
            let mid = (bid + ask) / 2.0;
            if !mid.is_finite() || mid <= 0.0 {
                return Err(format!(
                    "invalid CryptoL2 mid price for {symbol} at {}",
                    row.timestamp_ms
                )
                .into());
            }
            bar_mid = mid;
            bar_features = Some(computed);

            if let Some(fold_index) = fold_at(&models, row.timestamp_ms) {
                if active_fold != Some(fold_index) {
                    if let Some(previous) = active_fold {
                        hot_fold_metrics.insert(previous, hot_fold.clone());
                    }
                    hot_cash = hot_starting_capital;
                    hot_fold = HotFoldMetrics::fresh(hot_starting_capital);
                    position = Position::Flat;
                    parity_state.position = Position::Flat;
                    parity_state.entry_price = 0.0;
                    parity_state.entry_timestamp_ms = 0;
                    barriers = None;
                    entry_timestamp_ms = None;
                    active_fold = Some(fold_index);
                }
                if !parity_mode {
                    let price = row.trade_price.unwrap_or(mid);
                    let barrier_hit = barriers.is_some_and(|active| active.hit(price));
                    let horizon_hit = entry_timestamp_ms.is_some_and(|entry_ms| {
                        row.timestamp_ms.saturating_sub(entry_ms)
                            >= settings.trade.label_horizon_seconds as i64 * 1_000
                    });
                    if barrier_hit || horizon_hit {
                        if hot_notional > 0.0 && hot_entry_price > 0.0 {
                            let side = if position == Position::Long {
                                1.0
                            } else {
                                -1.0
                            };
                            let relative = (price / hot_entry_price - 1.0) * side;
                            let fee_rate = hot_fee_bps / 10_000.0;
                            let trade_return =
                                (relative - 2.0 * fee_rate) / hot_stop_fraction.max(f64::EPSILON);
                            hot_cash += hot_notional * (relative - fee_rate);
                            hot_fold.r_sum += trade_return;
                            hot_fold.trades += 1;
                            hot_fold.trade_returns.push(trade_return);
                            hot_fold.equity = hot_cash;
                            hot_fold
                                .equity_curve
                                .push(hot_fold.equity / hot_starting_capital);
                            hot_fold.peak = hot_fold.peak.max(hot_fold.equity);
                            hot_fold.max_drawdown = hot_fold
                                .max_drawdown
                                .max((hot_fold.peak - hot_fold.equity) / hot_fold.peak);
                        }
                        hot_notional = 0.0;
                        hot_entry_price = 0.0;
                        hot_stop_fraction = 0.0;
                        position = Position::Flat;
                        barriers = None;
                        entry_timestamp_ms = None;
                        bar_exit_price = Some(price);
                    }
                }
            } else {
                position = Position::Flat;
                parity_state.position = Position::Flat;
                parity_state.entry_price = 0.0;
                parity_state.entry_timestamp_ms = 0;
                barriers = None;
                active_fold = None;
                entry_timestamp_ms = None;
                bar_exit_price = None;
            }
        }
        if let (Some(computed), Some(second), Some(fold_index)) = (
            bar_features,
            current_second,
            current_second.and_then(|ms| fold_at(&models, ms * 1_000)),
        ) && features_ready(&computed)
        {
            if active_fold != Some(fold_index) {
                if let Some(previous) = active_fold {
                    hot_fold_metrics.insert(previous, hot_fold.clone());
                }
                hot_cash = hot_starting_capital;
                hot_fold = HotFoldMetrics::fresh(hot_starting_capital);
                position = Position::Flat;
                parity_state.position = Position::Flat;
                parity_state.entry_price = 0.0;
                parity_state.entry_timestamp_ms = 0;
                barriers = None;
            }
            let report_price = if parity_mode {
                last_trade_price.unwrap_or(bar_mid)
            } else {
                bar_exit_price.or(last_trade_price).unwrap_or(bar_mid)
            };
            let (action, risk) = if parity_mode {
                let (action, risk) = parity_update(
                    &models[fold_index].strategy,
                    &mut parity_state,
                    &computed,
                    second * 1_000,
                    report_price,
                    &settings,
                );
                position = parity_state.position;
                (action, risk)
            } else {
                let state = MarketState {
                    features: computed.clone(),
                    position,
                    sequence: second as u64,
                };
                let decision = if bar_exit_price.is_none() {
                    models[fold_index].strategy.strategy(&state)
                } else {
                    Decision::Hold
                };
                let entry_allowed = computed
                    .get("Column_5")
                    .is_some_and(|rsi| rsi < settings.trade.rsi_filter_threshold);
                let (stop_fraction, target_fraction) =
                    execution_barrier_fractions_from_features(&computed, &settings);
                let barrier_allowed = (settings.trade.min_barrier_pct
                    ..=settings.trade.max_barrier_pct)
                    .contains(&stop_fraction);
                match (position, decision) {
                    (Position::Flat, Decision::EnterLong) if entry_allowed && barrier_allowed => {
                        position = Position::Long;
                        barriers = Some(ActiveBarriers::new(
                            bar_mid,
                            position,
                            stop_fraction,
                            target_fraction,
                        ));
                        let fee_rate = hot_fee_bps / 10_000.0;
                        let notional = (hot_cash * settings.trade.risk_pct_per_trade
                            / stop_fraction)
                            .min(hot_cash * settings.trade.max_leverage)
                            .max(0.0);
                        hot_cash -= notional * fee_rate;
                        hot_entry_price = bar_mid;
                        hot_stop_fraction = stop_fraction;
                        hot_notional = notional;
                    }
                    (Position::Flat, Decision::EnterShort) if entry_allowed && barrier_allowed => {
                        position = Position::Short;
                        barriers = Some(ActiveBarriers::new(
                            bar_mid,
                            position,
                            stop_fraction,
                            target_fraction,
                        ));
                        let fee_rate = hot_fee_bps / 10_000.0;
                        let notional = (hot_cash * settings.trade.risk_pct_per_trade
                            / stop_fraction)
                            .min(hot_cash * settings.trade.max_leverage)
                            .max(0.0);
                        hot_cash -= notional * fee_rate;
                        hot_entry_price = bar_mid;
                        hot_stop_fraction = stop_fraction;
                        hot_notional = notional;
                    }
                    (Position::Long | Position::Short, Decision::Exit) => {
                        position = Position::Flat;
                        barriers = None;
                    }
                    _ => {}
                }
                (
                    transition_code(last_reported_position, position),
                    barriers.map_or(0.0, |active| active.risk_fraction),
                )
            };
            let side = match position {
                Position::Flat => 0,
                Position::Long => 1,
                Position::Short => -1,
            };
            if emit_stdout {
                println!(
                    "{}",
                    serde_json::json!({
                        "symbol": symbol,
                        "fold": fold_number_override.unwrap_or(fold_index + 1),
                        "timestamp_ms": second * 1_000,
                        "price": report_price,
                        "position": side,
                        "risk_fraction": risk,
                    })
                );
            }
            if let Some(writer) = parity_output.as_mut() {
                write_parity_row(
                    writer,
                    second * 1_000,
                    report_price,
                    action,
                    side,
                    risk,
                    &computed,
                )?;
            }
        }
        if emit_hot_metrics {
            if let Some(fold_index) = active_fold {
                hot_fold_metrics.insert(fold_index, hot_fold);
            }
            for (fold_index, metrics) in hot_fold_metrics {
                let cumulative_return = (metrics.equity / hot_starting_capital) - 1.0;
                let expectancy = if metrics.trades > 0 {
                    metrics.r_sum / metrics.trades as f64
                } else {
                    0.0
                };
                let sortino = if metrics.trade_returns.is_empty() {
                    0.0
                } else {
                    let count = metrics.trade_returns.len() as f64;
                    let mean = metrics.trade_returns.iter().sum::<f64>() / count;
                    let downside = metrics
                        .trade_returns
                        .iter()
                        .map(|value| value.min(0.0))
                        .map(|value| value * value)
                        .sum::<f64>()
                        / count;
                    let downside_dev = downside.sqrt();
                    if downside_dev > 0.0 {
                        mean / downside_dev
                    } else {
                        0.0
                    }
                };
                println!(
                    "{}",
                    serde_json::json!({
                        "cumulative_return": cumulative_return,
                        "expectancy_per_trade": expectancy,
                        "fold": fold_number_override.unwrap_or(fold_index + 1),
                        "max_drawdown": metrics.max_drawdown,
                        "sortino": sortino,
                        "trades": metrics.trades,
                        "trade_returns": metrics.trade_returns,
                        "equity_path": downsample_curve(&metrics.equity_curve, 80),
                        "method": std::env::var("UETS_PLAYBACK_METHOD")
                            .unwrap_or_else(|_| "pwf".to_string()),
                    })
                );
            }
        }
    }
    if let Some(writer) = parity_output.as_mut() {
        writer.flush()?;
    }
    Ok(())
}

fn transition_code(previous: Position, current: Position) -> i32 {
    match (previous, current) {
        (Position::Flat, Position::Long) => 1,
        (Position::Flat, Position::Short) => -1,
        (Position::Long | Position::Short, Position::Flat) => 2,
        _ => 0,
    }
}

fn features_ready(features: &FeatureRow) -> bool {
    (0..15).all(|index| {
        features
            .get(&format!("Column_{index}"))
            .is_some_and(f64::is_finite)
    })
}

fn densify_seconds(rows: Vec<MergedRow>) -> Vec<MergedRow> {
    let mut dense = Vec::with_capacity(rows.len());
    let mut previous_second: Option<i64> = None;
    for row in rows {
        let second = row.timestamp_ms.div_euclid(1_000);
        if let Some(previous) = previous_second {
            for missing_second in previous.saturating_add(1)..second {
                dense.push(MergedRow {
                    timestamp_ms: missing_second.saturating_mul(1_000),
                    ..MergedRow::default()
                });
            }
        }
        dense.push(row);
        previous_second = Some(second);
    }
    dense
}

fn write_parity_header(writer: &mut BufWriter<File>) -> Result<(), std::io::Error> {
    write!(writer, "timestamp_ms,price,decision,position,risk_fraction")?;
    for index in 0..15 {
        write!(writer, ",Column_{index}")?;
    }
    writer.write_all(b"\n")
}

fn write_parity_row(
    writer: &mut BufWriter<File>,
    timestamp_ms: i64,
    price: f64,
    decision: i32,
    position: i32,
    risk_fraction: f64,
    features: &FeatureRow,
) -> Result<(), std::io::Error> {
    write!(
        writer,
        "{timestamp_ms},{price},{decision},{position},{risk_fraction}"
    )?;
    for index in 0..15 {
        let value = features.get(&format!("Column_{index}")).unwrap_or(0.0);
        write!(writer, ",{value}")?;
    }
    writer.write_all(b"\n")
}
