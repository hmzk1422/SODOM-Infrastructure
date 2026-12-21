//! OFMR-specific strategy worker adapter.
//!
//! UDS framing, generic execution policy, barriers, and order routing live in
//! `uets_hot::worker`; this module supplies OFMR features, decisions, and recovery.

#[cfg(any(unix, test))]
use crate::core::feature::FeatureRow;
#[cfg(any(unix, test))]
use crate::core::order::{Fill, Side};
#[cfg(any(unix, test))]
use crate::core::pnl::Trade;
#[cfg(any(unix, test))]
use crate::core::portfolio::Portfolio;
#[cfg(any(unix, test))]
use crate::core::stats::PerformanceStats;
#[cfg(any(unix, test))]
use crate::core::strategy::Decision;
#[cfg(any(unix, test))]
use crate::core::strategy::Position;
#[cfg(unix)]
use crate::strategy::ofmr::features::OfmrFeatures;
#[cfg(unix)]
use crate::strategy::ofmr::settings::Settings;
#[cfg(unix)]
use crate::strategy::ofmr::strategy::OfmrStrategy;
#[cfg(unix)]
use crate::strategy::ofmr::{ComputeFeatures, StateBuilder};
#[cfg(unix)]
use crate::strategy::warmup::HistorySeedGate;
#[cfg(any(unix, test))]
use crate::worker::barriers::ActiveBarriers;
#[cfg(any(unix, test))]
use crate::worker::executor::quantity_for_capital;
#[cfg(test)]
use crate::worker::executor::{ExecutionConfig, ExecutionMode};
#[cfg(unix)]
use crate::worker::executor::{ExecutionLimits, OrderExecutor};
#[cfg(any(unix, test))]
use crate::worker::policy::PersistedPolicyState;
#[cfg(unix)]
use crate::worker::policy::can_open_position;
#[cfg(unix)]
use crate::worker::socket::WorkerEvent;
#[cfg(any(unix, test))]
use crate::worker::socket::decode_feature_row;
#[cfg(any(unix, test))]
use serde::{Deserialize, Serialize};
#[cfg(unix)]
use std::time::{SystemTime, UNIX_EPOCH};

#[cfg(any(unix, test))]
#[derive(Deserialize, Serialize)]
struct PersistedAccountStateV2 {
    version: u32,
    portfolio: Portfolio,
    entry_fees: f64,
    account_sequence: u64,
    entry_risk_per_unit: Option<f64>,
    stop_price: Option<f64>,
    target_price: Option<f64>,
    r_multiple_sum: f64,
    r_trades: usize,
    position: Position,
    active_barriers: Option<ActiveBarriers>,
    order_quantity: f64,
    order_sequence: u64,
    policy: PersistedPolicyState,
}

#[cfg(any(unix, test))]
#[derive(Clone, Debug, Deserialize, Serialize)]
struct OpenTrade {
    id: u64,
    side: Position,
    quantity: f64,
    entry_price: f64,
    stop_fraction: f64,
    barriers: ActiveBarriers,
    entry_timestamp_ms: Option<i64>,
    entry_fees: f64,
    exit_quantity: f64,
    exit_notional: f64,
    exit_fees: f64,
}

#[cfg(any(unix, test))]
#[derive(Deserialize, Serialize)]
struct PersistedAccountState {
    version: u32,
    portfolio: Portfolio,
    account_sequence: u64,
    r_multiple_sum: f64,
    r_trades: usize,
    position: Position,
    open_trades: Vec<OpenTrade>,
    cooldown_until_ms: Vec<i64>,
    order_quantity: f64,
    order_sequence: u64,
    policy: PersistedPolicyState,
}

#[cfg(any(unix, test))]
#[derive(Deserialize, Serialize)]
struct PersistedAccountStateV1 {
    version: u32,
    portfolio: Portfolio,
    entry_fees: f64,
    account_sequence: u64,
    entry_risk_per_unit: Option<f64>,
    stop_price: Option<f64>,
    target_price: Option<f64>,
    r_multiple_sum: f64,
    r_trades: usize,
    position: Position,
    active_barriers: Option<ActiveBarriers>,
    order_quantity: f64,
    order_sequence: u64,
}

#[cfg(unix)]
fn event_timestamp_ms(row: &FeatureRow) -> i64 {
    ["event_time_ms", "received_time_ms"]
        .into_iter()
        .find_map(|key| {
            row.get(key)
                .filter(|value| value.is_finite() && *value >= 0.0)
                .map(|value| value as i64)
        })
        .or_else(|| {
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .ok()
                .map(|duration| duration.as_millis().min(i64::MAX as u128) as i64)
        })
        .unwrap_or_default()
}

#[cfg(any(unix, test))]
fn missing_model_inputs(row: &FeatureRow) -> Vec<String> {
    (0..15)
        .filter_map(|index| {
            let name = format!("Column_{index}");
            (!row.get(&name).is_some_and(f64::is_finite)).then_some(name)
        })
        .collect()
}

#[cfg(any(unix, test))]
fn active_barrier_hit(barriers: Option<ActiveBarriers>, price: f64) -> bool {
    barriers.is_some_and(|barriers| barriers.hit(price))
}

#[cfg(any(unix, test))]
#[derive(Deserialize, Serialize)]
struct PersistedMarketState {
    version: u32,
    account_sequence: u64,
    last_mark: f64,
    ledger: crate::core::pnl::PnlLedgerRecovery,
}

#[cfg(any(unix, test))]
struct StrategyAccount {
    portfolio: Portfolio,
    sequence: u64,
    open_trades: Vec<OpenTrade>,
    cooldown_until_ms: Vec<i64>,
    r_multiple_sum: f64,
    r_trades: usize,
    last_mark: f64,
    last_mark_at: Option<std::time::Instant>,
}

#[cfg(any(unix, test))]
impl StrategyAccount {
    fn new(starting_equity: f64, leverage: f64) -> Result<Self, String> {
        let portfolio = Portfolio::new(starting_equity, leverage)
            .map_err(|error| format!("invalid OFMR starting equity: {error}"))?;
        Ok(Self {
            portfolio,
            sequence: 0,
            open_trades: Vec::new(),
            cooldown_until_ms: Vec::new(),
            r_multiple_sum: 0.0,
            r_trades: 0,
            last_mark: 0.0,
            last_mark_at: None,
        })
    }

    fn apply_entry_fills(
        &mut self,
        fills: &[Fill],
        symbol: &str,
        side: Position,
        stop_fraction: f64,
        target_fraction: f64,
        entry_timestamp_ms: i64,
        price: f64,
    ) -> Result<(), String> {
        if side == Position::Flat
            || !stop_fraction.is_finite()
            || stop_fraction <= 0.0
            || !target_fraction.is_finite()
            || target_fraction <= 0.0
        {
            return Err("OFMR entry requires a side and positive finite barriers".into());
        }
        let expected_side = if side == Position::Long {
            Side::Buy
        } else {
            Side::Sell
        };
        let mut quantity = 0.0;
        let mut entry_notional = 0.0;
        let mut entry_fees = 0.0;
        if fills.iter().any(|fill| {
            fill.side != expected_side
                || !fill.qty.is_finite()
                || fill.qty <= 0.0
                || !fill.price.is_finite()
                || fill.price <= 0.0
                || !fill.fee.is_finite()
                || fill.fee < 0.0
        }) {
            return Err("OFMR entry returned an invalid fill side, quantity, price, or fee".into());
        }
        for fill in fills {
            self.portfolio.apply_fill(fill);
            quantity += fill.qty;
            entry_notional += fill.qty * fill.price;
            entry_fees += fill.fee;
        }
        if quantity > 0.0 {
            let entry_price = entry_notional / quantity;
            let barriers = ActiveBarriers::new(entry_price, side, stop_fraction, target_fraction);
            self.open_trades.push(OpenTrade {
                id: self.sequence.saturating_add(1),
                side,
                quantity,
                entry_price,
                stop_fraction,
                barriers,
                entry_timestamp_ms: Some(entry_timestamp_ms),
                entry_fees,
                exit_quantity: 0.0,
                exit_notional: 0.0,
                exit_fees: 0.0,
            });
            self.sequence = self.sequence.saturating_add(1);
        }
        self.mark(symbol, price, !fills.is_empty());
        Ok(())
    }

    fn apply_exit_fills(
        &mut self,
        fills: &[Fill],
        trade_id: u64,
        symbol: &str,
        price: f64,
    ) -> Result<(), String> {
        let Some(index) = self
            .open_trades
            .iter()
            .position(|trade| trade.id == trade_id)
        else {
            return Err(format!("OFMR exit refers to unknown trade id {trade_id}"));
        };
        let mut trade_state = self.open_trades[index].clone();
        let expected_side = if trade_state.side == Position::Long {
            Side::Sell
        } else {
            Side::Buy
        };
        let requested_quantity: f64 = fills.iter().map(|fill| fill.qty).sum();
        if fills
            .iter()
            .any(|fill| fill.side != expected_side || !fill.qty.is_finite() || fill.qty <= 0.0)
            || requested_quantity > trade_state.quantity + 1e-9
        {
            return Err("OFMR exit returned a fill outside the selected trade quantity".into());
        }
        for fill in fills {
            self.portfolio.apply_fill(fill);
            trade_state.exit_quantity += fill.qty;
            trade_state.exit_notional += fill.price * fill.qty;
            trade_state.exit_fees += fill.fee;
            trade_state.quantity = (trade_state.quantity - fill.qty).max(0.0);
        }
        if trade_state.quantity <= 1e-9 {
            self.open_trades.remove(index);
            let exit_price = trade_state.exit_notional / trade_state.exit_quantity;
            let entry_side = if trade_state.side == Position::Long {
                Side::Buy
            } else {
                Side::Sell
            };
            let trade = Trade::new(
                symbol,
                entry_side,
                trade_state.entry_price,
                exit_price,
                trade_state.exit_quantity,
                trade_state.entry_fees + trade_state.exit_fees,
                trade_state.id,
                trade_state.id.saturating_add(1),
            );
            self.portfolio.record_trade(trade.clone());
            let risk_per_unit = trade_state.entry_price * trade_state.stop_fraction;
            if let Some(r_multiple) = trade.r_multiple(risk_per_unit) {
                self.r_multiple_sum += r_multiple;
                self.r_trades += 1;
            }
        } else {
            self.open_trades[index] = trade_state;
        }
        if !fills.is_empty() {
            self.sequence = self.sequence.saturating_add(1);
        }
        self.mark(symbol, price, !fills.is_empty());
        Ok(())
    }

    fn mark(&mut self, symbol: &str, price: f64, force: bool) {
        if price.is_finite() && price > 0.0 {
            self.last_mark = price;
            let now = std::time::Instant::now();
            if force
                || self
                    .last_mark_at
                    .is_none_or(|last| now.duration_since(last).as_millis() >= 100)
            {
                let mut marks = std::collections::BTreeMap::new();
                marks.insert(symbol.to_string(), price);
                self.portfolio.mark(&marks);
                self.last_mark_at = Some(now);
            }
        }
    }

    #[allow(dead_code)]
    fn equity_history(&self) -> &[f64] {
        self.portfolio.ledger().equity_curve()
    }

    #[cfg(unix)]
    fn persist_state(
        &self,
        position: Position,
        executor: &OrderExecutor,
        policy: PersistedPolicyState,
    ) -> Result<Vec<u8>, String> {
        bincode::serialize(&PersistedAccountState {
            version: 3,
            portfolio: self.portfolio.clone(),
            account_sequence: self.sequence,
            r_multiple_sum: self.r_multiple_sum,
            r_trades: self.r_trades,
            position,
            open_trades: self.open_trades.clone(),
            cooldown_until_ms: self.cooldown_until_ms.clone(),
            order_quantity: executor.quantity,
            order_sequence: executor.sequence,
            policy,
        })
        .map_err(|error| format!("serialize OFMR recovery state: {error}"))
    }

    #[cfg(unix)]
    fn restore_state(
        bytes: &[u8],
        symbol: &str,
        executor: &mut OrderExecutor,
        max_leverage: f64,
    ) -> Result<(Self, Position, PersistedPolicyState), String> {
        let (mut account, position, _open_trades, quantity, sequence, policy) =
            Self::decode_persisted_state(bytes, symbol)?;
        account.portfolio.set_leverage(max_leverage)?;
        executor.restore_position(quantity, sequence);
        Ok((account, position, policy))
    }

    #[cfg(any(unix, test))]
    fn decode_persisted_state(
        bytes: &[u8],
        symbol: &str,
    ) -> Result<
        (
            Self,
            Position,
            Vec<OpenTrade>,
            f64,
            u64,
            PersistedPolicyState,
        ),
        String,
    > {
        let decoded = match bincode::deserialize::<PersistedAccountState>(bytes) {
            Ok(state) if state.version == 3 => (
                state.portfolio,
                state.account_sequence,
                state.r_multiple_sum,
                state.r_trades,
                state.position,
                state.open_trades,
                state.cooldown_until_ms,
                state.order_quantity,
                state.order_sequence,
                state.policy,
            ),
            Ok(state) => {
                return Err(format!(
                    "unsupported OFMR recovery state version {}",
                    state.version
                ));
            }
            Err(v3_error) => match bincode::deserialize::<PersistedAccountStateV2>(bytes) {
                Ok(state) if state.version == 2 => {
                    let open_trades = Self::legacy_open_trades(
                        state.position,
                        state.active_barriers,
                        state.order_quantity,
                        state.entry_fees,
                        state.entry_risk_per_unit,
                        state.account_sequence,
                        state.policy.entry_timestamp_ms,
                        &state.portfolio,
                        symbol,
                    )?;
                    (
                        state.portfolio,
                        state.account_sequence,
                        state.r_multiple_sum,
                        state.r_trades,
                        state.position,
                        open_trades,
                        Vec::new(),
                        state.order_quantity,
                        state.order_sequence,
                        state.policy,
                    )
                }
                Ok(state) => {
                    return Err(format!(
                        "unsupported OFMR recovery state version {}",
                        state.version
                    ));
                }
                Err(v2_error) => {
                    let legacy: PersistedAccountStateV1 =
                            bincode::deserialize(bytes).map_err(|v1_error| {
                                format!(
                                    "decode OFMR recovery state as v3 ({v3_error}), v2 ({v2_error}), or v1 ({v1_error})"
                                )
                            })?;
                    if legacy.version != 1 {
                        return Err(format!(
                            "unsupported OFMR recovery state version {}",
                            legacy.version
                        ));
                    }
                    let policy = PersistedPolicyState::default();
                    let open_trades = Self::legacy_open_trades(
                        legacy.position,
                        legacy.active_barriers,
                        legacy.order_quantity,
                        legacy.entry_fees,
                        legacy.entry_risk_per_unit,
                        legacy.account_sequence,
                        policy.entry_timestamp_ms,
                        &legacy.portfolio,
                        symbol,
                    )?;
                    (
                        legacy.portfolio,
                        legacy.account_sequence,
                        legacy.r_multiple_sum,
                        legacy.r_trades,
                        legacy.position,
                        open_trades,
                        Vec::new(),
                        legacy.order_quantity,
                        legacy.order_sequence,
                        policy,
                    )
                }
            },
        };
        let (
            portfolio,
            account_sequence,
            r_multiple_sum,
            r_trades,
            state_position,
            open_trades,
            cooldown_until_ms,
            order_quantity,
            order_sequence,
            policy,
        ) = decoded;
        let holding = portfolio.holdings().holding(symbol);
        let holding_position = match holding.side() {
            None => Position::Flat,
            Some(Side::Buy) => Position::Long,
            Some(Side::Sell) => Position::Short,
        };
        if state_position != holding_position {
            return Err(format!(
                "persisted OFMR strategy position {:?} disagrees with portfolio holding {:?}",
                state_position, holding
            ));
        }
        if !order_quantity.is_finite()
            || order_quantity < 0.0
            || (order_quantity - holding.size.abs()).abs() > 1e-9
        {
            return Err(format!(
                "persisted OFMR order quantity {} disagrees with holding size {}",
                order_quantity,
                holding.size.abs()
            ));
        }
        let open_quantity: f64 = open_trades.iter().map(|trade| trade.quantity).sum();
        if (open_quantity - order_quantity).abs() > 1e-9
            || open_trades.iter().any(|trade| {
                trade.side != state_position || !trade.quantity.is_finite() || trade.quantity <= 0.0
            })
        {
            return Err(
                "persisted OFMR open trades disagree with the aggregate position quantity or side"
                    .into(),
            );
        }
        let account = Self {
            portfolio,
            sequence: account_sequence,
            open_trades: open_trades.clone(),
            cooldown_until_ms,
            r_multiple_sum,
            r_trades,
            last_mark: holding.avg_entry,
            last_mark_at: None,
        };
        Ok((
            account,
            state_position,
            open_trades,
            order_quantity,
            order_sequence,
            policy,
        ))
    }

    fn legacy_open_trades(
        position: Position,
        barriers: Option<ActiveBarriers>,
        quantity: f64,
        entry_fees: f64,
        entry_risk_per_unit: Option<f64>,
        id: u64,
        entry_timestamp_ms: Option<i64>,
        portfolio: &Portfolio,
        symbol: &str,
    ) -> Result<Vec<OpenTrade>, String> {
        if position == Position::Flat {
            return Ok(Vec::new());
        }
        let barriers = barriers.ok_or_else(|| {
            "cannot migrate open legacy OFMR position without persisted barriers".to_string()
        })?;
        let holding = portfolio.holdings().holding(symbol);
        let entry_price = holding.avg_entry;
        let stop_fraction = entry_risk_per_unit
            .filter(|risk| risk.is_finite() && *risk > 0.0)
            .map(|risk| risk / entry_price)
            .unwrap_or_else(|| (entry_price - barriers.stop_price).abs() / entry_price);
        if !entry_price.is_finite()
            || entry_price <= 0.0
            || !quantity.is_finite()
            || quantity <= 0.0
            || !stop_fraction.is_finite()
            || stop_fraction <= 0.0
        {
            return Err("legacy OFMR position has invalid entry, quantity, or risk".into());
        }
        Ok(vec![OpenTrade {
            id,
            side: position,
            quantity,
            entry_price,
            stop_fraction,
            barriers,
            entry_timestamp_ms,
            entry_fees,
            exit_quantity: 0.0,
            exit_notional: 0.0,
            exit_fees: 0.0,
        }])
    }

    fn stop_price(&self) -> Option<f64> {
        self.open_trades
            .first()
            .map(|trade| trade.barriers.stop_price)
    }

    fn target_price(&self) -> Option<f64> {
        self.open_trades
            .first()
            .map(|trade| trade.barriers.target_price)
    }

    fn prune_concurrency_cooldowns(&mut self, timestamp_ms: i64) {
        self.cooldown_until_ms
            .retain(|expiry| timestamp_ms < *expiry);
    }

    #[cfg(any(unix, test))]
    fn restore_market_state(&mut self, bytes: &[u8], symbol: &str) -> Result<bool, String> {
        let state: PersistedMarketState = bincode::deserialize(bytes)
            .map_err(|error| format!("decode OFMR market recovery state: {error}"))?;
        if state.version != 1 || !state.last_mark.is_finite() || state.last_mark <= 0.0 {
            return Err("invalid persisted OFMR market recovery state".into());
        }
        if state.account_sequence != self.sequence {
            return Ok(false);
        }
        let marks = std::collections::BTreeMap::from([(symbol.to_string(), state.last_mark)]);
        let current_equity = self.portfolio.equity(&marks);
        self.portfolio.restore_ledger_state(state.ledger)?;
        self.last_mark = state.last_mark;
        if current_equity != state.ledger.latest_equity {
            self.portfolio.mark(&marks);
        }
        Ok(true)
    }
}

/// Run the OFMR socket consumer loop (Unix only).
#[cfg(unix)]
pub fn run(socket_path: &str, symbol: &str) -> Result<(), String> {
    use std::time::{Duration, Instant};

    let settings = Settings::try_load()?;
    let mut features = OfmrFeatures::with_settings(settings.clone());
    let strategy = OfmrStrategy::try_with_settings(settings.clone())
        .map_err(|error| format!("load OFMR model: {error}"))?;
    let mut executor = OrderExecutor::from_env(ExecutionLimits {
        max_position_usd: settings.trade.max_position_usd,
        min_order_size: settings.trade.min_order_size,
    })?;
    let starting_equity = std::env::var("UETS_STARTING_EQUITY")
        .ok()
        .map(|value| value.parse::<f64>())
        .transpose()
        .map_err(|error| format!("UETS_STARTING_EQUITY must be a positive number: {error}"))?
        .unwrap_or(10_000.0);
    let ping_url = if executor.mode == "testnet" {
        "https://testnet.binancefuture.com/fapi/v1/ping"
    } else {
        "https://fapi.binance.com/fapi/v1/ping"
    };
    // Daily RocksDB stores are keyed by UTC day and strategy@asset; the session
    // ID remains record metadata so dashboards can query across days.
    let session_id = std::env::var("UETS_SESSION_ID")
        .ok()
        .filter(|s| !s.trim().is_empty())
        .unwrap_or_else(crate::strategy::live_db::new_session_id);
    let live_db_root = std::env::var("UETS_LIVE_DB")
        .map(std::path::PathBuf::from)
        .unwrap_or_else(|_| crate::strategy::live_db::default_live_db_root());
    let live_db =
        crate::strategy::live_db::LiveDb::open(&live_db_root, &session_id, "ofmr", symbol);
    eprintln!(
        "[strategy] live_db session={session_id} persistence={}",
        if live_db.enabled() {
            live_db_root.display().to_string()
        } else {
            "disabled".to_string()
        }
    );

    let (mut account, mut position, mut policy_state) = match live_db.read_recovery_state()? {
        Some(bytes) => {
            let mut restored = StrategyAccount::restore_state(
                &bytes,
                symbol,
                &mut executor,
                settings.trade.max_leverage,
            )?;
            if restored.1 != Position::Flat && restored.2.entry_timestamp_ms.is_none() {
                eprintln!(
                    "[strategy] recovered open OFMR position without a persisted entry timestamp; max-hold timeout cannot be reconstructed"
                );
            }
            if let Some(market_state) = live_db.read_market_state()? {
                if !restored.0.restore_market_state(&market_state, symbol)? {
                    eprintln!(
                        "[strategy] ignoring stale market recovery snapshot for session={session_id}; account sequence changed"
                    );
                }
            }
            eprintln!(
                "[strategy] restored portfolio session={session_id} cash={:.8} position={:?} mark={:.8}",
                restored.0.portfolio.cash(),
                restored.1,
                restored.0.last_mark
            );
            restored
        }
        None => {
            if live_db.has_persisted_history()? {
                return Err(format!(
                    "session {session_id} has prior portfolio/trade records but no crash-recovery state; refusing to reset account. Start a new session only if you intend to reset it."
                ));
            }
            let account = StrategyAccount::new(starting_equity, settings.trade.max_leverage)?;
            let policy_state = PersistedPolicyState::default();
            let initial_state = account.persist_state(Position::Flat, &executor, policy_state)?;
            live_db.write_recovery_state(&initial_state)?;
            (account, Position::Flat, policy_state)
        }
    };
    let mut telemetry = StrategyTelemetry::new(symbol, &account, ping_url)?;

    let mut history_seed_gate = HistorySeedGate::default();
    let mut last_warmup_heartbeat = Instant::now();
    let mut last_model_inputs_ready = None;
    crate::worker::socket::serve(socket_path, |event: WorkerEvent<'_>| match event {
        WorkerEvent::Heartbeat => {
            telemetry.heartbeat(&account);
            Ok(())
        }
        WorkerEvent::Frame(payload) => {
            let started = Instant::now();
            let row = decode_feature_row(payload)?;
            let timestamp_ms = event_timestamp_ms(&row);
            if row.get("warmup") == Some(1.0)
                && last_warmup_heartbeat.elapsed() >= Duration::from_millis(500)
            {
                telemetry.heartbeat(&account);
                last_warmup_heartbeat = Instant::now();
            }
            if !history_seed_gate.consume(&row, &mut features)? {
                return Ok(());
            }
            telemetry.observe_row(&row);
            let computed = features
                .compute_features(&row)
                .map_err(|e| format!("compute: {e}"))?;
            let missing_columns = missing_model_inputs(&computed);
            let model_inputs_ready = missing_columns.is_empty();
            if last_model_inputs_ready != Some(model_inputs_ready) {
                if model_inputs_ready {
                    eprintln!("[ofmr] model inputs ready for symbol={symbol}");
                } else {
                    eprintln!(
                        "[ofmr] model inputs warming for symbol={symbol}; missing={}",
                        missing_columns.join(", ")
                    );
                }
                last_model_inputs_ready = Some(model_inputs_ready);
            }
            let state = crate::core::strategy::MarketState {
                features: computed,
                position,
                sequence: 0,
            };
            let model_decision = strategy.strategy(&state);
            let price = row
                .get("price")
                .or_else(|| {
                    row.get("bid_price")
                        .zip(row.get("ask_price"))
                        .map(|(bid, ask)| (bid + ask) / 2.0)
                })
                .unwrap_or_default();
            let (stop_fraction, target_fraction) =
                crate::strategy::ofmr::strategy::execution_barrier_fractions_from_features(
                    &state.features,
                    &settings,
                );
            let is_entry = matches!(model_decision, Decision::EnterLong | Decision::EnterShort);
            if (is_entry || !account.open_trades.is_empty()) && (!price.is_finite() || price <= 0.0)
            {
                return Err(format!(
                    "refusing OFMR execution for {symbol}: invalid market price {price}"
                ));
            }
            let previous_position = position;
            let previous_holding = account.portfolio.holdings().holding(symbol);
            let previous_entry_price =
                (!previous_holding.is_flat()).then_some(previous_holding.avg_entry);
            let previous_realized_pnl = account.portfolio.holdings().realized_pnl();
            let previous_fees = account.portfolio.holdings().fees_paid();
            let bid_price = row.get("bid_price");
            let ask_price = row.get("ask_price");
            let mut fills = Vec::new();
            let cooldown_ms = (settings.trade.lockout_seconds * 1_000.0) as i64;
            account.prune_concurrency_cooldowns(timestamp_ms);
            let timeout_ms = i64::try_from(settings.trade.max_hold_seconds.saturating_mul(1_000))
                .unwrap_or(i64::MAX);
            let exit_trade_ids: Vec<_> = account
                .open_trades
                .iter()
                .filter(|trade| {
                    model_decision == Decision::Exit
                        || trade.barriers.hit(price)
                        || trade.entry_timestamp_ms.is_some_and(|entry_ms| {
                            timestamp_ms.saturating_sub(entry_ms) > timeout_ms
                        })
                })
                .map(|trade| (trade.id, trade.quantity))
                .collect();
            let open_trades_before_exits = account.open_trades.len();
            let mut exit_fill_count = 0;
            for (trade_id, quantity) in &exit_trade_ids {
                let exit_fills = executor.act_quantity(
                    symbol,
                    Decision::Exit,
                    &mut position,
                    price,
                    bid_price,
                    ask_price,
                    Some(*quantity),
                )?;
                telemetry.record_order_ack(executor.last_order_ack_rtt_ms);
                if !exit_fills.is_empty() {
                    account.apply_exit_fills(&exit_fills, *trade_id, symbol, price)?;
                    if settings.trade.max_concurrent_positions > 0
                        && !account
                            .open_trades
                            .iter()
                            .any(|trade| trade.id == *trade_id)
                    {
                        account.cooldown_until_ms.push(
                            timestamp_ms
                                .saturating_add(1_000)
                                .saturating_add(cooldown_ms),
                        );
                    }
                    exit_fill_count += exit_fills.len();
                    fills.extend(exit_fills);
                }
            }
            if account.open_trades.len() < open_trades_before_exits {
                policy_state.last_exit_timestamp_ms = timestamp_ms;
            }

            policy_state.advance_to(timestamp_ms);
            let mut decision_label = if !model_inputs_ready && is_entry {
                format!("Hold (warming up: {})", missing_columns.join(", "))
            } else if model_decision == Decision::Exit {
                "Exit".to_string()
            } else if exit_fill_count > 0 {
                "Exit (barrier or timeout)".to_string()
            } else {
                format!("{model_decision:?}")
            };
            if is_entry && model_inputs_ready {
                let requested_side = if model_decision == Decision::EnterLong {
                    Position::Long
                } else {
                    Position::Short
                };
                let side_compatible = account
                    .open_trades
                    .iter()
                    .all(|trade| trade.side == requested_side);
                if !can_open_position(
                    account.open_trades.len() + account.cooldown_until_ms.len(),
                    settings.trade.max_concurrent_positions,
                    policy_state.trades_this_hour,
                    settings.trade.max_trades_per_hour,
                ) {
                    decision_label = "Hold (concurrency or hourly trade cap)".into();
                } else if !side_compatible {
                    decision_label = "Hold (opposite-side position open)".into();
                } else if stop_fraction.is_finite() && stop_fraction > 0.0 {
                    let marks = std::collections::BTreeMap::from([(symbol.to_string(), price)]);
                    let equity = account.portfolio.equity(&marks);
                    let gross_exposure = account.portfolio.gross_exposure(&marks);
                    let available_notional =
                        (equity * settings.trade.max_leverage - gross_exposure).max(0.0);
                    let risk_notional =
                        equity.max(0.0) * settings.trade.risk_pct_per_trade / stop_fraction;
                    let notional = risk_notional
                        .min(settings.trade.max_position_usd)
                        .min(available_notional);
                    let quantity =
                        quantity_for_capital(notional, price, settings.trade.min_order_size);
                    if let Some(quantity) = quantity {
                        let entry_fills = executor.act_quantity(
                            symbol,
                            model_decision,
                            &mut position,
                            price,
                            bid_price,
                            ask_price,
                            Some(quantity),
                        )?;
                        telemetry.record_order_ack(executor.last_order_ack_rtt_ms);
                        if !entry_fills.is_empty() {
                            account.apply_entry_fills(
                                &entry_fills,
                                symbol,
                                requested_side,
                                stop_fraction,
                                target_fraction,
                                timestamp_ms,
                                price,
                            )?;
                            policy_state.trades_this_hour =
                                policy_state.trades_this_hour.saturating_add(1);
                            fills.extend(entry_fills);
                        }
                    } else {
                        decision_label = "Hold (risk size below minimum order)".into();
                    }
                } else {
                    decision_label = "Hold (invalid stop risk)".into();
                }
            }
            account.mark(symbol, price, !fills.is_empty());
            policy_state.entry_timestamp_ms = account
                .open_trades
                .iter()
                .filter_map(|trade| trade.entry_timestamp_ms)
                .min();
            if !fills.is_empty() || previous_position != position {
                let recovery_state = account.persist_state(position, &executor, policy_state)?;
                live_db.write_recovery_state(&recovery_state)?;
            }
            if account.last_mark.is_finite() && account.last_mark > 0.0 {
                let market_state = bincode::serialize(&PersistedMarketState {
                    version: 1,
                    account_sequence: account.sequence,
                    last_mark: account.last_mark,
                    ledger: account.portfolio.ledger().recovery_state(),
                })
                .map_err(|error| format!("serialize OFMR market recovery state: {error}"))?;
                live_db.write_market_state(&market_state)?;
            }
            // Persist only executed fills in the trade store; market-by-market
            // decision events are not trades and would overwhelm this database.
            let event_ms = row
                .get("event_time_ms")
                .filter(|value| value.is_finite() && *value >= 0.0)
                .map(|value| value as u64);
            let recv_ms = row
                .get("received_time_ms")
                .filter(|value| value.is_finite() && *value >= 0.0)
                .map(|value| value as u64);
            let tick_seq = live_db.next_seq();
            live_db.record_tick(
                &row,
                &state.features,
                event_ms,
                recv_ms,
                &decision_label,
                &format!("{previous_position:?}"),
                &format!("{position:?}"),
                &fills,
                previous_entry_price,
                previous_realized_pnl,
                previous_fees,
                account.portfolio.holdings().realized_pnl(),
                account.portfolio.holdings().fees_paid(),
                account.portfolio.ledger().current_equity(),
                account.portfolio.cash(),
            );
            // Daily portfolio store: dashboard snapshots span multiple days.
            live_db.record_portfolio(portfolio_snapshot(
                &session_id,
                symbol,
                tick_seq,
                event_ms,
                price,
                &account,
            ));
            telemetry.persistence_write_ms = Some(live_db.last_write_ms());
            telemetry.persistence_errors = Some(live_db.error_count());
            let processing_ns = started.elapsed().as_nanos().min(u64::MAX as u128) as u64;
            telemetry.publish(
                Some(decision_label),
                Some(processing_ns),
                executor.last_decision_to_order_ms,
                executor.last_order_to_fill_ms,
                &account,
            );
            Ok(())
        }
    })
}

#[cfg(unix)]
fn portfolio_snapshot(
    session_id: &str,
    symbol: &str,
    seq: u64,
    event_time_ms: Option<u64>,
    price: f64,
    account: &StrategyAccount,
) -> crate::strategy::live_db::LivePortfolioSnapshot {
    use crate::strategy::live_db::LivePortfolioSnapshot;
    let stats = PerformanceStats::from_ledger(account.portfolio.ledger(), 1.0);
    let asset = symbol.to_ascii_lowercase();
    // Same marks rule as the GUI telemetry: last mark, else entry price
    // (which contributes zero unrealized — a stale mark is worse).
    let marks = std::collections::BTreeMap::from([(
        asset.clone(),
        if account.last_mark > 0.0 {
            account.last_mark
        } else {
            price
        },
    )]);
    let portfolio = &account.portfolio;
    LivePortfolioSnapshot {
        session_id: session_id.to_string(),
        strategy_id: "ofmr".to_string(),
        asset_id: asset.clone(),
        symbol: symbol.to_ascii_uppercase(),
        seq,
        event_time_ms,
        cash: portfolio.cash(),
        equity: portfolio.ledger().current_equity(),
        realized_pnl: portfolio.holdings().realized_pnl(),
        unrealized_pnl: portfolio.unrealized_pnl(&marks),
        fees_paid: portfolio.holdings().fees_paid(),
        gross_exposure: portfolio.gross_exposure(&marks),
        net_exposure: portfolio.net_exposure(&marks),
        margin_used: portfolio.margin_used(&marks),
        available_margin: portfolio.available_margin(&marks),
        effective_leverage: portfolio.effective_leverage(&marks),
        r_multiple_sum: account.r_multiple_sum,
        r_trades: account.r_trades as u64,
        sortino: stats.sortino,
        win_rate: if stats.trades > 0 {
            stats.wins as f64 / stats.trades as f64
        } else {
            0.0
        },
        cumulative_return: stats.cumulative_return,
        max_drawdown: stats.max_drawdown,
        trades: stats.trades,
        wins: stats.wins,
        losses: stats.losses,
        expectancy_rr: if account.r_trades > 0 {
            account.r_multiple_sum / account.r_trades as f64
        } else {
            0.0
        },
        mdd: stats.max_drawdown,
    }
}

#[cfg(any(unix, test))]
#[derive(Clone, Copy, Debug, Default)]
struct RttSummary {
    latest_ms: Option<f64>,
    mean_ms: Option<f64>,
    p95_ms: Option<f64>,
    samples: u64,
}

#[cfg(any(unix, test))]
#[derive(Default)]
struct RttWindow {
    values_ms: std::collections::VecDeque<f64>,
    total_samples: u64,
}

#[cfg(any(unix, test))]
impl RttWindow {
    const WINDOW_SIZE: usize = 300;

    fn record(&mut self, value_ms: f64) {
        self.values_ms.push_back(value_ms);
        self.total_samples = self.total_samples.saturating_add(1);
        if self.values_ms.len() > Self::WINDOW_SIZE {
            self.values_ms.pop_front();
        }
    }

    fn summary(&self) -> RttSummary {
        let Some(latest_ms) = self.values_ms.back().copied() else {
            return RttSummary::default();
        };
        let mean_ms = self.values_ms.iter().sum::<f64>() / self.values_ms.len() as f64;
        let mut ordered = self.values_ms.iter().copied().collect::<Vec<_>>();
        ordered.sort_by(f64::total_cmp);
        let p95_index = ((ordered.len() as f64 * 0.95).ceil() as usize).saturating_sub(1);
        RttSummary {
            latest_ms: Some(latest_ms),
            mean_ms: Some(mean_ms),
            p95_ms: ordered.get(p95_index).copied(),
            samples: self.total_samples,
        }
    }
}

#[cfg(unix)]
struct StrategyTelemetry {
    socket: Option<std::os::unix::net::UnixDatagram>,
    symbol: String,
    latency: crate::aggregator::latency::LatencyHist,
    clock_skew: crate::core::telemetry::ClockSkew,
    last_publish: Option<std::time::Instant>,
    last_event_time_ms: Option<u64>,
    last_decision: Option<String>,
    last_processing_ms: Option<f64>,
    last_decision_to_order_ms: Option<f64>,
    last_order_to_fill_ms: Option<f64>,
    /// One-way exchange->local feed latency measured at socket receive
    /// (`received_time_ms - event_time_ms`), before any queueing here.
    exchange_latency_ms: Option<f64>,
    public_ping: std::sync::Arc<std::sync::Mutex<RttWindow>>,
    order_ack: RttWindow,
    /// RocksDB durability write time reported by the feed producer.
    persistence_write_ms: Option<f64>,
    persistence_errors: Option<u64>,
    persistence_queue: Option<usize>,
    cpu: CpuSampler,
}
#[cfg(unix)]
impl StrategyTelemetry {
    fn new(symbol: &str, account: &StrategyAccount, ping_url: &str) -> Result<Self, String> {
        use std::os::unix::net::UnixDatagram;

        let socket_path =
            std::env::var("UETS_GUI_SOCKET").unwrap_or_else(|_| "sockets/gui.sock".to_string());
        let socket = UnixDatagram::unbound().and_then(|socket| {
            socket.set_nonblocking(true)?;
            socket.connect(&socket_path)?;
            Ok(socket)
        });
        let socket = match socket {
            Ok(socket) => Some(socket),
            Err(error) => {
                eprintln!("[telemetry] GUI unavailable at {socket_path}: {error}");
                None
            }
        };
        let public_ping = std::sync::Arc::new(std::sync::Mutex::new(RttWindow::default()));
        let ping_samples = std::sync::Arc::clone(&public_ping);
        let ping_url = ping_url.to_string();
        std::thread::Builder::new()
            .name("uets-api-rtt".to_string())
            .spawn(move || {
                let client = match reqwest::blocking::Client::builder()
                    .timeout(std::time::Duration::from_secs(5))
                    .build()
                {
                    Ok(client) => client,
                    Err(error) => {
                        eprintln!("[telemetry] create Binance ping client failed: {error}");
                        return;
                    }
                };
                let mut warmup = true;
                loop {
                    let started = std::time::Instant::now();
                    match client
                        .get(&ping_url)
                        .send()
                        .and_then(|response| response.error_for_status())
                        .and_then(|response| response.bytes().map(|_| ()))
                    {
                        Ok(()) => {
                            if warmup {
                                warmup = false;
                            } else {
                                let elapsed_ms = started.elapsed().as_secs_f64() * 1_000.0;
                                ping_samples
                                    .lock()
                                    .unwrap_or_else(|error| error.into_inner())
                                    .record(elapsed_ms);
                            }
                        }
                        Err(error) => eprintln!("[telemetry] Binance ping failed: {error}"),
                    }
                    std::thread::sleep(
                        std::time::Duration::from_secs(10).saturating_sub(started.elapsed()),
                    );
                }
            })
            .map_err(|error| format!("start Binance RTT telemetry thread: {error}"))?;

        let mut publisher = Self {
            socket,
            symbol: symbol.to_ascii_lowercase(),
            latency: crate::aggregator::latency::LatencyHist::new(),
            clock_skew: crate::core::telemetry::ClockSkew::new(),
            last_publish: None,
            last_event_time_ms: None,
            last_decision: None,
            last_processing_ms: None,
            last_decision_to_order_ms: Some(0.0),
            last_order_to_fill_ms: Some(0.0),
            exchange_latency_ms: None,
            public_ping,
            order_ack: RttWindow::default(),
            persistence_write_ms: Some(0.0),
            persistence_errors: Some(0),
            persistence_queue: Some(0),
            cpu: CpuSampler::new(),
        };
        publisher.publish(
            Some("waiting for market data".to_string()),
            None,
            None,
            None,
            account,
        );
        Ok(publisher)
    }

    fn record_order_ack(&mut self, value_ms: Option<f64>) {
        if let Some(value_ms) = value_ms.filter(|value| value.is_finite() && *value >= 0.0) {
            self.order_ack.record(value_ms);
        }
    }

    fn heartbeat(&mut self, account: &StrategyAccount) {
        self.publish(None, None, None, None, account);
    }

    /// Fold one decoded feed row into the rolling telemetry state. Called for
    /// every frame *before* the publish throttle so feed latency, clock skew,
    /// and persistence observations are never dropped.
    fn observe_row(&mut self, row: &FeatureRow) {
        let event_time_ms = row.get("event_time_ms").map(|value| value as u64);
        let received_time_ms = row.get("received_time_ms").map(|value| value as u64);
        if let Some(event_time_ms) = event_time_ms {
            if let Some(received_time_ms) = received_time_ms.filter(|ms| *ms > 0) {
                // Venue stamp vs local receipt: skew + one-way transit,
                // sampled before this process queues the frame.
                self.clock_skew.record(event_time_ms, received_time_ms);
                self.exchange_latency_ms =
                    Some((received_time_ms as i64 - event_time_ms as i64) as f64);
            }
            self.last_event_time_ms = Some(event_time_ms);
        }
        if let Some(write_ms) = row.get("persistence_write_ms") {
            self.persistence_write_ms = Some(write_ms);
        }
        if let Some(errors) = row.get("persistence_errors") {
            self.persistence_errors = Some(errors as u64);
        }
        if let Some(queue) = row.get("persistence_queue") {
            self.persistence_queue = Some(queue as usize);
        }
    }

    fn publish(
        &mut self,
        decision: Option<String>,
        processing_ns: Option<u64>,
        decision_to_order_ms: Option<f64>,
        order_to_fill_ms: Option<f64>,
        account: &StrategyAccount,
    ) {
        // Record every observation *before* the send throttle: the executor
        // clears its per-frame values on the next tick, so dropping them here
        // pinned Decision->order / Order->fill at n/a forever.
        if let Some(decision) = decision {
            self.last_decision = Some(decision);
        }
        if let Some(processing_ns) = processing_ns {
            self.latency.observe_ns(processing_ns);
            self.last_processing_ms = Some(processing_ns as f64 / 1_000_000.0);
        }
        if decision_to_order_ms.is_some() {
            self.last_decision_to_order_ms = decision_to_order_ms;
        }
        if order_to_fill_ms.is_some() {
            self.last_order_to_fill_ms = order_to_fill_ms;
        }
        let publish_started = std::time::Instant::now();
        if self
            .last_publish
            .is_some_and(|last| publish_started.duration_since(last).as_millis() < 100)
        {
            return;
        }
        let now_ms = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map(|elapsed| elapsed.as_millis().min(u64::MAX as u128) as u64)
            .unwrap_or_default();
        let skew = self.clock_skew.snapshot();
        // `or(Some(0.0))`: first sample primes the /proc delta, show 0.000 not n/a.
        let cpu_percent = self.cpu.sample().or(Some(0.0));
        let memory_mb = process_memory_mb();
        let public_ping = self
            .public_ping
            .lock()
            .unwrap_or_else(|error| error.into_inner())
            .summary();
        let order_ack = self.order_ack.summary();
        // Tick-to-trade loop: feed one-way + compute + decision->order + order->fill.
        // This is how you prove orders arrive in time: compare the full loop
        // against the edge horizon (5m barriers). Loop << horizon = fast enough.
        let tick_to_trade_ms: f64 = self
            .exchange_latency_ms
            .iter()
            .chain(self.last_processing_ms.iter())
            .chain(self.last_decision_to_order_ms.iter())
            .chain(self.last_order_to_fill_ms.iter())
            .copied()
            .sum();
        let full_history = account.equity_history();
        let history_start = full_history.len().saturating_sub(3_000);
        let history = &full_history[history_start..];
        let current_equity = history
            .last()
            .copied()
            .unwrap_or(account.portfolio.starting_cash());
        let stats = PerformanceStats::from_ledger(account.portfolio.ledger(), 1.0);
        let holding = account.portfolio.holdings().holding(&self.symbol);
        let entry = holding.avg_entry;
        let position_open = !holding.is_flat() && entry > 0.0;
        let mark = if account.last_mark > 0.0 {
            account.last_mark
        } else {
            entry
        };
        let (stop_loss_pct, take_profit_pct, price_vs_entry_pct) = if position_open {
            (
                account
                    .stop_price()
                    .map(|stop| (entry - stop).abs() / entry * 100.0),
                account
                    .target_price()
                    .map(|target| (target - entry).abs() / entry * 100.0),
                Some((mark - entry) / entry * 100.0),
            )
        } else {
            (None, None, None)
        };
        let marks = std::collections::BTreeMap::from([(
            self.symbol.clone(),
            if account.last_mark > 0.0 {
                account.last_mark
            } else {
                holding.avg_entry
            },
        )]);
        let cash = account.portfolio.cash();
        let unrealized_pnl = account.portfolio.unrealized_pnl(&marks);
        let realized_pnl =
            account.portfolio.holdings().realized_pnl() - account.portfolio.holdings().fees_paid();
        let sortino = if stats.sortino.is_finite() {
            stats.sortino
        } else {
            0.0
        };
        let mut statistics = serde_json::Map::new();
        statistics.extend([
            ("status".into(), serde_json::json!("enabled")),
            (
                "starting_equity".into(),
                serde_json::json!(account.portfolio.starting_cash()),
            ),
            ("equity".into(), serde_json::json!(current_equity)),
            ("cash".into(), serde_json::json!(cash)),
            ("realized_pnl".into(), serde_json::json!(realized_pnl)),
            ("unrealized_pnl".into(), serde_json::json!(unrealized_pnl)),
            (
                "exposure".into(),
                serde_json::json!(account.portfolio.gross_exposure(&marks)),
            ),
            (
                "open_positions".into(),
                serde_json::json!(account.open_trades.len()),
            ),
            ("stop_loss_pct".into(), serde_json::json!(stop_loss_pct)),
            ("take_profit_pct".into(), serde_json::json!(take_profit_pct)),
            (
                "price_vs_entry_pct".into(),
                serde_json::json!(price_vs_entry_pct),
            ),
            ("trades".into(), serde_json::json!(stats.trades)),
            ("win_rate".into(), serde_json::json!(stats.win_rate)),
            ("sortino".into(), serde_json::json!(sortino)),
            (
                "expectancy_rr".into(),
                serde_json::json!(if account.r_trades > 0 {
                    account.r_multiple_sum / account.r_trades as f64
                } else {
                    0.0
                }),
            ),
            (
                "expectancy_trades".into(),
                serde_json::json!(account.r_trades),
            ),
            ("max_drawdown".into(), serde_json::json!(stats.max_drawdown)),
            (
                "cumulative_return".into(),
                serde_json::json!(stats.cumulative_return),
            ),
            (
                "absolute_return".into(),
                serde_json::json!(current_equity - account.portfolio.starting_cash()),
            ),
            (
                "latest_uets_db".into(),
                serde_json::json!(self.last_event_time_ms.map(|time| time.to_string())),
            ),
            (
                "latest_decision".into(),
                serde_json::json!(self.last_decision),
            ),
            (
                "processing_latency_ms".into(),
                serde_json::json!(self.last_processing_ms),
            ),
            (
                "processing_latency_mean_ms".into(),
                serde_json::json!(self.latency.mean_ns().map(|value| value / 1_000_000.0)),
            ),
            (
                "latency_sum_ms".into(),
                serde_json::json!(self.latency.sum_ns() as f64 / 1_000_000.0),
            ),
            (
                "latency_observations".into(),
                serde_json::json!(self.latency.count()),
            ),
            (
                "decision_to_order_ms".into(),
                serde_json::json!(self.last_decision_to_order_ms),
            ),
            (
                "order_to_fill_ms".into(),
                serde_json::json!(self.last_order_to_fill_ms),
            ),
            (
                "tick_to_trade_ms".into(),
                serde_json::json!(tick_to_trade_ms),
            ),
            (
                "exchange_latency_ms".into(),
                serde_json::json!(self.exchange_latency_ms.or_else(|| {
                    self.last_event_time_ms
                        .map(|event_time| (now_ms as i64 - event_time as i64) as f64)
                })),
            ),
            (
                "public_ping_rtt_ms".into(),
                serde_json::json!(public_ping.latest_ms),
            ),
            (
                "public_ping_rtt_mean_ms".into(),
                serde_json::json!(public_ping.mean_ms),
            ),
            (
                "public_ping_rtt_p95_ms".into(),
                serde_json::json!(public_ping.p95_ms),
            ),
            (
                "public_ping_rtt_samples".into(),
                serde_json::json!(public_ping.samples),
            ),
            (
                "order_ack_rtt_ms".into(),
                serde_json::json!(order_ack.latest_ms),
            ),
            (
                "order_ack_rtt_mean_ms".into(),
                serde_json::json!(order_ack.mean_ms),
            ),
            (
                "order_ack_rtt_p95_ms".into(),
                serde_json::json!(order_ack.p95_ms),
            ),
            (
                "order_ack_rtt_samples".into(),
                serde_json::json!(order_ack.samples),
            ),
            (
                "latency_p05_ms".into(),
                serde_json::json!(
                    self.latency
                        .percentile(0.05)
                        .map(|value| value as f64 / 1_000_000.0)
                ),
            ),
            (
                "latency_p95_ms".into(),
                serde_json::json!(
                    self.latency
                        .percentile(0.95)
                        .map(|value| value as f64 / 1_000_000.0)
                ),
            ),
            (
                "latency_p99_ms".into(),
                serde_json::json!(
                    self.latency
                        .percentile(0.99)
                        .map(|value| value as f64 / 1_000_000.0)
                ),
            ),
            (
                "clock_skew_mean_ms".into(),
                serde_json::json!(skew.mean_us.map(|value| value / 1_000.0)),
            ),
            (
                "clock_skew_max_ms".into(),
                serde_json::json!(skew.max_abs_us.map(|value| value as f64 / 1_000.0)),
            ),
            ("memory_mb".into(), serde_json::json!(memory_mb)),
            ("cpu_percent".into(), serde_json::json!(cpu_percent)),
            (
                "persistence_queue".into(),
                serde_json::json!(self.persistence_queue),
            ),
            (
                "persistence_write_ms".into(),
                serde_json::json!(self.persistence_write_ms),
            ),
            (
                "persistence_errors".into(),
                serde_json::json!(self.persistence_errors),
            ),
        ]);
        let snapshot = serde_json::json!({
            "strategy_id": "ofmr",
            "asset_id": self.symbol,
            "statistics": statistics,
            "equity_history": history,
        });
        if let (Some(socket), Ok(payload)) = (&self.socket, serde_json::to_vec(&snapshot)) {
            if let Err(error) = socket.send(&payload) {
                if error.kind() != std::io::ErrorKind::WouldBlock {
                    eprintln!("[telemetry] GUI update failed: {error}");
                }
            }
        }
        self.last_publish = Some(publish_started);
    }
}

/// Process CPU utilization from monotonic process CPU-time deltas over wall
/// time between samples. Returns None until the second sample lands.
#[cfg(all(unix, target_os = "linux"))]
struct CpuSampler {
    last_cpu_ns: Option<u64>,
    last_wall: Option<std::time::Instant>,
    percent: Option<f64>,
}

#[cfg(all(unix, target_os = "linux"))]
impl CpuSampler {
    fn new() -> Self {
        Self {
            last_cpu_ns: None,
            last_wall: None,
            percent: None,
        }
    }

    fn sample(&mut self) -> Option<f64> {
        let cpu_ns = process_cpu_time_ns()?;
        let now = std::time::Instant::now();
        if let (Some(prev_cpu_ns), Some(prev_wall)) = (self.last_cpu_ns, self.last_wall) {
            let wall_s = now.duration_since(prev_wall).as_secs_f64();
            if wall_s > 0.0 {
                let cpu_s = cpu_ns.saturating_sub(prev_cpu_ns) as f64 / 1_000_000_000.0;
                self.percent = Some((cpu_s / wall_s * 100.0).clamp(0.0, 100.0));
            }
        }
        self.last_cpu_ns = Some(cpu_ns);
        self.last_wall = Some(now);
        self.percent
    }
}

/// Process-wide CPU time from the monotonic nanosecond clock. `/proc/self/stat`
/// only reports centisecond ticks on common Linux hosts, which rounded the
/// worker's short sampling windows down to 0.000% even while it was active.
#[cfg(all(unix, target_os = "linux"))]
fn process_cpu_time_ns() -> Option<u64> {
    let mut time = std::mem::MaybeUninit::<libc::timespec>::uninit();
    // SAFETY: clock_gettime initializes `time` on success.
    if unsafe { libc::clock_gettime(libc::CLOCK_PROCESS_CPUTIME_ID, time.as_mut_ptr()) } != 0 {
        return None;
    }
    // SAFETY: the successful clock_gettime call above initialized `time`.
    let time = unsafe { time.assume_init() };
    let seconds = u64::try_from(time.tv_sec).ok()?;
    let nanoseconds = u64::try_from(time.tv_nsec).ok()?;
    Some(
        seconds
            .saturating_mul(1_000_000_000)
            .saturating_add(nanoseconds),
    )
}

/// No procfs on this Unix flavor: CPU% stays n/a.
#[cfg(all(unix, not(target_os = "linux")))]
struct CpuSampler;

#[cfg(all(unix, not(target_os = "linux")))]
impl CpuSampler {
    fn new() -> Self {
        Self
    }

    fn sample(&mut self) -> Option<f64> {
        None
    }
}

#[cfg(all(test, unix, target_os = "linux"))]
mod cpu_sampler_tests {
    use super::CpuSampler;
    use std::time::{Duration, Instant};

    #[test]
    fn cpu_sampler_reports_short_process_work() {
        let mut sampler = CpuSampler::new();
        assert_eq!(sampler.sample(), None, "first sample primes the clock");
        let deadline = Instant::now() + Duration::from_millis(30);
        while Instant::now() < deadline {
            std::hint::black_box(17_u64.wrapping_mul(31));
        }
        let percent = sampler.sample().expect("second sample reports CPU");
        assert!(percent > 0.0, "short active work should not round to zero");
        assert!(percent <= 100.0);
    }
}

#[cfg(all(unix, target_os = "linux"))]
fn process_memory_mb() -> Option<f64> {
    let statm = std::fs::read_to_string("/proc/self/statm").ok()?;
    let resident_pages = statm.split_whitespace().nth(1)?.parse::<u64>().ok()?;
    Some(resident_pages as f64 * 4096.0 / 1_000_000.0)
}

#[cfg(all(unix, not(target_os = "linux")))]
fn process_memory_mb() -> Option<f64> {
    None
}

/// Stub on non-Unix platforms: nothing to run.
#[cfg(not(unix))]
pub fn run(_socket_path: &str, _symbol: &str) -> Result<(), String> {
    Err("OFMR socket consumer requires a Unix platform".to_string())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::worker::policy::apply_execution_policy;

    #[test]
    fn warming_up_diagnostic_names_missing_and_non_finite_inputs() {
        let mut features = FeatureRow::new();
        for index in 0..15 {
            features.insert(format!("Column_{index}"), index as f64);
        }
        features.insert("Column_4", f64::NAN);
        features.insert_missing("Column_9");

        assert_eq!(
            missing_model_inputs(&features),
            vec!["Column_4", "Column_9"]
        );
    }

    #[test]
    fn open_barriers_remain_anchored_to_entry_volatility() {
        let entry_barriers = Some(ActiveBarriers::new(100.0, Position::Long, 0.01, 0.1));
        let later_volatility_barriers = ActiveBarriers::new(100.0, Position::Long, 0.001, 0.01);

        assert!(later_volatility_barriers.hit(99.5));
        assert!(!active_barrier_hit(entry_barriers, 99.5));
        assert!(active_barrier_hit(entry_barriers, 99.0));
    }

    #[test]
    fn cooldown_slots_are_released_at_expiry() {
        let mut account = StrategyAccount::new(1_000.0, 1.0).unwrap();
        account.cooldown_until_ms = vec![2_000, 3_000];

        account.prune_concurrency_cooldowns(2_000);
        assert_eq!(account.cooldown_until_ms, vec![3_000]);

        account.prune_concurrency_cooldowns(3_000);
        assert!(account.cooldown_until_ms.is_empty());
    }

    #[test]
    fn legacy_account_state_v1_restores_with_default_policy() {
        let account = StrategyAccount::new(1_000.0, 1.0).unwrap();
        let bytes = bincode::serialize(&PersistedAccountStateV1 {
            version: 1,
            portfolio: account.portfolio.clone(),
            entry_fees: 0.0,
            account_sequence: account.sequence,
            entry_risk_per_unit: None,
            stop_price: None,
            target_price: None,
            r_multiple_sum: 0.0,
            r_trades: 0,
            position: Position::Flat,
            active_barriers: None,
            order_quantity: 0.0,
            order_sequence: 0,
        })
        .unwrap();

        let (_, position, open_trades, quantity, sequence, policy) =
            StrategyAccount::decode_persisted_state(&bytes, "BTCUSDT").unwrap();
        assert_eq!(position, Position::Flat);
        assert!(open_trades.is_empty());
        assert_eq!(quantity, 0.0);
        assert_eq!(sequence, 0);
        assert_eq!(policy, PersistedPolicyState::default());
    }

    #[test]
    fn live_policy_blocks_entries_during_lockout_and_trade_cap() {
        let mut policy = PersistedPolicyState {
            last_exit_timestamp_ms: 1_000,
            current_hour: Some(0),
            trades_this_hour: 1,
            ..PersistedPolicyState::default()
        };

        assert_eq!(
            apply_execution_policy(
                Decision::EnterLong,
                Position::Flat,
                &mut policy,
                2_000,
                false,
                10.0,
                2,
                300,
            ),
            Decision::Hold
        );
        assert_eq!(
            apply_execution_policy(
                Decision::EnterLong,
                Position::Flat,
                &mut policy,
                12_000,
                false,
                10.0,
                1,
                300,
            ),
            Decision::Hold
        );
        assert_eq!(
            apply_execution_policy(
                Decision::EnterLong,
                Position::Flat,
                &mut policy,
                3_600_000,
                false,
                10.0,
                1,
                300,
            ),
            Decision::EnterLong
        );
        assert_eq!(policy.trades_this_hour, 0);
    }

    #[test]
    fn live_policy_exits_at_timeout_or_barrier() {
        let mut policy = PersistedPolicyState {
            entry_timestamp_ms: Some(1_000),
            ..PersistedPolicyState::default()
        };
        assert_eq!(
            apply_execution_policy(
                Decision::Hold,
                Position::Long,
                &mut policy,
                302_000,
                false,
                0.0,
                10,
                300,
            ),
            Decision::Exit
        );
        assert_eq!(
            apply_execution_policy(
                Decision::Hold,
                Position::Long,
                &mut policy,
                2_000,
                true,
                0.0,
                10,
                300,
            ),
            Decision::Exit
        );
    }

    #[cfg(unix)]
    #[test]
    fn live_test_mode_executes_entry_as_a_simulated_fill() {
        let mut executor = OrderExecutor {
            connector: None,
            mode: "live-test".to_string(),
            max_position_usd: 10_000.0,
            min_order_size: 0.001,
            quantity: 0.0,
            sequence: 0,
            last_decision_to_order_ms: None,
            last_order_to_fill_ms: None,
            last_order_ack_rtt_ms: None,
        };
        let mut position = Position::Flat;

        let fills = executor
            .act(
                "BTCUSDT",
                Decision::EnterLong,
                &mut position,
                100.0,
                Some(99.9),
                Some(100.1),
            )
            .unwrap();

        assert_eq!(fills.len(), 1);
        assert_eq!(fills[0].side, Side::Buy);
        assert_eq!(position, Position::Long);
        assert_eq!(executor.quantity, fills[0].qty);
        assert!(fills[0].qty > 0.0);

        let mut account = StrategyAccount::new(10_000.0, 100.0).unwrap();
        account
            .apply_entry_fills(&fills, "BTCUSDT", Position::Long, 0.01, 0.1, 1_000, 100.0)
            .unwrap();
        let marks = std::collections::BTreeMap::from([("BTCUSDT".to_string(), 100.0)]);
        assert_eq!(account.portfolio.cash(), 10_000.0);
        assert_eq!(account.portfolio.equity(&marks), 10_000.0);
        assert!(account.portfolio.gross_exposure(&marks) > 0.0);
    }

    #[test]
    fn account_state_and_mark_survive_a_database_reopen() {
        let directory = tempfile::tempdir().unwrap();
        let live_db = crate::strategy::live_db::LiveDb::open(
            directory.path(),
            "recovery_session_ofmr_btcusdt",
            "ofmr",
            "btcusdt",
        );
        let mut account = StrategyAccount::new(1_000.0, 10.0).unwrap();
        account
            .apply_entry_fills(
                &[Fill::new("entry", "BTCUSDT", Side::Buy, 0.5, 100.0, 0.25)],
                "BTCUSDT",
                Position::Long,
                0.02,
                0.04,
                1_000,
                100.0,
            )
            .unwrap();
        account.mark("BTCUSDT", 102.0, true);
        let ledger_state = account.portfolio.ledger().recovery_state();
        let policy = PersistedPolicyState {
            entry_timestamp_ms: Some(1_000),
            last_exit_timestamp_ms: 500,
            current_hour: Some(0),
            trades_this_hour: 2,
        };
        let state = bincode::serialize(&PersistedAccountState {
            version: 3,
            portfolio: account.portfolio.clone(),
            account_sequence: account.sequence,
            r_multiple_sum: account.r_multiple_sum,
            r_trades: account.r_trades,
            position: Position::Long,
            open_trades: account.open_trades.clone(),
            cooldown_until_ms: vec![5_000],
            order_quantity: 0.5,
            order_sequence: 7,
            policy,
        })
        .unwrap();
        live_db.write_recovery_state(&state).unwrap();
        let market_state = bincode::serialize(&PersistedMarketState {
            version: 1,
            account_sequence: account.sequence,
            last_mark: account.last_mark,
            ledger: ledger_state,
        })
        .unwrap();
        live_db.write_market_state(&market_state).unwrap();
        drop(live_db);

        let reopened = crate::strategy::live_db::LiveDb::open(
            directory.path(),
            "recovery_session_ofmr_btcusdt",
            "ofmr",
            "btcusdt",
        );
        let bytes = reopened.read_recovery_state().unwrap().unwrap();
        let market_state = reopened.read_market_state().unwrap().unwrap();
        let (restored, position, restored_trades, quantity, order_sequence, restored_policy) =
            StrategyAccount::decode_persisted_state(&bytes, "BTCUSDT").unwrap();
        let mut restored = restored;
        assert!(
            restored
                .restore_market_state(&market_state, "BTCUSDT")
                .unwrap()
        );
        let holding = restored.portfolio.holdings().holding("BTCUSDT");
        let marks = std::collections::BTreeMap::from([("BTCUSDT".to_string(), 102.0)]);

        assert_eq!(restored.portfolio.starting_cash(), 1_000.0);
        assert_eq!(restored.portfolio.cash(), 999.75);
        assert_eq!(restored.portfolio.unrealized_pnl(&marks), 1.0);
        assert_eq!(holding.size, 0.5);
        assert_eq!(position, Position::Long);
        assert_eq!(restored.last_mark, 102.0);
        assert_eq!(restored_policy, policy);
        assert_eq!(restored.portfolio.ledger().recovery_state(), ledger_state);
        assert_eq!(
            restored.portfolio.ledger().sortino(252.0),
            account.portfolio.ledger().sortino(252.0)
        );
        assert_eq!(
            restored.portfolio.ledger().max_drawdown(),
            account.portfolio.ledger().max_drawdown()
        );
        assert_eq!(quantity, 0.5);
        assert_eq!(order_sequence, 7);
        assert_eq!(restored_trades.len(), 1);
        assert_eq!(restored.cooldown_until_ms, vec![5_000]);
        assert_eq!(restored_trades[0].quantity, 0.5);
        assert_eq!(restored.stop_price(), Some(98.0));
        assert_eq!(restored.target_price(), Some(104.0));
    }

    #[test]
    fn legacy_v2_open_position_migrates_to_one_persisted_trade_lot() {
        let mut portfolio = Portfolio::new(1_000.0, 1.0).unwrap();
        portfolio.apply_fill(&Fill::new("entry", "BTCUSDT", Side::Buy, 0.5, 100.0, 0.25));
        let barriers = ActiveBarriers::new(100.0, Position::Long, 0.02, 0.04);
        let bytes = bincode::serialize(&PersistedAccountStateV2 {
            version: 2,
            portfolio,
            entry_fees: 0.25,
            account_sequence: 4,
            entry_risk_per_unit: Some(2.0),
            stop_price: Some(barriers.stop_price),
            target_price: Some(barriers.target_price),
            r_multiple_sum: 1.5,
            r_trades: 2,
            position: Position::Long,
            active_barriers: Some(barriers),
            order_quantity: 0.5,
            order_sequence: 7,
            policy: PersistedPolicyState {
                entry_timestamp_ms: Some(1_000),
                ..PersistedPolicyState::default()
            },
        })
        .unwrap();

        let (account, position, open_trades, quantity, order_sequence, policy) =
            StrategyAccount::decode_persisted_state(&bytes, "BTCUSDT").unwrap();
        assert_eq!(position, Position::Long);
        assert_eq!(quantity, 0.5);
        assert_eq!(order_sequence, 7);
        assert_eq!(open_trades.len(), 1);
        assert_eq!(open_trades[0].stop_fraction, 0.02);
        assert_eq!(open_trades[0].entry_timestamp_ms, Some(1_000));
        assert_eq!(account.r_trades, 2);
        assert_eq!(policy.entry_timestamp_ms, Some(1_000));
    }

    #[test]
    fn rtt_window_reports_latest_mean_and_p95() {
        let mut window = RttWindow::default();
        window.record(10.0);
        window.record(20.0);
        window.record(30.0);

        let summary = window.summary();
        assert_eq!(summary.latest_ms, Some(30.0));
        assert_eq!(summary.mean_ms, Some(20.0));
        assert_eq!(summary.p95_ms, Some(30.0));
        assert_eq!(summary.samples, 3);
    }

    #[test]
    fn decode_frame_parses_name_value_lines() {
        let payload = b"price:100.5\namount:1.25\nbid_price:100.49\n";
        let row = decode_feature_row(payload).unwrap();
        assert_eq!(row.get("price"), Some(100.5));
        assert_eq!(row.get("amount"), Some(1.25));
        assert_eq!(row.get("bid_price"), Some(100.49));
    }

    #[test]
    fn decode_frame_missing_on_bad_value() {
        let payload = b"price:not_a_number\n";
        let row = decode_feature_row(payload).unwrap();
        assert!(row.get("price").is_none());
        assert!(row.get_value("price").unwrap().is_missing());
    }

    #[test]
    fn order_quantity_never_exceeds_allocated_notional() {
        let quantity = quantity_for_capital(100.0, 30_000.0, 0.001).unwrap();
        assert_eq!(quantity, 0.003);
        assert!(quantity * 30_000.0 <= 100.0);
        assert!(quantity_for_capital(100.0, 200_000.0, 0.001).is_none());
    }

    #[test]
    fn strategy_account_marks_equity_and_records_closed_trade_metrics() {
        let mut account = StrategyAccount::new(1_000.0, 1.0).unwrap();
        let entry = Fill::new("entry", "btcusdt", Side::Buy, 1.0, 100.0, 0.4);
        account
            .apply_entry_fills(
                &[entry],
                "btcusdt",
                Position::Long,
                0.0003,
                0.003,
                1_000,
                100.0,
            )
            .unwrap();
        let exit = Fill::new("exit", "btcusdt", Side::Sell, 1.0, 120.0, 0.4);
        account
            .apply_exit_fills(&[exit], 1, "btcusdt", 120.0)
            .unwrap();

        let stats = PerformanceStats::from_ledger(account.portfolio.ledger(), 1.0);
        assert_eq!(
            account.portfolio.ledger().equity_curve().last(),
            Some(&1_019.2)
        );
        assert_eq!(account.portfolio.cash(), 1_019.2);
        assert_eq!(stats.trades, 1);
        assert_eq!(stats.wins, 1);
        assert_eq!(account.r_trades, 1);
        // Risk per unit = 100 * 0.0003 = 0.03, so net R = 19.2 / 0.03.
        assert!((account.r_multiple_sum - 640.0).abs() < 1e-9);
    }

    #[test]
    fn concurrent_lots_keep_independent_risk_and_partial_exit_state() {
        let mut account = StrategyAccount::new(1_000.0, 10.0).unwrap();
        account
            .apply_entry_fills(
                &[Fill::new("entry-1", "BTCUSDT", Side::Buy, 1.0, 100.0, 0.2)],
                "BTCUSDT",
                Position::Long,
                0.01,
                0.1,
                1_000,
                100.0,
            )
            .unwrap();
        account
            .apply_entry_fills(
                &[Fill::new("entry-2", "BTCUSDT", Side::Buy, 2.0, 110.0, 0.4)],
                "BTCUSDT",
                Position::Long,
                0.02,
                0.2,
                2_000,
                110.0,
            )
            .unwrap();
        assert_eq!(account.open_trades.len(), 2);

        account
            .apply_exit_fills(
                &[Fill::new("exit-1", "BTCUSDT", Side::Sell, 1.0, 110.0, 0.1)],
                1,
                "BTCUSDT",
                110.0,
            )
            .unwrap();
        assert_eq!(account.open_trades.len(), 1);
        assert_eq!(account.open_trades[0].id, 2);
        assert_eq!(account.r_trades, 1);

        account
            .apply_exit_fills(
                &[Fill::new("exit-2a", "BTCUSDT", Side::Sell, 1.0, 120.0, 0.1)],
                2,
                "BTCUSDT",
                120.0,
            )
            .unwrap();
        assert_eq!(account.open_trades.len(), 1);
        assert_eq!(account.open_trades[0].quantity, 1.0);
        assert_eq!(account.r_trades, 1);
        account
            .apply_exit_fills(
                &[Fill::new("exit-2b", "BTCUSDT", Side::Sell, 1.0, 122.0, 0.1)],
                2,
                "BTCUSDT",
                122.0,
            )
            .unwrap();

        assert!(account.open_trades.is_empty());
        assert_eq!(account.r_trades, 2);
        assert_eq!(account.portfolio.ledger().trades().len(), 2);
    }
    #[test]
    fn execution_config_requires_mode_and_defaults_live_guard_to_false() {
        let config = ExecutionConfig::parse("execution:\n  mode: live-test\n").unwrap();
        assert_eq!(config.mode, ExecutionMode::LiveTest);
        assert!(!config.allow_live_trading);
        assert!(ExecutionConfig::parse("execution:\n  mode: live-trade\n").is_ok());
        assert!(ExecutionConfig::parse("execution:\n  mode: unsafe\n").is_err());
        let playback = ExecutionConfig::parse("execution:\n  mode: playback\n").unwrap();
        assert_eq!(playback.mode, ExecutionMode::Playback);
        assert!(!playback.allow_live_trading);
    }

    #[test]
    fn research_settings_do_not_define_an_execution_mode() {
        let config = ExecutionConfig::parse(
            "mode: live-test\nallow_live_trading: false\nplayback:\n  method: cpcv\n",
        )
        .unwrap();
        assert_eq!(config.mode, ExecutionMode::LiveTest);
        assert!(!config.allow_live_trading);
    }
}
