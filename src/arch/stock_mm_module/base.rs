use std::{
    collections::{BTreeMap, HashMap},
    path::Path,
};

use extrema_infra::{arch::market_assets::api_data::utils_data::InstrumentInfo, prelude::*};
use perp_dex::prelude::*;
use serde::{Deserialize, Serialize};

use super::{persistence::Journal, state::Engine};

#[derive(Debug, Clone, Deserialize, Serialize)]
#[serde(default)]
pub struct Config {
    pub instruments: Vec<String>,
    #[serde(default = "default_quote_spreads_ticks", alias = "quote_spreads_bps")]
    pub quote_spreads_ticks: Vec<u32>,
    pub private_streams: bool,
    pub live_order_submission: bool,
    pub journal_path: String,
    pub health_interval_sec: u64,
    pub reconcile_interval_sec: u64,
    pub run_seconds: u64,
}

impl Default for Config {
    fn default() -> Self {
        Self {
            instruments: vec!["@110".into()],
            quote_spreads_ticks: vec![2, 6, 10],
            private_streams: false,
            live_order_submission: false,
            journal_path: "data/account.jsonl".into(),
            health_interval_sec: 5,
            reconcile_interval_sec: 30,
            run_seconds: 0,
        }
    }
}

#[derive(Clone)]
pub struct StockMm {
    pub config: Config,
    pub engine: Engine,
    pub journal: Journal,
    pub command_registry: std::sync::Arc<CommandRegistry>,
    pub cli: LighterCli,
    pub stale: bool,
    pub keepalive: HashMap<u64, WsKeepalive>,
    pub metadata_ready: bool,
    pub private_ready: bool,
    pub zero_fee_ready: bool,
    pub observed_positions: BTreeMap<String, rust_decimal::Decimal>,
    pub instrument_info: BTreeMap<String, InstrumentInfo>,
    pub layers: BTreeMap<u32, QuoteLayerState>,
    pub round_closing: bool,
    pub round_pause_until_us: Option<u64>,
    pub quote_retry_after_us: Option<u64>,
}

#[derive(Debug, Clone)]
pub struct QuoteLayerState {
    pub pair_id: u64,
    pub spread_bps: u32,
    pub expires_at_us: u64,
    pub closing: bool,
    pub cancel_submitted: bool,
}

fn default_quote_spreads_ticks() -> Vec<u32> {
    vec![2, 6, 10]
}

impl StockMm {
    pub fn new(config: Config) -> Result<Self, String> {
        let mut journal = Journal::open(&config.journal_path).map_err(|e| e.to_string())?;
        let engine = journal.replay()?;
        Ok(Self {
            config,
            engine,
            journal,
            command_registry: std::sync::Arc::new(CommandRegistry::default()),
            cli: LighterCli::default(),
            stale: true,
            keepalive: [10, 11, 12, 13]
                .into_iter()
                .map(|id| (id, lighter_keepalive()))
                .collect(),
            metadata_ready: false,
            private_ready: false,
            zero_fee_ready: false,
            observed_positions: BTreeMap::new(),
            instrument_info: BTreeMap::new(),
            layers: BTreeMap::new(),
            round_closing: false,
            round_pause_until_us: None,
            quote_retry_after_us: None,
        })
    }

    pub fn from_file(path: impl AsRef<Path>) -> Result<Self, String> {
        let text = std::fs::read_to_string(path).map_err(|e| e.to_string())?;
        let cfg: Config = toml::from_str(&text).map_err(|e| e.to_string())?;
        Self::new(cfg)
    }

    pub fn record(&mut self, event: super::state::AccountEvent) -> Result<(), String> {
        let mut candidate = self.engine.clone();
        candidate.apply(&event)?;
        // WS snapshots and REST reconciliation intentionally repeat events.
        // Do not grow the journal when the normalized state did not change.
        if candidate == self.engine {
            return Ok(());
        }
        self.journal.append(&event)?;
        self.engine = candidate;
        Ok(())
    }

    /// Persist a new logical pair and return its stable ID.
    pub fn create_pair(
        &mut self,
        instrument: &str,
        quantity: rust_decimal::Decimal,
        spread_bps: u32,
        timestamp_us: u64,
    ) -> Result<u64, String> {
        if !self
            .config
            .instruments
            .iter()
            .any(|configured| configured == instrument)
        {
            return Err("instrument is not configured".into());
        }
        if !self.strategy_ready() {
            return Err("market/account state is not reconciled".into());
        }
        let id = self.engine.next_pair_id();
        self.record(super::state::AccountEvent::PairCreated {
            id,
            instrument: instrument.to_owned(),
            quantity,
            spread_bps,
            timestamp_us,
        })?;
        Ok(id)
    }

    /// Journal the order intent first; the caller may submit it only afterward.
    pub fn plan_order(
        &mut self,
        pair_id: u64,
        side: super::state::Side,
        quantity: rust_decimal::Decimal,
        price: rust_decimal::Decimal,
        timestamp_us: u64,
    ) -> Result<u64, String> {
        if !self.strategy_ready() {
            return Err("market/account state is not reconciled".into());
        }
        let client_id = self.engine.next_client_order_id();
        self.record(super::state::AccountEvent::OrderPlanned(
            super::state::OrderAttempt {
                client_id,
                pair_id,
                side,
                quantity,
                limit_price: price,
                exchange_id: None,
                phase: super::state::OrderPhase::Planned,
                updated_at_us: timestamp_us,
                reported_filled: rust_decimal::Decimal::ZERO,
            },
        ))?;
        Ok(client_id)
    }

    pub fn rebuild_quote_layers(&mut self, timeout_us: u64, _now_us: u64) {
        self.layers.clear();
        for pair in self.engine.pairs.values() {
            if pair.spread_bps == 0 || pair.complete() {
                continue;
            }
            self.layers.insert(
                pair.spread_bps,
                QuoteLayerState {
                    pair_id: pair.id,
                    spread_bps: pair.spread_bps,
                    expires_at_us: pair.created_at_us.saturating_add(timeout_us),
                    closing: false,
                    cancel_submitted: false,
                },
            );
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::arch::stock_mm_module::state::AccountEvent;
    use rust_decimal::Decimal;

    #[test]
    fn duplicate_account_events_are_not_replayed_to_journal() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("account.jsonl");
        let mut mm = StockMm::new(Config {
            journal_path: path.to_string_lossy().into_owned(),
            ..Config::default()
        })
        .unwrap();
        let event = AccountEvent::BaselinePosition {
            instrument: "@181".into(),
            size: Decimal::ZERO,
            timestamp_us: 1,
        };
        mm.record(event.clone()).unwrap();
        mm.record(event).unwrap();
        let lines = std::fs::read_to_string(path).unwrap();
        assert_eq!(lines.lines().count(), 1);
    }
}
