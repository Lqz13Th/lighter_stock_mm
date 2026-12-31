use rust_decimal::Decimal;

use super::state::*;

impl Engine {
    /// Deterministic normalized market transition shared by live and replay adapters.
    pub fn apply_market(&mut self, event: &MarketEvent) {
        let book = self.books.entry(event.instrument.clone()).or_default();
        if matches!(event.kind, BookKind::Snapshot | BookKind::Bbo) {
            book.bids.clear();
            book.asks.clear();
            book.initialized = true;
            book.stale = false;
        }
        if event.kind == BookKind::Incremental
            && book
                .sequence
                .zip(event.sequence_previous)
                .is_some_and(|(old, previous)| old != previous)
        {
            book.stale = true;
        }
        apply_book_levels(&mut book.bids, &event.bids);
        apply_book_levels(&mut book.asks, &event.asks);
        book.sequence = event.sequence.or(book.sequence);
        book.received_at_us = event.timestamp_us;
    }

    pub fn next_pair_id(&self) -> PairId {
        self.pairs
            .last_key_value()
            .map_or(1, |(id, _)| id.saturating_add(1))
    }

    pub fn next_client_order_id(&self) -> ClientOrderId {
        self.orders
            .last_key_value()
            .map_or(1, |(id, _)| id.saturating_add(1))
    }

    /// Stage only the records read by apply. The full ledger stays untouched
    /// until durable append succeeds. Keep replay and live validation identical.
    pub(super) fn record_with(
        &mut self,
        event: &AccountEvent,
        append: impl FnOnce(&AccountEvent) -> Result<(), String>,
    ) -> Result<(), String> {
        let mut staged = Self::default();
        match event {
            AccountEvent::Fill(fill) => {
                let key = fill.key();
                if self.fills.contains_key(&key) {
                    // apply checks the complete payload, including fee and identity.
                    return self.apply(event);
                }
                if let Some(id) = fill.client_id
                    && let Some(order) = self.orders.get(&id)
                {
                    staged.orders.insert(id, order.clone());
                    if let Some(pair) = self.pairs.get(&order.pair_id) {
                        staged.pairs.insert(pair.id, pair.clone());
                    }
                } else {
                    // Mapping by exchange ID needs the complete order index.
                    return self.record_full(event, append);
                }
            },
            AccountEvent::OrderUpdated { client_id, .. } => {
                if !self.pending_fills.is_empty() {
                    // A single update can resolve fills on multiple pairs.
                    return self.record_full(event, append);
                }
                if let Some(order) = self.orders.get(client_id) {
                    staged.orders.insert(*client_id, order.clone());
                }
            },
            AccountEvent::OrderPlanned(order) | AccountEvent::DynamicMarketOrderPlanned(order) => {
                if let Some(pair) = self.pairs.get(&order.pair_id) {
                    staged.pairs.insert(pair.id, pair.clone());
                    for id in &pair.leg(order.side).attempts {
                        staged.orders.insert(*id, self.orders[id].clone());
                    }
                }
                if let Some(previous) = self.orders.get(&order.client_id) {
                    staged.orders.insert(previous.client_id, previous.clone());
                }
            },
            AccountEvent::PairCreated { .. } => {
                // IDs must increase strictly. Only the last key is needed.
                if let Some((&id, pair)) = self.pairs.last_key_value() {
                    staged.pairs.insert(id, pair.clone());
                }
            },
            AccountEvent::DynamicStop { pair_id, .. }
            | AccountEvent::DynamicRecoveryComplete { pair_id } => {
                if let Some(pair) = self.pairs.get(pair_id) {
                    staged.pairs.insert(*pair_id, pair.clone());
                }
                if let Some(stop) = self.dynamic_stops.get(pair_id) {
                    staged.dynamic_stops.insert(*pair_id, *stop);
                }
                staged.dynamic_recovered_through = self.dynamic_recovered_through;
                let before = staged.clone();
                staged.apply(event)?;
                if staged != before {
                    append(event)?;
                    self.dynamic_stops.extend(staged.dynamic_stops);
                    self.dynamic_recovered_through = staged.dynamic_recovered_through;
                }
                return Ok(());
            },
            AccountEvent::BaselinePosition { .. } => return self.record_full(event, append),
        }
        staged.apply(event)?;
        if let AccountEvent::OrderUpdated { client_id, .. } = event
            && staged.orders.get(client_id) == self.orders.get(client_id)
        {
            return Ok(());
        }
        append(event)?;
        // extend uses point inserts. BTreeMap::append can walk the entire history.
        self.pairs.extend(staged.pairs);
        self.orders.extend(staged.orders);
        self.fills.extend(staged.fills);
        self.dynamic_market_orders
            .extend(staged.dynamic_market_orders);
        Ok(())
    }

    fn record_full(
        &mut self,
        event: &AccountEvent,
        append: impl FnOnce(&AccountEvent) -> Result<(), String>,
    ) -> Result<(), String> {
        let mut candidate = self.clone();
        candidate.apply(event)?;
        if candidate != *self {
            append(event)?;
            *self = candidate;
        }
        Ok(())
    }

    /// Deterministic transition used by journal replay and staged live updates.
    pub fn apply(&mut self, event: &AccountEvent) -> Result<(), String> {
        match event {
            AccountEvent::BaselinePosition {
                instrument, size, ..
            } => {
                self.baseline_positions.insert(instrument.clone(), *size);
            },
            AccountEvent::PairCreated {
                id,
                instrument,
                quantity,
                spread_bps,
                timestamp_us,
            } => {
                if *quantity <= Decimal::ZERO
                    || self.pairs.contains_key(id)
                    || self
                        .pairs
                        .last_key_value()
                        .is_some_and(|(previous, _)| id <= previous)
                {
                    return Err("invalid quantity or duplicate pair ID".into());
                }
                self.pairs.insert(
                    *id,
                    OrderPair {
                        id: *id,
                        instrument: instrument.clone(),
                        target_quantity: *quantity,
                        spread_bps: *spread_bps,
                        created_at_us: *timestamp_us,
                        bid: Leg::default(),
                        ask: Leg::default(),
                        completed_at_us: None,
                    },
                );
            },
            AccountEvent::OrderPlanned(order) | AccountEvent::DynamicMarketOrderPlanned(order) => {
                if order.client_id == 0
                    || order.client_id >= (1u64 << 48)
                    || self.orders.contains_key(&order.client_id)
                    || order.quantity <= Decimal::ZERO
                    || order.limit_price <= Decimal::ZERO
                    || order.phase != OrderPhase::Planned
                    || order.exchange_id.is_some()
                    || order.reported_filled != Decimal::ZERO
                {
                    return Err("invalid order plan or reused client ID".into());
                }
                let pair = self.pairs.get_mut(&order.pair_id).ok_or("unknown pair")?;
                let target = pair.target_quantity;
                let leg = pair.leg(order.side);
                if leg
                    .attempts
                    .iter()
                    .any(|id| !self.orders[id].phase.terminal())
                {
                    return Err("previous leg attempt is unresolved".into());
                }
                // Do not replace from a terminal order's cumulative quantity until
                // every execution has reached the ledger (REST/WS can arrive later).
                let reported: Decimal = leg
                    .attempts
                    .iter()
                    .map(|id| self.orders[id].reported_filled)
                    .sum();
                if !quantity_matches(reported, leg.filled)
                    || (leg.filled + order.quantity > target
                        && !quantity_matches(leg.filled + order.quantity, target))
                {
                    return Err("fill recovery incomplete or leg would overfill".into());
                }
                pair.leg_mut(order.side).attempts.push(order.client_id);
                self.orders.insert(order.client_id, order.clone());
                if matches!(event, AccountEvent::DynamicMarketOrderPlanned(_)) {
                    self.dynamic_market_orders.insert(order.client_id);
                }
            },
            AccountEvent::OrderUpdated {
                client_id,
                exchange_id,
                phase,
                cumulative_filled,
                timestamp_us,
            } => {
                let order = self
                    .orders
                    .get_mut(client_id)
                    .ok_or("unknown client order ID")?;
                if *cumulative_filled < Decimal::ZERO
                    || (*cumulative_filled > order.quantity
                        && !quantity_matches(*cumulative_filled, order.quantity))
                {
                    return Err("invalid cumulative fill".into());
                }
                if *timestamp_us >= order.updated_at_us {
                    if let Some(old) = &order.exchange_id {
                        if old != exchange_id {
                            return Err("exchange identity changed".into());
                        }
                    }
                    order.exchange_id = Some(exchange_id.clone());
                    if !order.phase.terminal() {
                        order.phase = *phase;
                    }
                    order.reported_filled = order.reported_filled.max(*cumulative_filled);
                    order.updated_at_us = *timestamp_us;
                }
                let pending = self.pending_fills.values().cloned().collect::<Vec<_>>();
                for fill in pending {
                    if self.apply_known_fill(&fill)? {
                        self.pending_fills.remove(&fill.key());
                    }
                }
            },
            AccountEvent::Fill(fill) => {
                let key = fill.key();
                if let Some(previous) = self.fills.get(&key) {
                    if previous != fill {
                        return Err("conflicting execution replay".into());
                    }
                    return Ok(());
                }
                if fill.quantity <= Decimal::ZERO || fill.price <= Decimal::ZERO {
                    return Err("invalid execution quantity or price".into());
                }
                if !self.apply_known_fill(fill)? {
                    self.pending_fills.insert(key.clone(), fill.clone());
                }
                self.fills.insert(key, fill.clone());
            },
            AccountEvent::DynamicStop {
                pair_id,
                retry_after_us,
            } => {
                if !self.pairs.contains_key(pair_id) {
                    return Err("unknown dynamic executor".into());
                }
                self.dynamic_stops
                    .entry(*pair_id)
                    .or_insert(*retry_after_us);
            },
            AccountEvent::DynamicRecoveryComplete { pair_id } => {
                if !self.pairs.contains_key(pair_id) || *pair_id < self.dynamic_recovered_through {
                    return Err("invalid dynamic recovery marker".into());
                }
                self.dynamic_recovered_through = *pair_id;
            },
        }
        Ok(())
    }

    fn apply_known_fill(&mut self, fill: &Fill) -> Result<bool, String> {
        let id = fill
            .client_id
            .filter(|id| self.orders.contains_key(id))
            .or_else(|| {
                self.orders
                    .values()
                    .find(|o| o.exchange_id.as_deref() == Some(&fill.exchange_order_id))
                    .map(|o| o.client_id)
            });
        let Some(id) = id else {
            return Ok(false);
        };
        let order = &self.orders[&id];
        let pair = self.pairs.get_mut(&order.pair_id).ok_or("pair missing")?;
        if pair.instrument != fill.instrument || order.side != fill.side {
            return Err("execution belongs to a different market/leg".into());
        }
        if order
            .exchange_id
            .as_ref()
            .is_some_and(|known| known != &fill.exchange_order_id)
        {
            return Err("execution order identity mismatch".into());
        }
        let target = pair.target_quantity;
        let leg = pair.leg_mut(fill.side);
        if leg.filled + fill.quantity > target
            && !quantity_matches(leg.filled + fill.quantity, target)
        {
            return Err("pair leg overfill".into());
        }
        leg.filled += fill.quantity;
        leg.notional += fill.quantity * fill.price;
        leg.fee_quote += fill.fee_quote;
        leg.fee_raw = leg.fee_raw.saturating_add(fill.fee_raw);
        if fill.fee_raw != 0 {
            leg.fee_known = false;
        }
        if pair.complete() {
            pair.completed_at_us = Some(pair.completed_at_us.unwrap_or(0).max(fill.timestamp_us));
        }
        Ok(true)
    }

    pub fn metrics(&self) -> PairMetrics {
        let pairs = self.pairs.len();
        let complete = self.pairs.values().filter(|p| p.complete()).count();
        let bid_filled = self
            .pairs
            .values()
            .filter(|p| quantity_matches(p.bid.filled, p.target_quantity))
            .count();
        let ask_filled = self
            .pairs
            .values()
            .filter(|p| quantity_matches(p.ask.filled, p.target_quantity))
            .count();
        PairMetrics {
            created_pairs: pairs,
            completed_pairs: complete,
            completed_pair_ratio: ratio(complete, pairs),
            bid_leg_fill_ratio: ratio(bid_filled, pairs),
            ask_leg_fill_ratio: ratio(ask_filled, pairs),
            realized_pair_pnl: self
                .pairs
                .values()
                .filter_map(OrderPair::realized_pair_pnl)
                .sum(),
            completed_pairs_with_unknown_fee: self
                .pairs
                .values()
                .filter(|p| p.complete() && p.realized_pair_pnl().is_none())
                .count(),
            // Deliberately per instrument: stock shares must never be summed across symbols.
        }
    }

    pub fn reconciliation_complete(&self) -> bool {
        if !self.pending_fills.is_empty() {
            return false;
        }
        let mut applied = std::collections::HashMap::new();
        let by_exchange: std::collections::HashMap<_, _> = self
            .orders
            .values()
            .filter_map(|order| order.exchange_id.as_deref().map(|id| (id, order.client_id)))
            .collect();
        for fill in self.fills.values() {
            let id = fill
                .client_id
                .filter(|id| self.orders.contains_key(id))
                .or_else(|| by_exchange.get(fill.exchange_order_id.as_str()).copied());
            if let Some(id) = id {
                *applied.entry(id).or_insert(Decimal::ZERO) += fill.quantity;
            }
        }
        self.orders.values().all(|order| {
            quantity_matches(
                applied.get(&order.client_id).copied().unwrap_or_default(),
                order.reported_filled,
            )
        })
    }

    /// Returns true when a quote pair has a terminal canceled/rejected leg,
    /// is still incomplete, and all reported executions for that pair have
    /// reached the fill ledger. The controller can safely cancel the sibling
    /// and recover the round without racing a late fill event.
    pub fn pair_requires_recovery(&self, pair_id: PairId) -> bool {
        let Some(pair) = self.pairs.get(&pair_id) else {
            return false;
        };
        if pair.complete() {
            return false;
        }

        let attempts = pair
            .bid
            .attempts
            .iter()
            .chain(pair.ask.attempts.iter())
            .filter_map(|id| self.orders.get(id));
        let mut canceled_leg = false;
        for order in attempts {
            if matches!(order.phase, OrderPhase::Canceled | OrderPhase::Rejected) {
                canceled_leg = true;
            }
            let applied: Decimal = self
                .fills
                .values()
                .filter(|fill| fill.client_id == Some(order.client_id))
                .map(|fill| fill.quantity)
                .sum();
            if !quantity_matches(applied, order.reported_filled) {
                return false;
            }
        }
        canceled_leg
    }
}

fn apply_book_levels(
    book: &mut std::collections::BTreeMap<Decimal, Decimal>,
    levels: &[BookLevel],
) {
    for level in levels {
        if level.delete || level.quantity <= Decimal::ZERO {
            book.remove(&level.price);
        } else {
            book.insert(level.price, level.quantity);
        }
    }
}

fn ratio(n: usize, d: usize) -> Option<f64> {
    (d > 0).then(|| n as f64 / d as f64)
}

#[derive(Debug, serde::Serialize)]
pub struct PairMetrics {
    pub created_pairs: usize,
    pub completed_pairs: usize,
    pub completed_pair_ratio: Option<f64>,
    pub bid_leg_fill_ratio: Option<f64>,
    pub ask_leg_fill_ratio: Option<f64>,
    pub realized_pair_pnl: Decimal,
    pub completed_pairs_with_unknown_fee: usize,
}

#[cfg(test)]
mod tests {
    use super::*;

    fn create_pair(engine: &mut Engine) {
        engine
            .apply(&AccountEvent::PairCreated {
                id: 123,
                instrument: "@110".into(),
                quantity: Decimal::from(2),
                spread_bps: 2,
                timestamp_us: 1,
            })
            .unwrap();
    }

    #[test]
    fn normalized_market_events_are_shared_state_transitions() {
        let mut engine = Engine::default();
        engine.apply_market(&MarketEvent {
            instrument: "@110".into(),
            kind: BookKind::Snapshot,
            bids: vec![BookLevel {
                price: Decimal::from(100),
                quantity: Decimal::from(5),
                delete: false,
            }],
            asks: vec![BookLevel {
                price: Decimal::from(101),
                quantity: Decimal::from(6),
                delete: false,
            }],
            sequence_previous: None,
            sequence: Some(10),
            timestamp_us: 1,
        });
        assert_eq!(engine.books["@110"].best_bid(), Some(Decimal::from(100)));
        engine.apply_market(&MarketEvent {
            instrument: "@110".into(),
            kind: BookKind::Incremental,
            bids: vec![BookLevel {
                price: Decimal::from(100),
                quantity: Decimal::ZERO,
                delete: true,
            }],
            asks: vec![],
            sequence_previous: Some(10),
            sequence: Some(11),
            timestamp_us: 2,
        });
        assert_eq!(engine.books["@110"].best_bid(), None);
        engine.apply_market(&MarketEvent {
            instrument: "@110".into(),
            kind: BookKind::Incremental,
            bids: vec![],
            asks: vec![],
            sequence_previous: Some(9),
            sequence: Some(12),
            timestamp_us: 3,
        });
        assert!(engine.books["@110"].stale);
    }

    fn order(id: u64, side: Side, price: i64) -> OrderAttempt {
        OrderAttempt {
            client_id: id,
            pair_id: 123,
            side,
            quantity: Decimal::from(2),
            limit_price: Decimal::from(price),
            exchange_id: None,
            phase: OrderPhase::Planned,
            updated_at_us: 1,
            reported_filled: Decimal::ZERO,
        }
    }

    fn fill(id: u64, side: Side, execution: &str, price: i64) -> AccountEvent {
        AccountEvent::Fill(Fill {
            instrument: "@110".into(),
            execution_id: execution.into(),
            exchange_order_id: format!("ex-{id}"),
            client_id: Some(id),
            side,
            quantity: Decimal::from(2),
            price: Decimal::from(price),
            fee_quote: Decimal::ZERO,
            fee_raw: 0,
            timestamp_us: id,
        })
    }

    #[test]
    fn realized_pair_pnl_is_zero_until_both_legs_complete() {
        let mut engine = Engine::default();
        create_pair(&mut engine);
        engine
            .apply(&AccountEvent::OrderPlanned(order(1, Side::Bid, 100)))
            .unwrap();
        engine.apply(&fill(1, Side::Bid, "b1", 100)).unwrap();
        assert_eq!(engine.pairs[&123].realized_pair_pnl(), Some(Decimal::ZERO));
        assert_eq!(engine.pairs[&123].unmatched_exposure(), Decimal::from(2));

        engine
            .apply(&AccountEvent::OrderPlanned(order(2, Side::Ask, 101)))
            .unwrap();
        engine.apply(&fill(2, Side::Ask, "a1", 101)).unwrap();
        assert!(engine.pairs[&123].complete());
        assert_eq!(
            engine.pairs[&123].realized_pair_pnl(),
            Some(Decimal::from(2))
        );
    }

    #[test]
    fn exchange_decimal_serialization_completes_pair() {
        let mut engine = Engine::default();
        let target = Decimal::from_str_exact("0.000370").unwrap();
        let exchange_fill = Decimal::from_str_exact("0.0003699999999999999946917462").unwrap();
        engine
            .apply(&AccountEvent::PairCreated {
                id: 123,
                instrument: "@110".into(),
                quantity: target,
                spread_bps: 2,
                timestamp_us: 1,
            })
            .unwrap();
        for (client_id, side, price) in [
            (1, Side::Bid, Decimal::from(100)),
            (2, Side::Ask, Decimal::from(101)),
        ] {
            engine
                .apply(&AccountEvent::OrderPlanned(OrderAttempt {
                    client_id,
                    pair_id: 123,
                    side,
                    quantity: target,
                    limit_price: price,
                    exchange_id: None,
                    phase: OrderPhase::Planned,
                    updated_at_us: 2,
                    reported_filled: Decimal::ZERO,
                }))
                .unwrap();
            engine
                .apply(&AccountEvent::Fill(Fill {
                    instrument: "@110".into(),
                    execution_id: format!("fill-{client_id}"),
                    exchange_order_id: format!("ex-{client_id}"),
                    client_id: Some(client_id),
                    side,
                    quantity: exchange_fill,
                    price,
                    fee_quote: Decimal::ZERO,
                    fee_raw: 0,
                    timestamp_us: 3,
                }))
                .unwrap();
        }
        assert!(engine.pairs[&123].complete());
        assert_eq!(engine.metrics().completed_pairs, 1);
    }

    #[test]
    fn duplicate_fill_is_ignored_but_conflicting_replay_fails() {
        let mut engine = Engine::default();
        create_pair(&mut engine);
        engine
            .apply(&AccountEvent::OrderPlanned(order(1, Side::Bid, 100)))
            .unwrap();
        let event = fill(1, Side::Bid, "same", 100);
        engine.apply(&event).unwrap();
        engine.apply(&event).unwrap();
        assert_eq!(engine.pairs[&123].bid.filled, Decimal::from(2));
        assert_eq!(engine.fills.len(), 1);
        assert!(engine.apply(&fill(1, Side::Bid, "same", 99)).is_err());
    }

    #[test]
    fn pair_pnl_is_not_reported_net_when_fee_ticks_are_unconverted() {
        let mut engine = Engine::default();
        create_pair(&mut engine);
        engine
            .apply(&AccountEvent::OrderPlanned(order(1, Side::Bid, 100)))
            .unwrap();
        let mut bid = match fill(1, Side::Bid, "b-fee", 100) {
            AccountEvent::Fill(fill) => fill,
            _ => unreachable!(),
        };
        bid.fee_raw = 12;
        engine.apply(&AccountEvent::Fill(bid)).unwrap();
        engine
            .apply(&AccountEvent::OrderPlanned(order(2, Side::Ask, 101)))
            .unwrap();
        engine
            .apply(&fill(2, Side::Ask, "a-zero-fee", 101))
            .unwrap();
        assert_eq!(engine.pairs[&123].realized_pair_pnl(), None);
        assert_eq!(engine.metrics().completed_pairs_with_unknown_fee, 1);
    }

    #[test]
    fn fill_arriving_before_order_update_is_held_and_then_applied() {
        let mut engine = Engine::default();
        create_pair(&mut engine);
        engine.apply(&fill(7, Side::Bid, "early", 100)).unwrap();
        assert_eq!(engine.pending_fills.len(), 1);
        let planned = order(7, Side::Bid, 100);
        engine.apply(&AccountEvent::OrderPlanned(planned)).unwrap();
        engine
            .apply(&AccountEvent::OrderUpdated {
                client_id: 7,
                exchange_id: "ex-7".into(),
                phase: OrderPhase::Live,
                cumulative_filled: Decimal::from(2),
                timestamp_us: 2,
            })
            .unwrap();
        assert_eq!(engine.pairs[&123].bid.filled, Decimal::from(2));
        assert!(engine.pending_fills.is_empty());
    }

    #[test]
    fn canceled_incomplete_pair_requires_round_recovery() {
        let mut engine = Engine::default();
        create_pair(&mut engine);
        engine
            .apply(&AccountEvent::OrderPlanned(OrderAttempt {
                client_id: 1,
                pair_id: 123,
                side: Side::Bid,
                quantity: Decimal::from(2),
                limit_price: Decimal::from(100),
                exchange_id: None,
                phase: OrderPhase::Planned,
                updated_at_us: 1,
                reported_filled: Decimal::ZERO,
            }))
            .unwrap();
        engine
            .apply(&AccountEvent::OrderPlanned(OrderAttempt {
                client_id: 2,
                pair_id: 123,
                side: Side::Ask,
                quantity: Decimal::from(2),
                limit_price: Decimal::from(101),
                exchange_id: None,
                phase: OrderPhase::Planned,
                updated_at_us: 1,
                reported_filled: Decimal::ZERO,
            }))
            .unwrap();
        engine
            .apply(&AccountEvent::OrderUpdated {
                client_id: 2,
                exchange_id: "ask".into(),
                phase: OrderPhase::Canceled,
                cumulative_filled: Decimal::ZERO,
                timestamp_us: 2,
            })
            .unwrap();
        assert!(engine.pair_requires_recovery(123));

        engine
            .apply(&AccountEvent::OrderUpdated {
                client_id: 1,
                exchange_id: "bid".into(),
                phase: OrderPhase::Filled,
                cumulative_filled: Decimal::from(2),
                timestamp_us: 3,
            })
            .unwrap();
        engine
            .apply(&AccountEvent::Fill(Fill {
                instrument: "@110".into(),
                execution_id: "recovery-fill".into(),
                exchange_order_id: "bid".into(),
                client_id: Some(1),
                side: Side::Bid,
                quantity: Decimal::from(2),
                price: Decimal::from(100),
                fee_quote: Decimal::ZERO,
                fee_raw: 0,
                timestamp_us: 3,
            }))
            .unwrap();
        assert!(engine.pair_requires_recovery(123));
    }

    #[test]
    fn staged_changes_match_replay_and_survive_append_failure() {
        let mut live = Engine::default();
        let mut replay = Engine::default();
        let plan = order(1, Side::Bid, 100);
        let mut unknown = fill(1, Side::Bid, "late", 100);
        if let AccountEvent::Fill(f) = &mut unknown {
            f.client_id = None;
            f.quantity = Decimal::ONE;
        }
        let mut part = fill(1, Side::Bid, "known", 100);
        if let AccountEvent::Fill(f) = &mut part {
            f.quantity = Decimal::ONE;
        }
        let update = AccountEvent::OrderUpdated {
            client_id: 1,
            exchange_id: "ex-1".into(),
            phase: OrderPhase::Filled,
            cumulative_filled: Decimal::from(2),
            timestamp_us: 4,
        };
        let stop = AccountEvent::DynamicStop {
            pair_id: 123,
            retry_after_us: 0,
        };
        for event in [
            AccountEvent::PairCreated {
                id: 123,
                instrument: "@110".into(),
                quantity: Decimal::from(2),
                spread_bps: 2,
                timestamp_us: 1,
            },
            AccountEvent::OrderPlanned(plan.clone()),
            unknown,
            part.clone(),
            part.clone(),
            update.clone(),
            update,
            stop.clone(),
            stop,
            AccountEvent::DynamicMarketOrderPlanned(order(2, Side::Ask, 99)),
            fill(2, Side::Ask, "closed", 99),
            AccountEvent::DynamicRecoveryComplete { pair_id: 123 },
        ] {
            let previous = replay.clone();
            replay.apply(&event).unwrap();
            let changed = previous != replay;
            let failed = live.record_with(&event, |_| Err("disk unavailable".into()));
            assert_eq!(failed.is_err(), changed);
            assert_eq!(live, previous);
            let mut wrote = false;
            live.record_with(&event, |_| {
                wrote = true;
                Ok(())
            })
            .unwrap();
            assert_eq!(wrote, changed);
            assert_eq!(live, replay);
        }
        for invalid in [
            AccountEvent::OrderPlanned(plan),
            fill(1, Side::Bid, "known", 101),
            fill(1, Side::Bid, "overfill", 100),
            AccountEvent::DynamicRecoveryComplete { pair_id: 122 },
        ] {
            assert!(
                live.record_with(&invalid, |_| panic!("invalid append"))
                    .is_err()
            );
            assert_eq!(live, replay);
        }
    }

    #[test]
    #[ignore = "offline journal parity and scale test, requires MM_TEST_JOURNAL"]
    fn historical_ledger_parity_and_scale() {
        use std::{io::BufRead, time::Instant};
        let file = std::fs::File::open(std::env::var("MM_TEST_JOURNAL").unwrap()).unwrap();
        let mut ledger = Engine::default();
        let mut replay = Engine::default();
        let mut count = 0;
        let mut recent = std::collections::VecDeque::new();
        for line in std::io::BufReader::new(file).lines() {
            let event: AccountEvent = serde_json::from_str(&line.unwrap()).unwrap();
            if matches!(event, AccountEvent::Fill(_)) {
                recent.push_back(event.clone());
                if recent.len() > 100 {
                    recent.pop_front();
                }
            }
            ledger.record_with(&event, |_| Ok(())).unwrap();
            replay.apply(&event).unwrap();
            count += 1;
        }
        assert!(ledger == replay);
        assert_eq!(recent.len(), 100);
        eprintln!(
            "equal after {count} events and {} orders",
            ledger.orders.len()
        );
        drop(replay);
        let start = Instant::now();
        for e in &recent {
            ledger
                .record_full(e, |_| panic!("duplicate write"))
                .unwrap();
        }
        eprintln!("old 100 duplicates {:?}", start.elapsed());
        for n in [200_000, 500_000, 1_000_000] {
            while ledger.orders.len() < n {
                let id = ledger.next_pair_id();
                let client = ledger.next_client_order_id();
                ledger
                    .apply(&AccountEvent::PairCreated {
                        id,
                        instrument: "@181".into(),
                        quantity: Decimal::from(2),
                        spread_bps: 1000,
                        timestamp_us: id,
                    })
                    .unwrap();
                let mut extra = order(client, Side::Bid, 100);
                extra.pair_id = id;
                ledger.apply(&AccountEvent::OrderPlanned(extra)).unwrap();
                ledger
                    .apply(&AccountEvent::OrderUpdated {
                        client_id: client,
                        exchange_id: format!("extra-{client}"),
                        phase: OrderPhase::Canceled,
                        cumulative_filled: Decimal::ZERO,
                        timestamp_us: id,
                    })
                    .unwrap();
            }
            let start = Instant::now();
            for _ in 0..100 {
                for e in &recent {
                    ledger
                        .record_with(e, |_| panic!("duplicate write"))
                        .unwrap();
                }
            }
            let batch = start.elapsed() / 100;
            let start = Instant::now();
            std::hint::black_box(ledger.reconciliation_complete());
            eprintln!(
                "{n} orders, 100 duplicates {batch:?}, full check {:?}",
                start.elapsed()
            );
        }
    }
}
