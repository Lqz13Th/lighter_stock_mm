use std::sync::Arc;

use extrema_infra::{
    arch::market_assets::{
        api_data::account_data::OrderAckData,
        api_general::{CancelOrderParams, OrderParams},
    },
    prelude::*,
};
use perp_dex::prelude::*;

/// Live execution boundary. It is intentionally disabled by default.
#[derive(Clone)]
pub struct LighterExecution {
    pub cli: LighterCli,
    pub registry: Arc<CommandRegistry>,
    pub live_enabled: bool,
}

impl LighterExecution {
    pub async fn place(&self, orders: &[OrderParams]) -> InfraResult<Vec<OrderAckData>> {
        if !self.live_enabled {
            return Err(InfraError::Msg("live order submission disabled".into()));
        }
        self.cli.place_orders(orders.to_vec()).await
    }

    pub async fn cancel(&self, orders: &[CancelOrderParams]) -> InfraResult<Vec<OrderAckData>> {
        if !self.live_enabled {
            return Err(InfraError::Msg("live order submission disabled".into()));
        }
        self.cli.cancel_orders(orders.to_vec()).await
    }
}
