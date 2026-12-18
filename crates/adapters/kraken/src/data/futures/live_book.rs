use std::sync::Arc;

use nautilus_model::{data::LiveBookSequence, orderbook::OrderBook};

#[derive(Debug)]
pub(super) struct FuturesLiveBook {
    pub(super) book: OrderBook,
    pub(super) exchange_sequence: i64,
    baseline: Arc<()>,
}

impl FuturesLiveBook {
    pub(super) fn new(book: OrderBook, exchange_sequence: i64) -> Self {
        Self {
            book,
            exchange_sequence,
            baseline: Arc::new(()),
        }
    }

    pub(super) fn live_sequence(&self) -> LiveBookSequence {
        LiveBookSequence::observe(&self.baseline)
    }
}
