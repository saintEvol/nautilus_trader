use nautilus_model::{
    enums::OmsType,
    identifiers::{AccountId, ClientId, Venue},
};

/// Effective native execution routing at strategy startup.
#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub struct ExecutionRoute {
    pub client_id: ClientId,
    pub account_id: AccountId,
    pub venue: Venue,
    pub oms_type: OmsType,
    pub venues: Vec<Venue>,
    /// Venues accepted by the native execution client for order dispatch.
    pub order_venues: Vec<Venue>,
    pub default: bool,
}
