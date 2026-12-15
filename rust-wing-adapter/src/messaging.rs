mod deliver;
mod types;

#[cfg(all(feature = "kafka", any(not(windows), test)))]
pub(crate) use deliver::process_external_message_payload_result;

pub use deliver::{
    deliver_external_message, external_message_from_json, process_external_message_payload,
};
pub use types::{
    ExternalMessage, ExternalMessageConsumerStats, ExternalMessageConsumerStatsSnapshot,
    ExternalMessagePayload, ExternalMessageTarget,
};
