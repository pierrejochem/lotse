//! The offsets stream of a listener's tenant under Kafka's name (ADR 0169).
//!
//! Stream names are unique across tenants, so the stream has the tenant in its name; on the tenant's Kafka listener,
//! and only there, it is `__consumer_offsets`. Kafka requests are served from a view in which it has that name, so
//! every handler finds it by it, answers with it, and checks roles and ACLs against it, and the internal name is
//! unknown.

use std::collections::BTreeMap;

use crate::access::Access;
use crate::client::StreamConfig;
use crate::offsets_topic::PREFIX;

/// What a tenant's Kafka requests are served from, in place of the node's streams and access.
#[derive(Debug, Clone)]
pub(crate) struct KafkaNames {
    pub(crate) streams: Vec<StreamConfig>,
    pub(crate) access: Access,
}

impl KafkaNames {
    /// One for each tenant that has an offsets stream; a tenant without is served from the node's own view.
    pub(crate) fn build(access: &Access, streams: &[StreamConfig]) -> BTreeMap<String, std::sync::Arc<KafkaNames>> {
        let mut all = BTreeMap::new();
        for id in &access.offsets {
            let Some((internal, tenant)) = access.resources.get(id) else { continue };
            let mut streams = streams.to_vec();
            for s in streams.iter_mut().filter(|s| s.name == *internal) {
                s.name = PREFIX.to_string();
            }
            let mut access = access.clone();
            access.kafka_names.clear();
            access.resources.insert(*id, (PREFIX.to_string(), tenant.clone()));
            all.insert(tenant.clone(), std::sync::Arc::new(KafkaNames { streams, access }));
        }
        all
    }
}
