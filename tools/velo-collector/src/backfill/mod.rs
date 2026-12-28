//! Providers own retrieval. Only Publisher can revise indexes.
pub mod funding;
use crate::{index::ShardSource, storage::publish::Publisher};
use anyhow::Result;
use std::collections::BTreeSet;
use tokio::sync::watch;

pub struct BackfillRequest<'a> {
    pub coin: &'a str,
    pub sz_decimals: u8,
    pub hours: BTreeSet<u64>,
}
#[derive(Default, Debug, serde::Serialize)]
pub struct BackfillOutcome {
    pub scanned_windows: usize,
    pub skipped_existing: usize,
    pub backfilled_shards: usize,
    pub unavailable_windows: usize,
    pub revised_days: usize,
    #[serde(skip)]
    pub unavailable: BTreeSet<u64>,
    #[serde(skip)]
    pub days: BTreeSet<String>,
}
pub trait BackfillProvider {
    fn provider_id(&self) -> &'static str;
    fn supported_stream(&self) -> ShardSource;
    fn execute(
        &self,
        req: BackfillRequest<'_>,
        publisher: &Publisher,
        shutdown: &mut watch::Receiver<bool>,
    ) -> impl Future<Output = Result<BackfillOutcome>> + Send;
}
