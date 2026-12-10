use std::collections::{HashMap, HashSet};

use nautilus_model::{
    identifiers::{ClientOrderId, InstrumentId, TradeId},
    reports::FillReport,
};
use rusqlite::Connection;

use super::{JournalError, OrderFact, OrderState, StrategyOrderOwner};

#[derive(Default)]
pub(super) struct Observations {
    intents: HashMap<String, Intent>,
    clients: HashMap<String, String>,
    venues: HashMap<String, String>,
    states: HashMap<String, OrderState>,
    trades: HashSet<(InstrumentId, TradeId)>,
    terminals: HashSet<String>,
    pub(super) unknown_native: HashSet<i64>,
}

struct Intent {
    instrument: Option<String>,
    venue: Option<String>,
    owner: Option<StrategyOrderOwner>,
    retired: bool,
    verified: bool,
}

impl Observations {
    pub(super) fn load(connection: &Connection, account: &str) -> Result<Self, JournalError> {
        let mut statement = connection.prepare(
            "SELECT i.cloid, i.client_order_id, r.instrument,
                    COALESCE(i.venue_order_id, i.legacy_venue_order_id)
             FROM order_intents i LEFT JOIN account_risk_reservations r USING (account, cloid)
             WHERE i.account = ?1 AND i.retired_at = 0",
        )?;
        let mut rows = statement.query([account])?;
        let mut observations = Self::default();
        while let Some(row) = rows.next()? {
            observations.track(row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?, None)?;
        }
        Ok(observations)
    }

    pub(super) fn track(
        &mut self,
        cloid: String,
        client: String,
        instrument: Option<String>,
        venue: Option<String>,
        owner: Option<StrategyOrderOwner>,
    ) -> Result<(), JournalError> {
        if let Some(venue) = &venue {
            if self.venues.contains_key(venue) {
                return Err(JournalError::Invalid("legacy order identity"));
            }
            self.venues.insert(venue.clone(), cloid.clone());
        }
        self.clients.insert(client, cloid.clone());
        self.intents.insert(
            cloid,
            Intent {
                instrument,
                venue,
                owner,
                retired: false,
                verified: false,
            },
        );
        Ok(())
    }

    fn client_cloid(&self, client: &str) -> Option<&str> {
        self.clients.get(client).map(String::as_str).or_else(|| {
            self.intents
                .get_key_value(&client.to_ascii_lowercase())
                .map(|(cloid, _)| cloid.as_str())
        })
    }

    pub(super) fn identify<'a>(
        &'a self,
        instrument: Option<&str>,
        client: Option<&str>,
        venue: Option<&str>,
    ) -> Result<Option<&'a str>, JournalError> {
        let by_client = client.and_then(|client| self.client_cloid(client));
        let by_venue = venue.and_then(|venue| self.venues.get(venue).map(String::as_str));
        if by_venue.is_some() && client.is_some() && by_client != by_venue {
            return Err(JournalError::Invalid("order identity"));
        }
        let cloid = by_client.or(by_venue);
        if let Some(intent) = cloid.and_then(|id| self.intents.get(id)) {
            if let (Some(stored), Some(received)) = (&intent.venue, venue)
                && stored != received
            {
                return Err(JournalError::Invalid("order identity"));
            }
            if let (Some(stored), Some(received)) = (&intent.instrument, instrument)
                && stored != received
            {
                return Err(JournalError::Invalid("order market"));
            }
        }
        Ok(cloid)
    }

    fn link(
        &mut self,
        instrument: Option<&str>,
        venue: &str,
        client: Option<&str>,
    ) -> Result<Option<String>, JournalError> {
        let Some(cloid) = self
            .identify(instrument, client, Some(venue))?
            .map(str::to_owned)
        else {
            return Ok(None);
        };
        let intent = self.intents.get_mut(&cloid).expect("identified intent");
        if intent.venue.is_none() {
            intent.venue = Some(venue.to_owned());
            self.venues.insert(venue.to_owned(), cloid.clone());
        }
        intent.verified = true;
        if intent.instrument.is_none() {
            intent.instrument = instrument.map(str::to_owned);
        }
        Ok(Some(cloid))
    }

    pub(super) fn owner(
        &self,
        instrument: &str,
        client: Option<&str>,
        venue: Option<&str>,
    ) -> Option<StrategyOrderOwner> {
        let cloid = self
            .identify(Some(instrument), client, venue)
            .ok()
            .flatten()?;
        self.intents.get(cloid)?.owner.clone()
    }

    pub(super) fn order(
        &mut self,
        fact: OrderFact,
        strict: bool,
    ) -> Result<(bool, Option<StrategyOrderOwner>), JournalError> {
        let cloid = match self.link(
            fact.instrument_id.as_deref(),
            &fact.venue_order_id,
            fact.client_order_id.as_deref(),
        ) {
            Ok(cloid) => cloid,
            Err(error) if strict => return Err(error),
            Err(_) => return Ok((false, None)),
        };
        let state = fact.advance_from(self.states.get(&fact.venue_order_id));
        let advanced = state.is_some();
        if let Some(state) = state {
            if state.status.is_closed()
                && let Some(cloid) = &cloid
                && !self.intents[cloid].retired
            {
                self.terminals.insert(cloid.clone());
            }
            self.states.insert(fact.venue_order_id, state);
        }
        let owner = cloid.and_then(|cloid| self.intents[&cloid].owner.clone());
        Ok((advanced, owner))
    }

    pub(super) fn fill(
        &mut self,
        report: &FillReport,
    ) -> Result<(bool, Option<StrategyOrderOwner>), JournalError> {
        let cloid = match self.link(
            Some(&report.instrument_id.to_string()),
            report.venue_order_id.as_str(),
            report.client_order_id.as_ref().map(ClientOrderId::as_str),
        ) {
            Ok(cloid) => cloid,
            Err(_) => return Ok((false, None)),
        };
        let inserted = self.trades.insert((report.instrument_id, report.trade_id));
        let owner = cloid.and_then(|cloid| self.intents[&cloid].owner.clone());
        Ok((inserted, owner))
    }

    pub(super) fn linked_cloids(&self) -> HashSet<String> {
        self.intents
            .iter()
            .filter_map(|(cloid, intent)| {
                (intent.verified && !intent.retired).then(|| cloid.clone())
            })
            .collect()
    }

    pub(super) fn venue_id(&self, cloid: &str) -> Option<String> {
        self.intents.get(cloid)?.venue.clone()
    }

    pub(super) fn mark_verified(&mut self, cloid: &str, verified: bool) {
        if let Some(intent) = self.intents.get_mut(cloid) {
            intent.verified = verified;
        }
    }

    pub(super) fn is_linked(&self, cloid: &str) -> bool {
        self.intents
            .get(cloid)
            .is_some_and(|intent| intent.venue.is_some())
    }

    pub(super) fn verified_terminal_cloids(&self) -> Vec<String> {
        self.terminals
            .iter()
            .filter(|&cloid| {
                self.intents[cloid]
                    .venue
                    .as_ref()
                    .and_then(|oid| self.states.get(oid))
                    .is_some_and(|state| state.venue_timestamp.is_some())
            })
            .cloned()
            .collect()
    }

    pub(super) fn terminal_candidates(&self) -> Vec<(String, String)> {
        self.terminals
            .iter()
            .filter_map(|cloid| Some((cloid.clone(), self.intents.get(cloid)?.venue.clone()?)))
            .collect()
    }

    pub(super) fn retired(&mut self, cloids: Vec<String>) {
        for cloid in cloids {
            self.terminals.remove(&cloid);
            if let Some(intent) = self.intents.get_mut(&cloid) {
                intent.retired = true;
            }
        }
    }
}
