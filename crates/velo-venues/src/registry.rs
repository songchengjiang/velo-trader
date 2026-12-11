//! Central registry mapping [`Venue`] identifiers to [`VenuePlugin`] implementations.

use std::{collections::BTreeMap, sync::Arc};

use nautilus_model::identifiers::Venue;

use crate::{
    error::{VenueError, VenueResult},
    hyperliquid::HyperliquidPlugin,
    plugin::VenuePlugin,
};

/// Registry of installed exchange plugins.
///
/// Adding a new exchange requires only registering one [`VenuePlugin`] inside
/// [`VenueRegistry::with_defaults`] with zero changes to the core runtime.
#[derive(Clone, Debug, Default)]
pub struct VenueRegistry {
    plugins: BTreeMap<Venue, Arc<dyn VenuePlugin>>,
}

impl VenueRegistry {
    /// Creates an empty registry.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Creates a registry populated with all built-in venue plugins.
    #[must_use]
    pub fn with_defaults() -> Self {
        let mut registry = Self::new();
        registry.register(Arc::new(HyperliquidPlugin::new()));
        registry
    }

    /// Registers or replaces a plugin for its [`Venue`].
    pub fn register(&mut self, plugin: Arc<dyn VenuePlugin>) {
        self.plugins.insert(plugin.venue(), plugin);
    }

    /// Looks up a registered plugin by [`Venue`].
    ///
    /// # Errors
    ///
    /// Returns [`VenueError::UnknownVenue`] if the venue is not registered.
    pub fn get(&self, venue: &Venue) -> VenueResult<Arc<dyn VenuePlugin>> {
        self.plugins
            .get(venue)
            .cloned()
            .ok_or(VenueError::UnknownVenue(*venue))
    }

    /// Resolves a venue by case-insensitive name (e.g. `"hyperliquid"` or `"HYPERLIQUID"`).
    ///
    /// # Errors
    ///
    /// Returns [`VenueError::UnknownVenue`] if no matching venue is registered.
    pub fn resolve_name(&self, name: &str) -> VenueResult<Arc<dyn VenuePlugin>> {
        let upper = name.trim().to_ascii_uppercase();
        let venue = Venue::new(upper.as_str());
        self.get(&venue)
    }

    /// Returns all registered venues in sorted order.
    #[must_use]
    pub fn venues(&self) -> Vec<Venue> {
        self.plugins.keys().copied().collect()
    }

    /// Returns the primary default registered venue (first registered plugin).
    ///
    /// # Panics
    ///
    /// Panics if the registry has no registered venues.
    #[must_use]
    pub fn default_venue(&self) -> Venue {
        *self
            .plugins
            .keys()
            .next()
            .expect("VenueRegistry must contain at least one registered venue")
    }
}
