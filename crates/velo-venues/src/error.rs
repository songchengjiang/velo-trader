//! Venue-agnostic error types returned by [`crate::VenuePlugin`] and [`crate::VenueExtension`].

use nautilus_hyperliquid::websocket::OrderDenial;
use nautilus_model::identifiers::Venue;
use thiserror::Error;

/// Result alias for venue plugin and extension operations.
pub type VenueResult<T> = Result<T, VenueError>;

/// Errors surfaced across multi-venue plugins and extensions.
#[derive(Debug, Error)]
pub enum VenueError {
    #[error("operation '{operation}' is not supported on venue {venue}")]
    UnsupportedOnVenue {
        venue: Venue,
        operation: &'static str,
    },

    #[error("unknown venue {0}")]
    UnknownVenue(Venue),

    #[error("{0}")]
    OrderNotSent(#[from] OrderDenial),

    #[error("{code}: {message}")]
    Rejected { code: &'static str, message: String },

    #[error("{code}: {message}")]
    OutcomeUnknown { code: &'static str, message: String },

    #[error("{code}: {message}")]
    InvalidInput { code: &'static str, message: String },

    #[error("venue {venue} execution client is not connected: {detail}")]
    NotConnected { venue: Venue, detail: String },

    #[error("invalid or missing credentials for {venue}: {message}")]
    Credentials { venue: Venue, message: String },

    #[error("venue {venue} transport error: {message}")]
    Transport { venue: Venue, message: String },

    #[error("venue {venue} snapshot invalid: {message}")]
    InvalidSnapshot { venue: Venue, message: String },

    #[error(transparent)]
    Internal(#[from] anyhow::Error),
}

impl VenueError {
    #[must_use]
    pub fn unsupported_on_venue(venue: Venue, operation: &'static str) -> Self {
        Self::UnsupportedOnVenue { venue, operation }
    }

    #[must_use]
    pub fn rejected(code: &'static str, message: impl Into<String>) -> Self {
        Self::Rejected {
            code,
            message: message.into(),
        }
    }

    #[must_use]
    pub fn outcome_unknown(code: &'static str, message: impl Into<String>) -> Self {
        Self::OutcomeUnknown {
            code,
            message: message.into(),
        }
    }

    #[must_use]
    pub fn invalid_input(code: &'static str, message: impl Into<String>) -> Self {
        Self::InvalidInput {
            code,
            message: message.into(),
        }
    }

    /// Returns a stable machine-readable error code for IPC/CLI reporting.
    #[must_use]
    pub const fn code(&self) -> &'static str {
        match self {
            Self::UnsupportedOnVenue { .. } => "unsupported_on_venue",
            Self::UnknownVenue(_) => "unknown_venue",
            Self::OrderNotSent(denial) => denial.code(),
            Self::Rejected { code, .. }
            | Self::OutcomeUnknown { code, .. }
            | Self::InvalidInput { code, .. } => code,
            Self::NotConnected { .. } => "execution_unavailable",
            Self::Credentials { .. } => "credentials_invalid",
            Self::Transport { .. } => "venue_transport_error",
            Self::InvalidSnapshot { .. } => "venue_snapshot_invalid",
            Self::Internal(_) => "venue_internal_error",
        }
    }
}
