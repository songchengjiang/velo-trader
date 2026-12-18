//! Keep access to the thread-local actor registry synchronous. Neither the
//! actor handle nor a borrow of it can escape the callback.
use nautilus_common::actor::registry::try_get_actor_unchecked;
use nautilus_model::identifiers::StrategyId;
use ustr::Ustr;
use velo_command::protocol::CommandError;

use crate::{
    bridge::VeloStrategyBridge,
    manual_desk::{MANUAL_DESK_STRATEGY_ID, VeloManualDesk},
};

pub(super) fn strategy<T>(
    id: StrategyId,
    f: impl FnOnce(&mut VeloStrategyBridge) -> T,
) -> Option<T> {
    let mut bridge = try_get_actor_unchecked::<VeloStrategyBridge>(&id.inner())?;
    Some(f(&mut bridge))
}

pub(super) fn manual<T>(f: impl FnOnce(&mut VeloManualDesk) -> T) -> Option<T> {
    let mut desk = try_get_actor_unchecked::<VeloManualDesk>(&Ustr::from(MANUAL_DESK_STRATEGY_ID))?;
    Some(f(&mut desk))
}

pub(crate) fn with_manual_desk<T>(
    f: impl FnOnce(&mut VeloManualDesk) -> Result<T, CommandError>,
) -> Result<T, CommandError> {
    manual(f)
        .ok_or_else(|| CommandError::new("internal", "VeloManualDesk strategy is not registered"))?
}
