// SPDX-License-Identifier: LicenseRef-Velo-Proprietary
use crate::{
    config::{GatewayConfig, TenantStatus},
    metrics::{GatewayMetrics, Rejection},
    sandbox_manager::TenantSlot,
};
use sha2::{Digest, Sha256};
use std::sync::{Arc, atomic::AtomicU64};
use subtle::{ConditionallySelectable, ConstantTimeEq};
use tokio::sync::OwnedSemaphorePermit;
use velo_command::protocol::Environment;
use velo_remote::{REMOTE_HANDSHAKE_VERSION, RemoteHandshake, RemoteHandshakeErrorCode as Code};
use zeroize::Zeroize;

struct Tenant {
    digest: [u8; 32],
    id: String,
    status: TenantStatus,
    slots: Vec<Arc<TenantSlot>>,
}

pub struct TenantRegistry {
    tenants: Vec<Tenant>,
    metrics: Arc<GatewayMetrics>,
}

pub(crate) struct SessionPermit {
    pub slot: Arc<TenantSlot>,
    _permit: OwnedSemaphorePermit,
}
pub(crate) struct Denied {
    pub code: Code,
    pub message: Option<String>,
}

impl TenantRegistry {
    pub(crate) fn new(cfg: &GatewayConfig, metrics: Arc<GatewayMetrics>) -> Self {
        let tenants = cfg
            .tenants
            .iter()
            .map(|t| {
                let digest = std::array::from_fn(|i| {
                    u8::from_str_radix(&t.token_sha256[2 * i..2 * i + 2], 16)
                        .expect("validated digest")
                });
                let running = Arc::new(AtomicU64::new(0));
                let slots = t
                    .allowed_environments
                    .iter()
                    .map(|&env| {
                        Arc::new(TenantSlot::new(
                            t,
                            env,
                            cfg,
                            running.clone(),
                            metrics.clone(),
                        ))
                    })
                    .collect();
                Tenant {
                    id: t.tenant_id.clone(),
                    status: t.status,
                    digest,
                    slots,
                }
            })
            .collect();
        Self { tenants, metrics }
    }
    pub(crate) fn slots(&self) -> impl Iterator<Item = &Arc<TenantSlot>> {
        self.tenants.iter().flat_map(|t| t.slots.iter())
    }
    pub(crate) fn authenticate(
        &self,
        request: &mut RemoteHandshake,
    ) -> Result<SessionPermit, Denied> {
        let empty = request.token.trim().is_empty();
        let presented = Sha256::digest(request.token.as_bytes());
        request.token.zeroize();
        let deny = |code, reason| {
            self.metrics.reject(reason);
            Denied {
                code,
                message: None,
            }
        };
        if request.version != REMOTE_HANDSHAKE_VERSION {
            return Err(deny(
                Code::UnsupportedVersion,
                Rejection::UnsupportedVersion,
            ));
        }
        if request.environment == Environment::Backtest {
            return Err(deny(
                Code::ForbiddenEnvironment,
                Rejection::ForbiddenEnvironment,
            ));
        }
        if empty {
            return Err(deny(Code::Unauthorized, Rejection::Unauthorized));
        }
        let mut selected = u64::MAX;
        for (i, t) in self.tenants.iter().enumerate() {
            selected.conditional_assign(&(i as u64), presented.as_slice().ct_eq(&t.digest));
        }
        let t = self
            .tenants
            .get(selected as usize)
            .ok_or_else(|| deny(Code::Unauthorized, Rejection::Unauthorized))?;
        if request.tenant_id.as_ref().is_some_and(|id| id != &t.id) {
            return Err(deny(Code::TenantMismatch, Rejection::TenantMismatch));
        }
        if t.status != TenantStatus::Active {
            return Err(deny(Code::Unauthorized, Rejection::TenantDisabled));
        }
        let slot = t
            .slots
            .iter()
            .find(|s| s.env == request.environment)
            .ok_or_else(|| deny(Code::ForbiddenEnvironment, Rejection::ForbiddenEnvironment))?;
        let permit = slot.sessions.clone().try_acquire_owned().map_err(|_| {
            let mut err = deny(Code::TooManySessions, Rejection::TooManySessions);
            err.message = Some(format!(
                "Maximum concurrent sessions reached for this tenant environment (limit: {})",
                slot.limit
            ));
            err
        })?;
        Ok(SessionPermit {
            slot: slot.clone(),
            _permit: permit,
        })
    }
}
