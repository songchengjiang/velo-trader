// SPDX-License-Identifier: LicenseRef-Velo-Proprietary
//! Shared by the two private transport adapters. No network or storage access.
use serde::{Deserialize, Serialize};
use sha3::{Digest, Keccak256};
use std::{
    fmt,
    time::{SystemTime, UNIX_EPOCH},
};
use subtle::ConstantTimeEq;
use zeroize::{Zeroize, Zeroizing};

#[derive(Clone, Copy, Debug, Eq, PartialEq, thiserror::Error)]
pub enum AgentWalletError {
    #[error("Expected a valid signing key and account address")]
    Invalid,
    #[error(
        "Master wallet private key is forbidden (derived signer matches account_address or vault_address). Never supply a key with withdrawal authority; create a trade-only Hyperliquid Agent Wallet at https://app.hyperliquid.xyz/API and provide account_address + agent_secret."
    )]
    MasterWalletForbidden,
    #[error(
        "Agent is not authorized for this account. Check the account address and agent approval."
    )]
    Unauthorized,
    #[error("Agent authorization has expired. Renew it before reconnecting.")]
    Expired,
    #[error("Cannot verify agent authorization")]
    Unavailable,
}
impl AgentWalletError {
    pub fn code(self) -> &'static str {
        match self {
            Self::Invalid => "credentials_invalid",
            Self::MasterWalletForbidden => "master_wallet_forbidden",
            Self::Unauthorized => "agent_wallet_unauthorized",
            Self::Expired => "agent_wallet_expired",
            Self::Unavailable => "daemon_unavailable",
        }
    }
}

#[derive(Clone, Copy, Debug, Eq)]
pub struct EvmAddress([u8; 20]);
impl PartialEq for EvmAddress {
    fn eq(&self, other: &Self) -> bool {
        self.0.ct_eq(&other.0).into()
    }
}
impl fmt::Display for EvmAddress {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "0x{}", hex::encode(self.0))
    }
}
pub fn parse_evm_address(s: &str) -> Result<EvmAddress, AgentWalletError> {
    let s = s
        .strip_prefix("0x")
        .or_else(|| s.strip_prefix("0X"))
        .ok_or(AgentWalletError::Invalid)?;
    let mut addr = [0; 20];
    hex::decode_to_slice(s, &mut addr).map_err(|_| AgentWalletError::Invalid)?;
    Ok(EvmAddress(addr))
}
pub fn derive_evm_signer_address(secret: &str) -> Result<EvmAddress, AgentWalletError> {
    let secret = secret.trim();
    let secret = secret
        .strip_prefix("0x")
        .or_else(|| secret.strip_prefix("0X"))
        .unwrap_or(secret);
    let point = {
        let mut bytes = Zeroizing::new([0; 32]);
        hex::decode_to_slice(secret, &mut *bytes).map_err(|_| AgentWalletError::Invalid)?;
        let key = k256::ecdsa::SigningKey::from_bytes((&*bytes).into())
            .map_err(|_| AgentWalletError::Invalid)?;
        key.verifying_key().to_encoded_point(false)
    };
    let digest = Keccak256::digest(&point.as_bytes()[1..]);
    Ok(EvmAddress(digest[12..].try_into().expect("20 bytes")))
}

#[derive(Clone, Copy, Debug)]
pub struct VerifiedKeyPair {
    pub account_address: EvmAddress,
    pub signer_address: EvmAddress,
    pub vault_address: Option<EvmAddress>,
}

pub fn verify_not_master_wallet(
    account: &str,
    secret: &mut String,
    vault: Option<&str>,
) -> Result<VerifiedKeyPair, AgentWalletError> {
    let result = (|| {
        let signer_address = derive_evm_signer_address(secret)?;
        let account_address = parse_evm_address(account)?;
        if signer_address == account_address {
            return Err(AgentWalletError::MasterWalletForbidden);
        }
        let vault_address = vault.map(parse_evm_address).transpose()?;
        if vault_address == Some(signer_address) {
            return Err(AgentWalletError::MasterWalletForbidden);
        }
        Ok(VerifiedKeyPair {
            account_address,
            signer_address,
            vault_address,
        })
    })();
    if result.is_err() {
        secret.zeroize();
    }
    result
}

#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct ExtraAgentRecord {
    #[serde(default)]
    pub name: String,
    pub address: String,
    #[serde(default)]
    pub valid_until: Option<u64>,
}
#[derive(Debug)]
pub struct VerifiedAgentAuthorization {
    pub account_address: EvmAddress,
    pub signer_address: EvmAddress,
    pub agent_name: String,
    pub valid_until_ms: Option<u64>,
}

pub fn authorize_at(
    pair: VerifiedKeyPair,
    records: Vec<ExtraAgentRecord>,
    now_ms: u64,
) -> Result<VerifiedAgentAuthorization, AgentWalletError> {
    let mut reason = AgentWalletError::Unauthorized;
    for record in records {
        if parse_evm_address(&record.address) != Ok(pair.signer_address) {
            continue;
        }
        if record.valid_until.is_some_and(|ts| ts <= now_ms) {
            reason = AgentWalletError::Expired;
            continue;
        }
        return Ok(VerifiedAgentAuthorization {
            account_address: pair.account_address,
            signer_address: pair.signer_address,
            agent_name: record.name,
            valid_until_ms: record.valid_until,
        });
    }
    Err(reason)
}

pub trait ExtraAgentsVerifier: Send + Sync {
    fn extra_agents(
        &self,
        account: EvmAddress,
    ) -> impl Future<Output = Result<Vec<ExtraAgentRecord>, AgentWalletError>> + Send;
    fn verify(
        &self,
        pair: VerifiedKeyPair,
    ) -> impl Future<Output = Result<VerifiedAgentAuthorization, AgentWalletError>> + Send {
        async move {
            let records = self.extra_agents(pair.account_address).await?;
            let now = SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .map_err(|_| AgentWalletError::Unavailable)?;
            authorize_at(pair, records, now.as_millis() as u64)
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    pub(super) fn key() -> Zeroizing<String> {
        loop {
            let mut bytes = Zeroizing::new([0; 32]);
            aws_lc_rs::rand::fill(&mut *bytes).unwrap();
            if k256::ecdsa::SigningKey::from_bytes((&*bytes).into()).is_ok() {
                return Zeroizing::new(hex::encode(*bytes));
            }
        }
    }
    #[test]
    fn malformed_scalars_and_master_or_vault_rejected_and_scrubbed() {
        for bad in [
            "0".repeat(64),
            "f".repeat(64),
            "a".repeat(63),
            "z".repeat(64),
        ] {
            assert!(derive_evm_signer_address(&bad).is_err())
        }
        let a = key();
        let signer = derive_evm_signer_address(&a)
            .unwrap()
            .to_string()
            .to_uppercase();
        let other = derive_evm_signer_address(&key()).unwrap().to_string();
        for (account, vault) in [(&signer, None), (&other, Some(signer.as_str()))] {
            let mut s = a.clone();
            assert_eq!(
                verify_not_master_wallet(account, &mut s, vault).unwrap_err(),
                AgentWalletError::MasterWalletForbidden
            );
            assert!(s.is_empty());
        }
    }
    #[test]
    fn expiry_boundary_and_duplicate_records() {
        let mut s = key();
        let other = derive_evm_signer_address(&key()).unwrap().to_string();
        let pair = verify_not_master_wallet(&other, &mut s, None).unwrap();
        let record = |valid_until| ExtraAgentRecord {
            name: String::new(),
            address: pair.signer_address.to_string().to_uppercase(),
            valid_until,
        };
        let mut unrelated = record(None);
        unrelated.address = other;
        for records in [vec![], vec![unrelated]] {
            assert_eq!(
                authorize_at(pair, records, 5).unwrap_err(),
                AgentWalletError::Unauthorized
            );
        }
        let mut expired = vec![record(Some(0)), record(Some(5))];
        assert_eq!(
            authorize_at(pair, expired.clone(), 5).unwrap_err(),
            AgentWalletError::Expired
        );
        expired.push(record(Some(6)));
        assert!(authorize_at(pair, expired, 5).is_ok());
        assert!(authorize_at(pair, vec![record(None)], 5).is_ok());
    }
}
