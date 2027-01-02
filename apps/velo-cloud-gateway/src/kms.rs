// SPDX-License-Identifier: LicenseRef-Velo-Proprietary
//! Authenticated envelope storage. Only the provider ever sees the KEK.
use crate::{
    config::valid_tenant_id,
    secrets::SecretInjectionError::{self, EnvelopeTamperedOrMissing as Invalid},
};
use aws_lc_rs::{
    aead::{AES_256_GCM, Aad, LessSafeKey, Nonce, UnboundKey},
    rand::fill,
};
use base64::{Engine, engine::general_purpose::STANDARD};
use serde::{Deserialize, Serialize};
use std::fmt;
use velo_command::protocol::Environment;
use velo_remote::agent_wallet::{VerifiedKeyPair, verify_not_master_wallet};
use zeroize::{ZeroizeOnDrop, Zeroizing};

pub const ENVELOPE_VERSION: u32 = 1;
type Result<T> = std::result::Result<T, SecretInjectionError>;
pub type DataKey = Zeroizing<[u8; 32]>;

pub trait KmsKeyProvider: Send + Sync {
    fn wrap_dek(&self, id: &str, dek: &[u8; 32], aad: &[u8]) -> Result<Vec<u8>>;
    fn unwrap_dek(&self, id: &str, wrapped: &[u8], aad: &[u8]) -> Result<DataKey>;
}

#[derive(ZeroizeOnDrop)]
pub struct LocalKekProvider {
    id: String,
    key: DataKey,
}
impl LocalKekProvider {
    pub fn new(id: String, key: DataKey) -> Self {
        Self { id, key }
    }
}
impl fmt::Debug for LocalKekProvider {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("LocalKekProvider([redacted])")
    }
}

fn key(raw: &[u8]) -> Result<LessSafeKey> {
    Ok(LessSafeKey::new(
        UnboundKey::new(&AES_256_GCM, raw).map_err(|_| Invalid)?,
    ))
}
fn seal(raw: &[u8], aad: &[u8], buf: &mut Vec<u8>) -> Result<[u8; 12]> {
    let mut nonce = [0; 12];
    fill(&mut nonce).map_err(|_| Invalid)?;
    key(raw)?
        .seal_in_place_append_tag(Nonce::assume_unique_for_key(nonce), Aad::from(aad), buf)
        .map_err(|_| Invalid)?;
    Ok(nonce)
}
fn open<'a>(raw: &[u8], aad: &[u8], nonce: &[u8], buf: &'a mut [u8]) -> Result<&'a [u8]> {
    let nonce = Nonce::try_assume_unique_for_key(nonce).map_err(|_| Invalid)?;
    key(raw)?
        .open_in_place(nonce, Aad::from(aad), buf)
        .map(|s| &*s)
        .map_err(|_| Invalid)
}
impl KmsKeyProvider for LocalKekProvider {
    fn wrap_dek(&self, id: &str, dek: &[u8; 32], aad: &[u8]) -> Result<Vec<u8>> {
        if id != self.id {
            return Err(Invalid);
        }
        let mut buf = Zeroizing::new(Vec::with_capacity(48));
        buf.extend_from_slice(dek);
        let nonce = seal(&*self.key, aad, &mut buf)?;
        Ok([nonce.as_slice(), buf.as_slice()].concat())
    }
    fn unwrap_dek(&self, id: &str, wrapped: &[u8], aad: &[u8]) -> Result<DataKey> {
        if id != self.id || wrapped.len() != 60 {
            return Err(Invalid);
        }
        let (nonce, cipher) = wrapped.split_at(12);
        let mut buf = Zeroizing::new(cipher.to_vec());
        let mut dek = Zeroizing::new([0; 32]);
        dek.copy_from_slice(open(&*self.key, aad, nonce, &mut buf)?);
        Ok(dek)
    }
}

#[derive(Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct EncryptedCredentialEnvelope {
    pub schema_version: u32,
    pub kek_id: String,
    pub wrapped_dek_b64: String,
    pub nonce_b64: String,
    pub ciphertext_b64: String,
}
impl fmt::Debug for EncryptedCredentialEnvelope {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("EncryptedCredentialEnvelope([redacted])")
    }
}

#[derive(Serialize, Deserialize, ZeroizeOnDrop)]
#[serde(deny_unknown_fields)]
pub struct CredentialSecretPayload {
    pub agent_secret: String,
    pub account_address: String,
    pub vault_address: Option<String>,
}
impl fmt::Debug for CredentialSecretPayload {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("CredentialSecretPayload([redacted])")
    }
}
impl CredentialSecretPayload {
    fn validate(&mut self) -> Result<VerifiedKeyPair> {
        let pair = verify_not_master_wallet(
            &self.account_address,
            &mut self.agent_secret,
            self.vault_address.as_deref(),
        )?;
        if self.agent_secret.len() > 128 {
            return Err(Invalid);
        }
        Ok(pair)
    }
    pub(crate) fn encode(&self) -> Result<Zeroizing<Vec<u8>>> {
        let mut buf = Zeroizing::new(Vec::with_capacity(512));
        serde_json::to_writer(&mut *buf, self).map_err(|_| Invalid)?;
        if buf.len() >= 512 {
            return Err(Invalid);
        }
        Ok(buf)
    }
}

fn aad(layer: &str, version: u32, tenant: &str, env: Environment, id: &str) -> String {
    format!(
        "velo-kms-{layer}:v{version}:tenant={}:{tenant}:env={}:{env}:kek={}:{id}",
        tenant.len(),
        env.as_str().len(),
        id.len()
    )
}
pub fn format_dek_aad(version: u32, tenant: &str, env: Environment, id: &str) -> String {
    aad("dek", version, tenant, env, id)
}
pub fn format_payload_aad(version: u32, tenant: &str, env: Environment, id: &str) -> String {
    aad("payload", version, tenant, env, id)
}

fn context(tenant: &str, env: Environment, id: &str) -> Result<(String, String)> {
    if !valid_tenant_id(tenant)
        || !matches!(env, Environment::Testnet | Environment::Mainnet)
        || id.is_empty()
        || id.len() > 512
    {
        return Err(Invalid);
    }
    Ok((
        format_dek_aad(ENVELOPE_VERSION, tenant, env, id),
        format_payload_aad(ENVELOPE_VERSION, tenant, env, id),
    ))
}

pub fn seal_credential_envelope(
    kms: &dyn KmsKeyProvider,
    id: &str,
    tenant: &str,
    env: Environment,
    mut payload: CredentialSecretPayload,
) -> Result<EncryptedCredentialEnvelope> {
    payload.validate()?;
    let (dek_aad, payload_aad) = context(tenant, env, id)?;
    let mut buf = payload.encode()?;
    drop(payload);
    let mut dek = Zeroizing::new([0; 32]);
    fill(&mut *dek).map_err(|_| Invalid)?;
    let wrapped = kms.wrap_dek(id, &dek, dek_aad.as_bytes())?;
    let nonce = seal(&*dek, payload_aad.as_bytes(), &mut buf)?;
    drop(dek);
    Ok(EncryptedCredentialEnvelope {
        schema_version: ENVELOPE_VERSION,
        kek_id: id.into(),
        wrapped_dek_b64: STANDARD.encode(wrapped),
        nonce_b64: STANDARD.encode(nonce),
        ciphertext_b64: STANDARD.encode(buf.as_slice()),
    })
}
pub fn open_credential_envelope(
    kms: &dyn KmsKeyProvider,
    tenant: &str,
    env: Environment,
    envelope: &EncryptedCredentialEnvelope,
) -> Result<(CredentialSecretPayload, VerifiedKeyPair)> {
    let id = &envelope.kek_id;
    if envelope.schema_version != ENVELOPE_VERSION
        || envelope.wrapped_dek_b64.len() > 16384
        || envelope.ciphertext_b64.len() > 1024
        || envelope.nonce_b64.len() != 16
    {
        return Err(Invalid);
    }
    let (dek_aad, payload_aad) = context(tenant, env, id)?;
    let decode = |s: &str| STANDARD.decode(s).map_err(|_| Invalid);
    let wrapped = decode(&envelope.wrapped_dek_b64)?;
    let nonce = decode(&envelope.nonce_b64)?;
    let mut buf = Zeroizing::new(decode(&envelope.ciphertext_b64)?);
    let dek = kms.unwrap_dek(id, &wrapped, dek_aad.as_bytes())?;
    let plain = open(&*dek, payload_aad.as_bytes(), &nonce, &mut buf)?;
    drop(dek);
    let mut payload: CredentialSecretPayload =
        serde_json::from_slice(plain).map_err(|_| Invalid)?;
    drop(buf);
    let pair = payload.validate()?;
    Ok((payload, pair))
}
