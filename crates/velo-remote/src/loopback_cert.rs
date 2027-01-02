// SPDX-License-Identifier: LicenseRef-Velo-Proprietary
//! Ephemeral in-memory loopback PKI generated per run for offline TLS 1.3 tests only; never static or production key material.
use aws_lc_rs::{
    rand::SystemRandom,
    signature::{ECDSA_P256_SHA256_ASN1_SIGNING, EcdsaKeyPair, KeyPair},
};
use base64::{Engine, engine::general_purpose::STANDARD};
use rustls_pki_types::PrivatePkcs8KeyDer;
use std::{io, net::Ipv6Addr};

pub struct LoopbackPki {
    pub ca_cert_der: Vec<u8>,
    pub ca_cert_pem: String,
    pub server_cert_der: Vec<u8>,
    pub server_key_pkcs8_der: PrivatePkcs8KeyDer<'static>,
}

// Only the short, fixed X.509v3 structures needed by the loopback test fixture.
fn der(tag: u8, value: &[u8]) -> Vec<u8> {
    let n = u16::try_from(value.len()).expect("small test certificate");
    let [hi, lo] = n.to_be_bytes();
    let mut out = match n {
        0..128 => vec![tag, lo],
        128..256 => vec![tag, 0x81, lo],
        _ => vec![tag, 0x82, hi, lo],
    };
    out.extend(value);
    out
}
fn seq(parts: &[Vec<u8>]) -> Vec<u8> {
    der(0x30, &parts.concat())
}
fn name(cn: &[u8]) -> Vec<u8> {
    seq(&[der(0x31, &seq(&[der(6, &[85, 4, 3]), der(12, cn)]))])
}
fn extension(id: u8, critical: bool, value: &[u8]) -> Vec<u8> {
    let mut fields = vec![der(6, &[85, 29, id])];
    if critical {
        fields.push(der(1, &[0xff]));
    }
    fields.push(der(4, value));
    seq(&fields)
}
fn key_error(_: aws_lc_rs::error::Unspecified) -> io::Error {
    io::Error::other("Generating loopback certificate failed")
}

fn issue(key: &EcdsaKeyPair, issuer: &EcdsaKeyPair, ca: bool) -> io::Result<Vec<u8>> {
    let alg = seq(&[der(6, &[42, 134, 72, 206, 61, 4, 3, 2])]); // ecdsa-with-SHA256
    let root = name(b"Velo ephemeral root");
    let spki = seq(&[
        seq(&[
            der(6, &[42, 134, 72, 206, 61, 2, 1]),
            der(6, &[42, 134, 72, 206, 61, 3, 1, 7]),
        ]),
        der(3, &[&[0], key.public_key().as_ref()].concat()),
    ]);
    let extensions = if ca {
        seq(&[
            extension(19, true, &seq(&[der(1, &[0xff])])),
            extension(15, true, &der(3, &[2, 4])),
        ])
    } else {
        let san = seq(&[
            der(0x82, b"localhost"),
            der(0x87, &[127, 0, 0, 1]),
            der(0x87, &Ipv6Addr::LOCALHOST.octets()),
        ]);
        seq(&[
            extension(19, true, &seq(&[])),
            extension(15, true, &der(3, &[7, 128])),
            extension(37, false, &seq(&[der(6, &[43, 6, 1, 5, 5, 7, 3, 1])])),
            extension(17, false, &san),
        ])
    };
    let tbs = seq(&[
        der(0xa0, &der(2, &[2])),
        der(2, &[if ca { 1 } else { 2 }]),
        alg.clone(),
        root.clone(),
        seq(&[der(23, b"200101000000Z"), der(23, b"491231235959Z")]),
        if ca { root } else { name(b"localhost") },
        spki,
        der(0xa3, &extensions),
    ]);
    let sig = issuer.sign(&SystemRandom::new(), &tbs).map_err(key_error)?;
    Ok(seq(&[tbs, alg, der(3, &[&[0], sig.as_ref()].concat())]))
}
pub fn generate_loopback_cert_chain() -> io::Result<LoopbackPki> {
    let generate = || EcdsaKeyPair::generate(&ECDSA_P256_SHA256_ASN1_SIGNING).map_err(key_error);
    let (root, leaf) = (generate()?, generate()?);
    let ca_cert_der = issue(&root, &root, true)?;
    let pem = STANDARD.encode(&ca_cert_der);
    let mut ca_cert_pem = String::from("-----BEGIN CERTIFICATE-----\n");
    for line in pem.as_bytes().chunks(64) {
        ca_cert_pem.push_str(std::str::from_utf8(line).expect("base64 ASCII"));
        ca_cert_pem.push('\n');
    }
    ca_cert_pem.push_str("-----END CERTIFICATE-----\n");
    Ok(LoopbackPki {
        ca_cert_der,
        ca_cert_pem,
        server_cert_der: issue(&leaf, &root, false)?,
        server_key_pkcs8_der: leaf
            .to_pkcs8v1()
            .map_err(key_error)?
            .as_ref()
            .to_vec()
            .into(),
    })
}
