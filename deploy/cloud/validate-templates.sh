#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/../.."
bash -n deploy/cloud/provision-tenant-volume.sh
cargo test --locked --offline -p velo-cloud-gateway --test deploy_templates
cargo run --locked --offline -p velo-cloud-gateway -- --config deploy/cloud/gateway-config.example.json --validate-config
