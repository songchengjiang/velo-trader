// SPDX-License-Identifier: LicenseRef-Velo-Proprietary
use std::{fs, path::Path};
use velo_cloud_gateway::{
    config::{GatewayConfig, SandboxRuntimeConfig, valid_tenant_id},
    runtime::SandboxLaunchSpec,
    secrets::PreparedSecretInjection,
};
use velo_command::protocol::Environment;

fn template(name: &str) -> String {
    fs::read_to_string(
        Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("../../deploy/cloud")
            .join(name),
    )
    .unwrap()
}
fn config() -> GatewayConfig {
    serde_json::from_str(&template("gateway-config.example.json")).unwrap()
}
fn require(name: &str, patterns: &[&str]) {
    let content = template(name);
    for pattern in patterns {
        assert!(content.contains(pattern), "{name} lacks {pattern}");
    }
}

#[test]
fn production_policies_and_container_contract() {
    let cfg = config();
    cfg.validate().unwrap();
    assert_eq!(cfg.idle_policy.paper_or_readonly_idle_ms, 1_800_000);
    assert_eq!(cfg.idle_policy.live_idle_ms, 7_200_000);
    assert_eq!(cfg.limits.default_max_sessions_per_env, 4);
    let SandboxRuntimeConfig::RootlessContainer(mut runtime) = cfg.runtime else {
        panic!()
    };
    let spec = SandboxLaunchSpec {
        tenant_id: "tenant-alpha",
        environment: Environment::Paper,
        live: false,
        injection: PreparedSecretInjection::default(),
    };
    let args = runtime.arguments(&spec).unwrap();
    let live = runtime
        .arguments(&SandboxLaunchSpec {
            tenant_id: "tenant-alpha",
            environment: Environment::Testnet,
            live: true,
            injection: PreparedSecretInjection::default(),
        })
        .unwrap();
    assert!(live.iter().any(|a| a == "--preserve-fds=1"));
    assert!(live.iter().any(|a| a == "--credentials-fd=3"));
    assert!(
        live.iter()
            .all(|a| !a.contains("_PK") && !a.contains("agent_secret"))
    );
    let shared = [
        "--userns=keep-id",
        "--read-only",
        "--cap-drop=ALL",
        "--security-opt=no-new-privileges",
        "--tmpfs",
        "/tmp:rw,noexec,nosuid,nodev,size=64m",
        "--memory=384m",
        "--memory-swap=384m",
        "--cpus=1.0",
        "--pids-limit=64",
    ];
    for value in shared.into_iter().chain([
        "--user",
        "10001:10001",
        "--network=ns:/run/netns/velo-tenant-alpha-paper",
        "/run/velo-tenants/tenant-alpha:/run/velo-runtime/velo-ipc-10001:rw,nosuid,nodev,noexec",
        "/var/lib/velo-tenants/tenant-alpha:/var/lib/velo:rw,nosuid,nodev,noexec",
        "XDG_RUNTIME_DIR=/run/velo-runtime",
        "VELO_DATA_DIR=/var/lib/velo",
    ]) {
        assert!(args.iter().any(|arg| arg == value), "missing {value}");
    }
    assert!(
        !args
            .iter()
            .any(|s| s.contains("VELO_IPC_NAMESPACE") || s == "--live")
    );
    runtime.container_uid = 0;
    assert!(runtime.arguments(&spec).is_err());
    runtime.container_uid = 10001;
    runtime.network_mode = "host".into();
    assert!(runtime.arguments(&spec).is_err());
    let service = "systemd/velo-tenant-velod@.service";
    require(service, &shared);
    require(
        service,
        &[
            "MemoryMax=384M",
            "MemorySwapMax=0",
            "CPUQuota=100%",
            "TasksMax=64",
            "OOMPolicy=kill",
            "/run/velo-tenants/",
            "/var/lib/velo-tenants/",
        ],
    );
    require(
        "systemd/velo-cloud-gateway.service",
        &["--validate-config", "UMask=0077", "Delegate=yes"],
    );
    require(
        "Containerfile.velod",
        &[
            "USER 10001:10001",
            "COPY --chmod=0555 velod",
            "ca-certificates",
            "ENTRYPOINT [\"/usr/local/bin/velod\"]",
        ],
    );
    require(
        "provision-tenant-volume.sh",
        &[
            "chmod 0700",
            "2G",
            "xfs_quota",
            "bhard=2g",
            "nodev,nosuid,noexec",
            "^[a-z0-9][a-z0-9_-]{2,47}$",
        ],
    );
    require(
        "prometheus/prometheus-scrape-and-alerts.yml",
        &[
            "scrape_configs:",
            "groups:",
            "velo_gateway_sandbox_unexpected_exits_total",
        ],
    );
    require(
        "nftables/velod-egress.nft",
        &[
            "policy drop;",
            "169.254.169.254",
            "169.254.0.0/16",
            "fd00:ec2::254",
            "10.0.0.0/8",
            "172.16.0.0/12",
            "192.168.0.0/16",
            "100.64.0.0/10",
            "fc00::/7",
            "fe80::/10",
            "api.hyperliquid.xyz",
            "api.hyperliquid-testnet.xyz",
            "ct state established,related accept",
        ],
    );
    let nft = template("nftables/velod-egress.nft");
    assert_eq!(
        nft.lines().filter(|line| line.contains(" accept")).count(),
        5
    );
    for net in ["mainnet", "testnet"] {
        for v in [4, 6] {
            assert!(nft.contains(&format!("@hyperliquid_{net}_v{v} tcp dport 443 accept")));
        }
    }
}

#[test]
fn templates_are_placeholders_only() {
    fn scan(dir: &Path) {
        for entry in fs::read_dir(dir).unwrap() {
            let path = entry.unwrap().path();
            if path.is_dir() {
                scan(&path);
                continue;
            }
            let s = fs::read_to_string(&path).unwrap();
            for marker in ["-----BEGIN", "velo_pat_", "arn:", "AKIA", "0x"] {
                assert!(!s.contains(marker), "unexpected credential in {path:?}");
            }
            for word in s.split(|c: char| !c.is_ascii_digit() && c != '.') {
                assert!(!(word.len() == 12 && word.bytes().all(|b| b.is_ascii_digit())));
                if let Ok(ip) = word.parse::<std::net::Ipv4Addr>()
                    && ip.is_private()
                {
                    assert!(
                        path.ends_with("velod-egress.nft")
                            && ["10.0.0.0", "172.16.0.0", "192.168.0.0"].contains(&word)
                    );
                }
            }
        }
    }
    scan(&Path::new(env!("CARGO_MANIFEST_DIR")).join("../../deploy/cloud"));
    require("validate-templates.sh", &["bash -n", "--validate-config"]);
    require("README.md", &["Rootless"]);
}

#[test]
fn reject_invalid_or_ambiguous_tenant_config() {
    for id in [
        "aa",
        "Aaa",
        "a../b",
        "..\\a",
        "_abc",
        "-abc",
        "a\tb",
        "a b",
        &"a".repeat(49),
    ] {
        assert!(!valid_tenant_id(id));
    }
    assert!(valid_tenant_id("0_a-b"));
    assert!(valid_tenant_id(&"a".repeat(48)));
    let original = config();
    let mut cfg = original.clone();
    cfg.tenants.push(cfg.tenants[0].clone());
    cfg.tenants[1].tenant_id = "other".into();
    assert!(cfg.validate().is_err());
    cfg.tenants[1].tenant_id = cfg.tenants[0].tenant_id.clone();
    cfg.tenants[1].token_sha256 = "a".repeat(64);
    assert!(cfg.validate().is_err());
    for hash in ["f".repeat(63), "A".repeat(64), "g".repeat(64)] {
        let mut cfg = original.clone();
        cfg.tenants[0].token_sha256 = hash;
        assert!(cfg.validate().is_err());
    }
    for env in [
        Environment::Paper,
        Environment::Backtest,
        Environment::Mainnet,
    ] {
        let mut cfg = original.clone();
        cfg.tenants[0].live_environments.push(env);
        assert!(cfg.validate().is_err());
    }
    let mut cfg = original.clone();
    cfg.tenants[0]
        .allowed_environments
        .push(Environment::Backtest);
    assert!(cfg.validate().is_err());
    for max in [0, 65] {
        let mut cfg = original.clone();
        cfg.tenants[0].max_sessions_per_env = Some(max);
        assert!(cfg.validate().is_err());
    }
    let mut raw = serde_json::to_value(original).unwrap();
    raw["tenants"][0]["token"] = serde_json::Value::Null;
    assert!(serde_json::from_value::<GatewayConfig>(raw).is_err());
}

#[cfg(unix)]
#[tokio::test]
async fn direct_socket_checks_owner_and_private_directory() {
    use std::os::unix::fs::PermissionsExt;
    use velo_cloud_gateway::runtime::BackendEndpoint;
    let root = tempfile::tempdir_in("/tmp").unwrap();
    let tenant = root.path().join("tenant-alpha");
    fs::create_dir(&tenant).unwrap();
    fs::set_permissions(&tenant, fs::Permissions::from_mode(0o700)).unwrap();
    let path = tenant.join("paper.sock");
    let listener = tokio::net::UnixListener::bind(&path).unwrap();
    let endpoint = BackendEndpoint::DirectUnix(path);
    let conn = endpoint.connect().await.unwrap();
    let (peer, _) = listener.accept().await.unwrap();
    assert_eq!(
        conn.peer_cred().unwrap().uid(),
        peer.peer_cred().unwrap().uid()
    );
    fs::set_permissions(&tenant, fs::Permissions::from_mode(0o755)).unwrap();
    assert!(endpoint.connect().await.is_err());
}
