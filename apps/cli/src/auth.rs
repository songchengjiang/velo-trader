// SPDX-License-Identifier: LicenseRef-Velo-Proprietary
//! Local routing profiles and cloud credentials. Never print a raw credential.
use crate::response::{CliResult, Failure, Output};
use clap::{Args, Parser, Subcommand};
use serde_json::{Value, json};
use std::{
    io::{self, BufRead},
    path::PathBuf,
    process::ExitCode,
};
use velo_remote::{
    SecretToken, device_auth,
    profile::{
        CredentialsFile, DEFAULT_CLOUD_AUTH_ENDPOINT, DEFAULT_CLOUD_PROFILE,
        DEFAULT_CLOUD_RPC_ENDPOINT, ProfileDefinition, ProfileStore, check_name, env_token, now_ms,
    },
    redact_token,
};

#[derive(Parser)]
#[command(name = "velo")]
struct Management {
    #[command(subcommand)]
    command: Action,
}
#[derive(Subcommand)]
enum Action {
    /// Manage cloud credentials.
    Auth {
        #[arg(long, global = true, value_name = "NAME")]
        profile: Option<String>,
        #[command(subcommand)]
        action: Auth,
    },
    /// Inspect and select a routing profile.
    Profile {
        #[command(subcommand)]
        action: Profile,
    },
}
#[derive(Subcommand)]
enum Auth {
    /// Verify a trade-only agent. Read the private key only from stdin.
    CheckAgent {
        #[arg(long)]
        account_address: String,
        #[arg(long)]
        vault_address: Option<String>,
        #[arg(long, conflicts_with = "offline")]
        info_url: Option<String>,
        #[arg(long)]
        offline: bool,
    },
    /// Save a cloud token or authorize this device.
    Login(Login),
    /// Show the local credential source and expiry.
    Status,
    /// Forget stored credentials without removing profiles.
    Logout {
        #[arg(long)]
        all: bool,
    },
}
#[derive(Args)]
struct Login {
    #[arg(long, value_name = "TLS_URL")]
    endpoint: Option<String>,
    #[arg(long, value_name = "HTTPS_URL")]
    auth_endpoint: Option<String>,
    #[arg(long, value_name = "ID")]
    tenant_id: Option<String>,
    #[arg(long, value_name = "PATH")]
    ca_cert: Option<PathBuf>,
    /// Read one token from standard input.
    #[arg(long, conflicts_with = "device")]
    token_stdin: bool,
    /// Force device authorization even if an environment token exists.
    #[arg(long)]
    device: bool,
    #[arg(long)]
    no_activate: bool,
}
#[derive(Subcommand)]
enum Profile {
    /// List available profiles.
    Ls,
    /// Change the active profile.
    Use { name: String },
    /// Show the named or active profile.
    Show { name: Option<String> },
}

fn describe(
    store: &ProfileStore,
    file: &CredentialsFile,
    name: &str,
    allow_env: bool,
) -> CliResult<Value> {
    let mut data = json!({"profile":name,"active_profile":store.config.active_profile,
        "active":name==store.config.active_profile,"mode":"local","endpoint":null,"tenant_id":null,
        "authenticated":false,"credential_source":"none","token_preview":null,"expires_at_ms":null});
    if let ProfileDefinition::Remote {
        endpoint,
        tenant_id,
        ..
    } = store.get(name)?
    {
        data["mode"] = json!("remote");
        data["endpoint"] = json!(endpoint);
        data["tenant_id"] = json!(tenant_id);
        if allow_env && let Some(token) = env_token() {
            token.validate()?;
            data["authenticated"] = true.into();
            data["credential_source"] = json!("env");
            data["token_preview"] = json!(redact_token(&token.0));
        } else if let Some(saved) = file.credentials.get(name) {
            data["authenticated"] = json!(
                saved.expires_at_ms.is_none_or(|t| t > now_ms())
                    && saved.endpoint.as_ref() == Some(endpoint)
                    && &saved.tenant_id == tenant_id
            );
            data["credential_source"] = json!("credentials_file");
            data["token_preview"] = json!(redact_token(&saved.token));
            data["expires_at_ms"] = json!(saved.expires_at_ms);
        }
    }
    Ok(data)
}
async fn login(name: &str, args: Login) -> CliResult<Value> {
    check_name(name)?;
    if name == velo_remote::profile::DEFAULT_LOCAL_PROFILE {
        return Err(Failure::usage("invalid_input", "local-dev is reserved"));
    }
    if let Some(endpoint) = args.endpoint.as_deref() {
        endpoint.parse::<velo_remote::RemoteEndpoint>()?;
    }
    let previous = ProfileStore::open(false)?.config.profiles.remove(name);
    let (rpc, auth, tenant, ca) = match previous {
        Some(ProfileDefinition::Remote {
            endpoint,
            auth_endpoint,
            tenant_id,
            ca_cert_path,
            ..
        }) => (Some(endpoint), auth_endpoint, tenant_id, ca_cert_path),
        _ => (None, None, None, None),
    };
    let auth = args
        .auth_endpoint
        .or(auth)
        .unwrap_or_else(|| DEFAULT_CLOUD_AUTH_ENDPOINT.into());
    device_auth::validate_endpoint(&auth)?;
    let ca = args.ca_cert.or(ca).map(std::path::absolute).transpose()?;
    let supplied = if args.token_stdin {
        let mut line = SecretToken(String::new());
        io::stdin()
            .lock()
            .read_line(&mut line.0)
            .map_err(|_| Failure::usage("invalid_input", "Cannot read token from stdin"))?;
        Some(SecretToken(line.0.trim().to_owned()))
    } else if args.device {
        None
    } else {
        env_token()
    };
    let grant = match supplied {
        Some(access_token) => device_auth::Grant {
            access_token,
            expires_in: None,
            tenant_id: None,
            rpc_endpoint: None,
        },
        None => {
            device_auth::authorize(&auth, ca.as_deref(), |uri, code| {
                eprintln!("Open {uri} and enter code {code}");
            })
            .await?
        }
    };
    let expires = grant
        .expires_in
        .map(|secs| now_ms().saturating_add(secs.saturating_mul(1000)));
    let endpoint = args
        .endpoint
        .or(grant.rpc_endpoint)
        .or(rpc)
        .or_else(|| {
            std::env::var("VELO_CLOUD_ENDPOINT")
                .ok()
                .filter(|s| !s.is_empty())
        })
        .unwrap_or_else(|| DEFAULT_CLOUD_RPC_ENDPOINT.into());
    let tenant_id = args.tenant_id.or(grant.tenant_id).or(tenant);
    if tenant_id
        .as_deref()
        .is_some_and(|s| s.is_empty() || s.chars().any(char::is_control))
    {
        return Err(Failure::usage("invalid_input", "Invalid tenant ID"));
    }
    let profile = ProfileDefinition::Remote {
        endpoint,
        auth_endpoint: Some(auth),
        tenant_id,
        token_ref: Some(name.into()),
        ca_cert_path: ca,
    };
    let mut store = ProfileStore::open(true)?;
    store.login(
        name,
        profile,
        grant.access_token,
        expires,
        !args.no_activate,
    )?;
    describe(&store, &store.credentials()?, name, false)
}
fn print_profile(data: &Value) {
    let get = |key: &str| data[key].as_str().unwrap_or("-");
    println!(
        "{} {}  {}  {}  tenant={}  authenticated={}  source={}  token={}  expires_at_ms={}",
        if data["active"] == true { "*" } else { " " },
        get("profile"),
        get("mode"),
        get("endpoint"),
        get("tenant_id"),
        data["authenticated"],
        get("credential_source"),
        get("token_preview"),
        data["expires_at_ms"]
    );
}
pub async fn run(
    tokens: &[String],
    global: Option<String>,
    out: &mut Output,
) -> CliResult<ExitCode> {
    let parsed = match Management::try_parse_from(
        std::iter::once("velo").chain(tokens.iter().map(String::as_str)),
    ) {
        Ok(parsed) => parsed,
        Err(err) if !err.use_stderr() => {
            err.print()?;
            return Ok(ExitCode::SUCCESS);
        }
        // clap diagnostics can contain rejected argument values.
        Err(_) => {
            return Err(Failure::usage(
                "invalid_input",
                "Invalid management arguments. Use --help. Pass tokens only via --token-stdin or VELO_CLOUD_TOKEN.",
            ));
        }
    };
    let data = match parsed.command {
        Action::Auth { profile, action } => {
            let profile = profile.or(global);
            match action {
                Auth::CheckAgent {
                    account_address,
                    vault_address,
                    info_url,
                    offline,
                } => {
                    use std::io::Read;
                    use velo_command::protocol::{CommandError, Environment};
                    use velo_remote::agent_wallet::{
                        ExtraAgentsVerifier, HyperliquidInfoExtraAgentsVerifier,
                        verify_not_master_wallet,
                    };
                    let pair = {
                        let mut secret = SecretToken(String::with_capacity(128));
                        io::stdin()
                            .lock()
                            .take(128)
                            .read_line(&mut secret.0)
                            .map_err(|_| {
                                Failure::usage("credentials_invalid", "Cannot read agent key")
                            })?;
                        if secret.0.len() == 128 {
                            return Err(Failure::usage("credentials_invalid", "Invalid agent key"));
                        }
                        verify_not_master_wallet(
                            &account_address,
                            &mut secret.0,
                            vault_address.as_deref(),
                        )
                        .map_err(CommandError::from)?
                    };
                    if !offline {
                        let environment = out.environment.unwrap_or(Environment::Mainnet);
                        HyperliquidInfoExtraAgentsVerifier {
                            environment,
                            info_url: info_url.as_deref(),
                        }
                        .verify(pair)
                        .await
                        .map_err(CommandError::from)?;
                    }
                    json!({"account_address":pair.account_address.to_string(),"signer_address":pair.signer_address.to_string(),"vault_address":pair.vault_address.map(|a|a.to_string()),"authorization":if offline{"not_checked"}else{"verified"}})
                }
                Auth::Login(args) => {
                    login(profile.as_deref().unwrap_or(DEFAULT_CLOUD_PROFILE), args).await?
                }
                Auth::Status => {
                    let store = ProfileStore::open(false)?;
                    describe(
                        &store,
                        &store.credentials()?,
                        profile.as_ref().unwrap_or(&store.config.active_profile),
                        true,
                    )?
                }
                Auth::Logout { all } => {
                    if all && profile.is_some() {
                        return Err(Failure::usage(
                            "invalid_input",
                            "Choose either --all or --profile",
                        ));
                    }
                    let store = ProfileStore::open(true)?;
                    let name = profile.as_ref().unwrap_or(&store.config.active_profile);
                    let removed = store.logout((!all).then_some(name.as_str()))?;
                    if env_token().is_some() {
                        out.warnings.push("VELO_CLOUD_TOKEN is set in the current environment and will still be used until unset".into())
                    }
                    json!({"profile":(!all).then_some(name),"all":all,"removed":removed})
                }
            }
        }
        Action::Profile { action } => {
            let mut store = ProfileStore::open(matches!(action, Profile::Use { .. }))?;
            let file = store.credentials()?;
            match action {
                Profile::Ls => {
                    let profiles = store
                        .config
                        .profiles
                        .keys()
                        .map(|name| describe(&store, &file, name, true))
                        .collect::<CliResult<Vec<_>>>()?;
                    json!({"active_profile":store.config.active_profile,"profiles":profiles})
                }
                Profile::Use { name } => {
                    store.activate(&name)?;
                    describe(&store, &file, &name, true)?
                }
                Profile::Show { name } => describe(
                    &store,
                    &file,
                    name.or(global)
                        .as_ref()
                        .unwrap_or(&store.config.active_profile),
                    true,
                )?,
            }
        }
    };
    if out.json {
        out.success(data)?
    } else {
        for warning in &out.warnings {
            eprintln!("{warning}");
        }
        if let Some(status) = data["authorization"].as_str() {
            println!(
                "Agent {} for {} (authorization {status})",
                data["signer_address"], data["account_address"]
            );
        } else if let Some(list) = data["profiles"].as_array() {
            for profile in list {
                print_profile(profile)
            }
        } else if let Some(removed) = data.get("removed") {
            println!("Stored credentials removed = {removed}")
        } else {
            print_profile(&data)
        }
    }
    Ok(ExitCode::SUCCESS)
}
