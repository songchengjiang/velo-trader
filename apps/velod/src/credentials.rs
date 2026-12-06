use std::{env, fs, io};

use engine_dylib::hyperliquid::HyperliquidEnvironment;

pub struct Credentials {
    pub private_key: String,
    pub account_address: String,
}

fn credential_source(
    network: HyperliquidEnvironment,
) -> (&'static str, &'static str, &'static str) {
    match network {
        HyperliquidEnvironment::Mainnet => (
            ".env.mainnet",
            "HYPERLIQUID_PK",
            "HYPERLIQUID_MAINNET_ACCOUNT_ADDRESS",
        ),
        HyperliquidEnvironment::Testnet => (
            ".env",
            "HYPERLIQUID_TESTNET_PK",
            "HYPERLIQUID_ACCOUNT_ADDRESS",
        ),
    }
}

pub fn load(network: HyperliquidEnvironment) -> io::Result<Credentials> {
    let (path, key_name, account_name) = credential_source(network);
    let private_key = environment_value(key_name)?;
    let account_address = environment_value(account_name)?;
    let file = if private_key.is_none() || account_address.is_none() {
        match fs::read_to_string(path) {
            Ok(content) => content,
            Err(error) if error.kind() == io::ErrorKind::NotFound => String::new(),
            Err(error) => {
                return Err(io::Error::new(
                    error.kind(),
                    format!("Could not read {path}: {error}"),
                ));
            }
        }
    } else {
        String::new()
    };

    Ok(Credentials {
        private_key: required_value(key_name, private_key, path, &file)?,
        account_address: required_value(account_name, account_address, path, &file)?,
    })
}

fn environment_value(name: &str) -> io::Result<Option<String>> {
    match env::var(name) {
        Ok(value) => Ok(Some(value)),
        Err(env::VarError::NotPresent) => Ok(None),
        Err(env::VarError::NotUnicode(_)) => Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            format!("Invalid {name} in process environment"),
        )),
    }
}

fn required_value(
    name: &str,
    inherited: Option<String>,
    path: &str,
    file: &str,
) -> io::Result<String> {
    inherited
        .as_deref()
        .or_else(|| {
            file.trim_start_matches('\u{feff}')
                .lines()
                .rev()
                .filter_map(|line| line.split_once('='))
                .find_map(|(key, value)| (key.trim() == name).then_some(value))
        })
        .map(str::trim)
        .filter(|value| !value.is_empty())
        .map(str::to_owned)
        .ok_or_else(|| {
            io::Error::new(
                io::ErrorKind::InvalidInput,
                format!("Set {name} in {path} or in the process environment"),
            )
        })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn mainnet_credentials_require_mainnet_names() {
        let (mainnet_path, mainnet_key, mainnet_account) =
            credential_source(HyperliquidEnvironment::Mainnet);
        let (testnet_path, testnet_key, testnet_account) =
            credential_source(HyperliquidEnvironment::Testnet);
        assert_ne!(mainnet_path, testnet_path);
        let testnet_file = format!("{testnet_key}=test-key\n{testnet_account}=test-address\n");
        assert!(required_value(mainnet_key, None, mainnet_path, &testnet_file).is_err());
        assert!(required_value(mainnet_account, None, mainnet_path, &testnet_file).is_err());
        let mainnet_file = format!("{mainnet_key}=main-key\n{mainnet_account}=main-address\n");
        assert_eq!(
            required_value(
                mainnet_key,
                Some("override".into()),
                mainnet_path,
                &mainnet_file
            )
            .unwrap(),
            "override"
        );
        assert_eq!(
            required_value(mainnet_account, None, mainnet_path, &mainnet_file).unwrap(),
            "main-address"
        );
    }
}
