use std::{env, fs, io};

const KEY_NAME: &str = "HYPERLIQUID_TESTNET_PK";
const ACCOUNT_NAME: &str = "HYPERLIQUID_ACCOUNT_ADDRESS";

pub struct TestnetCredentials {
    pub private_key: String,
    pub account_address: String,
}

pub fn load() -> io::Result<TestnetCredentials> {
    let private_key = environment_value(KEY_NAME)?;
    let account_address = environment_value(ACCOUNT_NAME)?;
    let file = if private_key.is_none() || account_address.is_none() {
        match fs::read_to_string(".env") {
            Ok(content) => content,
            Err(error) if error.kind() == io::ErrorKind::NotFound => String::new(),
            Err(error) => {
                return Err(io::Error::new(
                    error.kind(),
                    format!("Could not read .env: {error}"),
                ));
            }
        }
    } else {
        String::new()
    };

    Ok(TestnetCredentials {
        private_key: required_value(KEY_NAME, private_key, &file)?,
        account_address: required_value(ACCOUNT_NAME, account_address, &file)?,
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

fn required_value(name: &str, inherited: Option<String>, file: &str) -> io::Result<String> {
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
                format!("Set {name} in .env or in the process environment"),
            )
        })
}
