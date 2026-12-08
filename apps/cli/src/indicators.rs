use std::{
    fs,
    io::{self, Write},
    path::{Path, PathBuf},
};

use tempfile::NamedTempFile;
use velo_command::{
    indicator_registry::{available_modules, read_module, registry_directory, valid_name},
    strategy_workspace::workspace_subdirectory,
};

pub fn write_help(output: &mut impl Write) -> io::Result<()> {
    writeln!(
        output,
        "  indicator list                  List available TypeScript indicator modules"
    )?;
    writeln!(
        output,
        "  indicator register <name> <file>  Register or update an indicator module"
    )
}

pub fn execute_local(
    expression: &str,
    workdir: Option<&Path>,
    output: &mut impl Write,
) -> io::Result<bool> {
    let (verb, arguments) = split_head(expression);
    if verb != "indicator" {
        return Ok(false);
    }
    let (action, arguments) = split_head(arguments);
    match action {
        "" | "help" if arguments.is_empty() => write_help(output)?,
        "list" if arguments.is_empty() => {
            let modules = available_modules(workdir)?;
            if modules.is_empty() {
                writeln!(output, "No custom indicators available.")?;
            }
            for (name, _) in modules {
                writeln!(output, "@velo/indicators/{name}")?;
            }
        }
        "register" => {
            let (name, file) = split_head(arguments);
            if !valid_name(name) || file.is_empty() {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidInput,
                    "Usage: indicator register <lowercase-name> <file.ts>",
                ));
            }
            let file = file
                .strip_prefix('"')
                .and_then(|file| file.strip_suffix('"'))
                .or_else(|| {
                    file.strip_prefix('\'')
                        .and_then(|file| file.strip_suffix('\''))
                })
                .unwrap_or(file);
            let file = workdir.map_or_else(|| PathBuf::from(file), |root| root.join(file));
            let registry = match workdir {
                Some(root) => workspace_subdirectory(root, "indicators")?,
                None => registry_directory(),
            };
            let source = read_module(&file)?;
            fs::create_dir_all(&registry)?;
            let mut staged = NamedTempFile::new_in(&registry)?;
            staged.write_all(source.as_bytes())?;
            staged.as_file().sync_all()?;
            staged
                .persist(registry.join(format!("{name}.ts")))
                .map_err(|error| error.error)?;
            writeln!(output, "Registered @velo/indicators/{name}")?;
        }
        _ => {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "Usage: indicator list | indicator register <name> <file.ts>",
            ));
        }
    }
    Ok(true)
}

fn split_head(input: &str) -> (&str, &str) {
    let input = input.trim();
    input
        .split_once(char::is_whitespace)
        .map_or((input, ""), |(head, rest)| (head, rest.trim_start()))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn workspace_lists_discovered_indicators_and_registers_relative_sources() {
        let workspace = tempfile::tempdir().unwrap();
        let root = workspace.path().canonicalize().unwrap();
        let registry = root.join("indicators");
        fs::create_dir(&registry).unwrap();
        let source = "export default () => ({})";
        fs::write(registry.join("discovered.ts"), source).unwrap();
        fs::write(root.join("external source.ts"), source).unwrap();

        let mut output = Vec::new();
        execute_local(
            "indicator register copied \"external source.ts\"",
            Some(&root),
            &mut output,
        )
        .unwrap();
        assert_eq!(
            fs::read_to_string(registry.join("copied.ts")).unwrap(),
            source
        );

        output.clear();
        execute_local("indicator list", Some(&root), &mut output).unwrap();
        assert_eq!(
            String::from_utf8(output).unwrap(),
            "@velo/indicators/copied\n@velo/indicators/discovered\n"
        );
    }
}
