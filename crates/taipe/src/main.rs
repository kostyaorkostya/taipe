use std::ffi::OsString;
use std::io::{self, Write};
use std::net::ToSocketAddrs;
use std::path::Path;
use std::process::ExitCode;

use taipe::args::{self, Args};
use taipe::config::{self, Config};
use taipe::{TcpDial, execute};
use taipe_client::Credential;
use taipe_sys::{Sandbox, Syscalls};

#[global_allocator]
static GLOBAL: mimalloc::MiMalloc = mimalloc::MiMalloc;

fn main() -> ExitCode {
    let Ok(words) = std::env::args_os()
        .map(OsString::into_string)
        .collect::<Result<Vec<String>, _>>()
    else {
        eprintln!("an argument is not UTF-8");
        return ExitCode::from(2);
    };
    let program = words
        .first()
        .and_then(|program| Path::new(program).file_name())
        .and_then(|name| name.to_str())
        .unwrap_or("taipe");
    let rest: Vec<&str> = words.iter().skip(1).map(String::as_str).collect();
    let args = match args::parse(program, &rest) {
        Ok(args) => args,
        Err((text, true)) => {
            let _ = io::stdout().write_all(text.as_bytes());
            return ExitCode::SUCCESS;
        }
        Err((text, false)) => {
            let _ = io::stderr().write_all(text.as_bytes());
            return ExitCode::from(2);
        }
    };
    let mut dial = match prepare(&args) {
        Ok(dial) => dial,
        Err(message) => {
            eprintln!("{message}");
            return ExitCode::FAILURE;
        }
    };
    let now = jiff::Timestamp::now();
    execute(
        args.command,
        program,
        &rest,
        now,
        &mut dial,
        &mut io::stdout().lock(),
        &mut io::stderr(),
    )
}

/// Reads the configuration and the credential and resolves the server's
/// address, then narrows the process to connecting to that port: past
/// here it reads no file and resolves no name.
fn prepare(args: &Args) -> Result<TcpDial, String> {
    let path = match &args.config {
        Some(path) => path.clone(),
        None => config::default_path(|name| std::env::var_os(name))
            .ok_or_else(|| config::ConfigError::NoPath.to_string())?,
    };
    let config = Config::load(&path).map_err(|error| error.to_string())?;
    let credential = Credential::load(&config.credential).map_err(|error| error.to_string())?;
    let addresses: Vec<_> = config
        .server
        .to_socket_addrs()
        .map_err(|error| format!("cannot resolve {}: {error}", config.server))?
        .collect();
    let Some(port) = addresses.first().map(std::net::SocketAddr::port) else {
        return Err(format!("{} resolves to no address", config.server));
    };
    Sandbox::new()
        .connect(port)
        .allow(Syscalls::Connect)
        .apply()
        .map_err(|error| format!("cannot sandbox the CLI: {error}"))?;
    Ok(TcpDial {
        server: config.server,
        addresses,
        credential,
    })
}
