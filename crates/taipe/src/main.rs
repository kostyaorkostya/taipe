use std::ffi::OsString;
use std::io::{self, Write};
use std::net::{SocketAddr, ToSocketAddrs};
use std::path::{Path, PathBuf};
use std::process::ExitCode;
use std::rc::Rc;
use std::sync::Arc;

use taipe::args;
use taipe::config::Config;
use taipe::token::HexTopicId;
use taipe::{Invocation, TcpDial, execute};
use taipe_client::Credential;
use taipe_core::clock::{Clock, SystemClock};
use taipe_sys::{Enforced, Sandbox, Syscalls};
use taipe_wire::OsRandom;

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
    let parsed = match args::parse(program, &rest) {
        Ok(parsed) => parsed,
        Err(exit) if exit.status.is_ok() => {
            let _ = io::stdout().write_all(exit.output.as_bytes());
            return ExitCode::SUCCESS;
        }
        Err(exit) => {
            let _ = io::stderr().write_all(exit.output.as_bytes());
            return ExitCode::from(2);
        }
    };
    let mut invocation = Invocation {
        program: program.to_owned(),
        config: parsed
            .config
            .as_ref()
            .map(|config| config.display().to_string()),
        topic: parsed.topic,
    };
    let mut request = match parsed.command.request(SystemClock.wall(), &invocation) {
        Ok(request) => request,
        Err(usage) => {
            eprintln!("{usage}");
            return ExitCode::from(2);
        }
    };
    let (mut dial, topic) = match prepare(parsed.config) {
        Ok(prepared) => prepared,
        Err(message) => {
            eprintln!("{message}");
            return ExitCode::FAILURE;
        }
    };
    invocation.take_configured_topic(&mut request, topic);
    execute(
        request,
        &invocation,
        &mut dial,
        &mut io::stdout().lock(),
        &mut io::stderr(),
    )
}

/// Reads the configuration and the credential and resolves the server's
/// address, then narrows the process to connecting to that port: past
/// here it reads no file and resolves no name. Returns the dial and the
/// configuration's topic.
fn prepare(config: Option<PathBuf>) -> Result<(TcpDial, Option<HexTopicId>), String> {
    let path = match config {
        Some(path) => path,
        None => Config::default_path(|name| std::env::var_os(name))
            .map_err(|error| error.to_string())?,
    };
    let config = Config::load(&path).map_err(|error| error.to_string())?;
    let credential = Credential::load(&config.credential).map_err(|error| error.to_string())?;
    let addresses: Vec<_> = config
        .server
        .to_socket_addrs()
        .map_err(|error| format!("cannot resolve {}: {error}", config.server))?
        .collect();
    let Some(port) = addresses.first().map(SocketAddr::port) else {
        return Err(format!("{} resolves to no address", config.server));
    };
    let enforced = Sandbox::new()
        .connect(port)
        .allow(Syscalls::Ancillary)
        .apply()
        .map_err(|error| format!("cannot sandbox the CLI: {error}"))?;
    if enforced == Enforced::Not {
        eprintln!("warning: this kernel enforces no Landlock; only seccomp narrows the CLI");
    }
    let dial = TcpDial {
        server: config.server,
        addresses,
        credential,
        random: Arc::new(OsRandom),
        clock: Rc::new(SystemClock),
    };
    Ok((dial, config.topic))
}
