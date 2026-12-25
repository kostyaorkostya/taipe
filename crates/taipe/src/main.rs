use std::ffi::OsString;
use std::io::{self, Write};
use std::path::{Path, PathBuf};
use std::process::ExitCode;
use std::rc::Rc;
use std::sync::Arc;

use taipe::args::{self, Command};
use taipe::config::Config;
use taipe::skill::Skill;
use taipe::token::HexTopicId;
use taipe::{Invocation, TcpDial, UnixDial, execute, narrowing, narrowing_warning};
use taipe_client::{Credential, Reach, ServerAddress};
use taipe_core::clock::{Clock, SystemClock};
use taipe_wire::OsRandom;

#[global_allocator]
static GLOBAL: mimalloc::MiMalloc = mimalloc::MiMalloc;

fn main() -> ExitCode {
    let mut words = std::env::args_os();
    let program = words.next();
    let program = program
        .as_deref()
        .and_then(|program| Path::new(program).file_name())
        .map_or("taipe".into(), |name| name.to_string_lossy());
    let Ok(rest) = words
        .map(OsString::into_string)
        .collect::<Result<Vec<String>, _>>()
    else {
        eprintln!("an argument is not UTF-8");
        return ExitCode::from(2);
    };
    let rest: Vec<&str> = rest.iter().map(String::as_str).collect();
    let parsed = match args::parse(&program, &rest) {
        Ok(parsed) => parsed,
        Err(exit) if exit.status.is_ok() => return printed(&exit.output),
        Err(exit) => {
            let _ = io::stderr().write_all(exit.output.as_bytes());
            return ExitCode::from(2);
        }
    };
    if let Command::Keygen(keygen) = &parsed.command {
        if parsed.config.is_some() || parsed.topic.is_some() {
            eprintln!("{}", Command::KEYGEN_TAKES_NEITHER);
            return ExitCode::from(2);
        }
        return match keygen.run(&OsRandom, &mut io::stdout().lock(), &mut io::stderr()) {
            Ok(()) => ExitCode::SUCCESS,
            Err(error) => {
                eprintln!("{error}");
                ExitCode::FAILURE
            }
        };
    }
    if let Command::Skill(skill) = &parsed.command {
        if parsed.config.is_some() || parsed.topic.is_some() {
            eprintln!("{}", Skill::TAKES_NEITHER);
            return ExitCode::from(2);
        }
        return match skill.run(&mut io::stdout().lock()) {
            Ok(()) => ExitCode::SUCCESS,
            Err(error) => {
                eprintln!("{error}");
                ExitCode::FAILURE
            }
        };
    }
    let mut invocation = Invocation {
        program: program.into_owned(),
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
    let prepared = match prepare(parsed.config) {
        Ok(prepared) => prepared,
        Err(message) => {
            eprintln!("{message}");
            return ExitCode::FAILURE;
        }
    };
    invocation.take_configured_topic(&mut request, prepared.topic);
    let (random, clock) = (Arc::new(OsRandom), Rc::new(SystemClock));
    let (out, err) = (&mut io::stdout().lock(), &mut io::stderr());
    match prepared.reach {
        Reach::Tcp(addresses) => {
            let mut dial = TcpDial {
                server: prepared.server.to_string(),
                addresses,
                credential: prepared.credential,
                random,
                clock,
            };
            execute(request, &invocation, &mut dial, out, err)
        }
        Reach::Unix(path) => {
            let mut dial = UnixDial {
                server: prepared.server.to_string(),
                path,
                credential: prepared.credential,
                random,
                clock,
            };
            execute(request, &invocation, &mut dial, out, err)
        }
    }
}

/// Writes `text` to standard output, failing when it cannot, unless its
/// reader closed it early.
fn printed(text: &str) -> ExitCode {
    match io::stdout().write_all(text.as_bytes()) {
        Err(error) if error.kind() != io::ErrorKind::BrokenPipe => {
            eprintln!("cannot write to standard output: {error}");
            ExitCode::FAILURE
        }
        _ => ExitCode::SUCCESS,
    }
}

/// What the CLI keeps of its configuration once it has narrowed itself.
struct Prepared {
    server: ServerAddress,
    reach: Reach,
    credential: Credential,
    topic: Option<HexTopicId>,
}

/// Reads the configuration and the credential and resolves the server's
/// name, if it has one, then narrows the process to connecting to the
/// server: past here it reads no file and resolves no name.
fn prepare(config: Option<PathBuf>) -> Result<Prepared, String> {
    let path = match config {
        Some(path) => path,
        None => Config::default_path(|name| std::env::var_os(name))
            .map_err(|error| error.to_string())?,
    };
    let config = Config::load(&path).map_err(|error| error.to_string())?;
    let credential = config
        .credential(&path)
        .map_err(|error| error.to_string())?;
    let reach = Reach::resolve(&config.server)
        .map_err(|error| format!("cannot resolve {}: {error}", config.server))?;
    if matches!(&reach, Reach::Tcp(addresses) if addresses.is_empty()) {
        return Err(format!("{} resolves to no address", config.server));
    }
    let enforced = narrowing(&reach)
        .apply()
        .map_err(|error| format!("cannot sandbox the CLI: {error}"))?;
    if let Some(warning) = narrowing_warning(&reach, enforced) {
        eprintln!("{warning}");
    }
    Ok(Prepared {
        server: config.server,
        reach,
        credential,
        topic: config.topic,
    })
}
