use std::env;
use std::ffi::OsString;
use std::io::{self, Write as _};
use std::path::PathBuf;
use std::process::ExitCode;

use argh::FromArgs;
use taipe_client::Keygen;
use taipe_collector::Exit;
use taipe_core::VERSION;
use taipe_wire::OsRandom;

#[global_allocator]
static GLOBAL: mimalloc::MiMalloc = mimalloc::MiMalloc;

/// The taipe collector: sends the session logs agents write to the server.
#[derive(FromArgs)]
struct Args {
    /// the configuration file, required unless keygen is given
    #[argh(option)]
    config: Option<PathBuf>,
    #[argh(subcommand)]
    keygen: Option<Keygen>,
}

impl Args {
    fn parse() -> Result<Self, ExitCode> {
        let mut args = env::args_os();
        let Some(name) = args.next() else {
            return Err(Exit::Refused.into());
        };
        let name = name.to_string_lossy();
        let Ok(rest) = args
            .map(OsString::into_string)
            .collect::<Result<Vec<String>, _>>()
        else {
            eprintln!("an argument is not UTF-8");
            return Err(Exit::Refused.into());
        };
        let rest: Vec<&str> = rest.iter().map(String::as_str).collect();
        if rest == ["--version"] {
            return Err(printed(VERSION));
        }
        Self::from_args(&[&name], &rest).map_err(|early| {
            if early.status.is_ok() {
                printed(&early.output)
            } else {
                eprintln!("{}", early.output);
                Exit::Refused.into()
            }
        })
    }
}

/// Writes `text` and a newline to standard output, failing when it cannot,
/// unless its reader closed it early.
fn printed(text: &str) -> ExitCode {
    match writeln!(io::stdout(), "{text}") {
        Err(error) if error.kind() != io::ErrorKind::BrokenPipe => {
            eprintln!("cannot write to standard output: {error}");
            Exit::Failed.into()
        }
        _ => ExitCode::SUCCESS,
    }
}

fn main() -> ExitCode {
    match Args::parse() {
        Ok(Args {
            config: Some(_),
            keygen: Some(_),
        }) => {
            eprintln!("keygen reads no configuration, and takes no --config");
            Exit::Refused.into()
        }
        Ok(Args {
            config: None,
            keygen: Some(keygen),
        }) => match keygen.run(&OsRandom, &mut io::stdout().lock(), &mut io::stderr()) {
            Ok(()) => ExitCode::SUCCESS,
            Err(error) => {
                eprintln!("{error}");
                Exit::Failed.into()
            }
        },
        Ok(Args {
            config: Some(config),
            keygen: None,
        }) => taipe_collector::run(&config),
        Ok(Args {
            config: None,
            keygen: None,
        }) => {
            eprintln!("--config is required unless keygen is given");
            Exit::Refused.into()
        }
        Err(exit) => exit,
    }
}
