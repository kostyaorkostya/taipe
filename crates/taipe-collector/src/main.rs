use std::env;
use std::io;
use std::path::PathBuf;
use std::process::ExitCode;

use argh::FromArgs;
use taipe_client::Keygen;
use taipe_collector::Exit;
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
        let args: Vec<String> = env::args_os()
            .map(|arg| arg.to_string_lossy().into_owned())
            .collect();
        let Some((name, rest)) = args.split_first() else {
            return Err(Exit::Refused.into());
        };
        let rest: Vec<&str> = rest.iter().map(String::as_str).collect();
        Self::from_args(&[name], &rest).map_err(|early| {
            if early.status.is_ok() {
                println!("{}", early.output);
                ExitCode::SUCCESS
            } else {
                eprintln!("{}", early.output);
                Exit::Refused.into()
            }
        })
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
