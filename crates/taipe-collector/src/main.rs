use std::env;
use std::path::PathBuf;
use std::process::ExitCode;

use argh::FromArgs;
use taipe_collector::Exit;

#[global_allocator]
static GLOBAL: mimalloc::MiMalloc = mimalloc::MiMalloc;

/// The taipe collector: sends the session logs agents write to the server.
#[derive(FromArgs)]
struct Args {
    /// the configuration file
    #[argh(option)]
    config: PathBuf,
}

impl Args {
    /// Parses the command line, or returns how to exit instead: refused, as
    /// a misconfigured unit is, unless asked for help.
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
        Ok(args) => taipe_collector::run(&args.config),
        Err(exit) => exit,
    }
}
