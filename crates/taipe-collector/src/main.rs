use std::path::PathBuf;
use std::process::ExitCode;

use argh::FromArgs;

#[global_allocator]
static GLOBAL: mimalloc::MiMalloc = mimalloc::MiMalloc;

/// The taipe collector: sends the session logs agents write to the server.
#[derive(FromArgs)]
struct Args {
    /// the configuration file
    #[argh(option)]
    config: PathBuf,
}

fn main() -> ExitCode {
    let args: Args = argh::from_env();
    taipe_collector::run(&args.config)
}
