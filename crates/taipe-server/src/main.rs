use std::path::PathBuf;
use std::process::ExitCode;

use argh::FromArgs;
use taipe_server::{Role, child, keygen, starter};

#[global_allocator]
static GLOBAL: mimalloc::MiMalloc = mimalloc::MiMalloc;

/// The taipe server.
#[derive(FromArgs)]
struct Args {
    #[argh(subcommand)]
    command: Command,
}

#[derive(FromArgs)]
#[argh(subcommand)]
enum Command {
    Run(Run),
    Keygen(Keygen),
    Process(Process),
}

/// Runs the server: starts its processes and restarts them when they exit.
#[derive(FromArgs)]
#[argh(subcommand, name = "run")]
struct Run {
    /// the configuration file
    #[argh(option)]
    config: PathBuf,
}

/// Writes a new server key to a file that must not exist, and prints its
/// public half.
#[derive(FromArgs)]
#[argh(subcommand, name = "keygen")]
struct Keygen {
    /// where to write the key
    #[argh(positional)]
    path: PathBuf,
}

/// Runs one of the server's processes, as `run` starts each; not to be
/// started by hand.
#[derive(FromArgs)]
#[argh(subcommand, name = "process")]
struct Process {
    /// the process's role, such as ingest-front
    #[argh(positional)]
    role: Role,
}

fn main() -> ExitCode {
    let args: Args = argh::from_env();
    match args.command {
        Command::Run(run) => starter::run(&run.config),
        Command::Keygen(keygen_args) => keygen(&keygen_args.path),
        Command::Process(Process {
            role: Role::Starter,
        }) => {
            eprintln!("taipe-server: the starter is `taipe-server run`");
            ExitCode::from(2)
        }
        Command::Process(process) => child::run(process.role),
    }
}
