use std::path::PathBuf;
use std::process::ExitCode;

use argh::FromArgs;
use taipe_server::{AdminArgs, Role, child, starter};
use taipe_sys::Inherited;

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
    Admin(AdminArgs),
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
        Command::Run(run) => {
            #[allow(unsafe_code)]
            // SAFETY: nothing before this opened a descriptor or started a
            // thread: parsing the arguments does neither.
            let activated = unsafe { Inherited::from_activation(starter::ACTIVATED) };
            starter::run(&run.config, activated)
        }
        Command::Admin(admin) => admin.run(),
        Command::Process(Process {
            role: Role::Starter,
        }) => {
            eprintln!("taipe-server: the starter is `taipe-server run`");
            ExitCode::from(2)
        }
        Command::Process(process) => {
            #[allow(unsafe_code)]
            // SAFETY: as for `run`.
            let inherited = unsafe { Inherited::from_starter() };
            child::run(process.role, inherited)
        }
    }
}
