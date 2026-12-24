use std::io::{self, Write as _};
use std::path::PathBuf;
use std::process::ExitCode;

use argh::FromArgs;
use taipe_core::VERSION;
use taipe_core::clock::SystemClock;
use taipe_roles::Mode;
use taipe_server::{AdminArgs, PrintArgs, Process, StatusArgs, child, starter};
use taipe_sys::Inherited;
use taipe_wire::OsRandom;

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
    PublicKey(PublicKey),
    Print(PrintArgs),
    Status(StatusArgs),
    Process(ProcessArgs),
}

/// Prints the public key of a file of the server's key, which clients pin.
#[derive(FromArgs)]
#[argh(subcommand, name = "public-key")]
struct PublicKey {
    /// the file of the server's key
    #[argh(positional)]
    key: PathBuf,
}

/// Runs the server: starts its processes and restarts them when they exit.
#[derive(FromArgs)]
#[argh(subcommand, name = "run")]
struct Run {
    /// the configuration file
    #[argh(option)]
    config: PathBuf,
    /// run in restore mode, on a missing or empty data directory, for a
    /// restore through the admin socket and the backup socket alone
    #[argh(switch)]
    restore: bool,
}

/// Runs one of the server's processes, as `run` starts each; not to be
/// started by hand.
#[derive(FromArgs)]
#[argh(subcommand, name = "process")]
struct ProcessArgs {
    /// the process, such as ingest-front
    #[argh(positional)]
    process: Process,
}

fn main() -> ExitCode {
    if std::env::args_os().skip(1).eq(["--version"]) {
        return match writeln!(io::stdout(), "{VERSION}") {
            Err(error) if error.kind() != io::ErrorKind::BrokenPipe => {
                eprintln!("taipe-server: cannot write to standard output: {error}");
                ExitCode::FAILURE
            }
            _ => ExitCode::SUCCESS,
        };
    }
    let args: Args = argh::from_env();
    match args.command {
        Command::Run(run) => {
            #[allow(unsafe_code)]
            // SAFETY: nothing before this opened a descriptor or started a
            // thread: parsing the arguments does neither.
            let activated = unsafe { Inherited::from_activation(starter::ACTIVATED) };
            let mode = if run.restore {
                Mode::Restore
            } else {
                Mode::Serving
            };
            starter::run(
                &run.config,
                activated,
                mode,
                Box::new(OsRandom),
                Box::new(SystemClock),
            )
        }
        Command::Admin(admin) => admin.run(&SystemClock),
        Command::PublicKey(public) => starter::print_public_key(&public.key),
        Command::Print(print) => print.run(),
        Command::Status(status) => status.run(&SystemClock),
        Command::Process(process) => {
            #[allow(unsafe_code)]
            // SAFETY: as for `run`.
            let inherited = unsafe { Inherited::from_starter() };
            child::run(process.process, inherited)
        }
    }
}
