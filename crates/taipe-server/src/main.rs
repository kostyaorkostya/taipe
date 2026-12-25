use std::io::{self, Write as _};
use std::path::{Path, PathBuf};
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

impl Args {
    /// Parses the command line as `argh::from_env` does, but returns the
    /// exit status of `--version`, `--help` or a refused command line
    /// rather than print with `println!`, which panics on a failed write,
    /// and names the program lossily rather than refuse an argv[0] that is
    /// not UTF-8.
    fn parse() -> Result<Self, ExitCode> {
        let mut args = std::env::args_os();
        let Some(path) = args.next() else {
            eprintln!("No program name, argv is empty");
            return Err(ExitCode::FAILURE);
        };
        let path = path.to_string_lossy();
        let mut rest = Vec::new();
        for arg in args {
            match arg.into_string() {
                Ok(arg) => rest.push(arg),
                Err(arg) => {
                    eprintln!("Invalid utf8: {}", arg.to_string_lossy());
                    return Err(ExitCode::FAILURE);
                }
            }
        }
        let rest: Vec<&str> = rest.iter().map(String::as_str).collect();
        if rest == ["--version"] {
            return Err(printed(VERSION));
        }
        let name = Path::new(&*path)
            .file_name()
            .and_then(|name| name.to_str())
            .unwrap_or(&path);
        Self::from_args(&[name], &rest).map_err(|early| {
            if early.status.is_ok() {
                printed(&early.output)
            } else {
                eprintln!("{}\nRun {name} --help for more information.", early.output);
                ExitCode::FAILURE
            }
        })
    }
}

/// Writes `text` and a newline to standard output, failing when it cannot,
/// unless its reader closed it early.
fn printed(text: &str) -> ExitCode {
    match writeln!(io::stdout(), "{text}") {
        Err(error) if error.kind() != io::ErrorKind::BrokenPipe => {
            eprintln!("taipe-server: cannot write to standard output: {error}");
            ExitCode::FAILURE
        }
        _ => ExitCode::SUCCESS,
    }
}

fn main() -> ExitCode {
    let args = match Args::parse() {
        Ok(args) => args,
        Err(exit) => return exit,
    };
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
