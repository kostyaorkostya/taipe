use std::io;
use std::net::ToSocketAddrs;
use std::num::{NonZeroU64, NonZeroUsize};
use std::path::PathBuf;
use std::process::ExitCode;
use std::sync::Arc;

use argh::FromArgs;
use hex::FromHex as _;
use taipe_bench::{Driver, Manifest, QuerySet};
use taipe_client::Credential;
use taipe_core::clock::SystemClock;
use taipe_core::log::TopicId;
use taipe_wire::OsRandom;

/// taipe's benchmark tools.
#[derive(FromArgs)]
struct Args {
    #[argh(subcommand)]
    command: Command,
}

#[derive(FromArgs)]
#[argh(subcommand)]
enum Command {
    Corpus(CorpusArgs),
    Queries(QueriesArgs),
    Drive(DriveArgs),
}

/// Makes a corpus directory: a corpus and its manifest, or the manifest of
/// session logs elsewhere.
#[derive(FromArgs)]
#[argh(subcommand, name = "corpus")]
struct CorpusArgs {
    #[argh(subcommand)]
    command: CorpusCommand,
}

#[derive(FromArgs)]
#[argh(subcommand)]
enum CorpusCommand {
    Generate(Generate),
    Describe(Describe),
}

/// Writes a synthetic corpus of Claude Code sessions, the same for the same
/// seed and size.
#[derive(FromArgs)]
#[argh(subcommand, name = "generate")]
struct Generate {
    /// the corpus directory to make
    #[argh(positional)]
    dir: PathBuf,
    /// the seed
    #[argh(option)]
    seed: NonZeroU64,
    /// the bytes to write; the last line may go past them
    #[argh(option)]
    bytes: u64,
}

/// Writes the manifest of a directory of Claude Code session logs, copying
/// none of them.
#[derive(FromArgs)]
#[argh(subcommand, name = "describe")]
struct Describe {
    /// the directory the session logs are under, as a collector's root
    #[argh(positional)]
    root: PathBuf,
    /// the corpus directory to make
    #[argh(positional)]
    dir: PathBuf,
}

/// Draws a query set from a topic's index into a new file, a query a line,
/// the same for the same seed and index, and names on stderr each cell of
/// hits by length that holds fewer than `--per-cell` queries.
#[derive(FromArgs)]
#[argh(subcommand, name = "queries")]
struct QueriesArgs {
    /// the index database to read
    #[argh(positional)]
    index: PathBuf,
    /// the file to write
    #[argh(positional)]
    file: PathBuf,
    /// the seed
    #[argh(option)]
    seed: NonZeroU64,
    /// the queries to draw for each cell
    #[argh(option)]
    per_cell: usize,
    /// the server's `ingest.front.line_ceiling`, in bytes; 1 MiB by default
    #[argh(option, default = "1 << 20")]
    line_ceiling: u64,
}

/// Carries out a query plan against a server, sending each request at its
/// planned time or as soon after as it can, none again that the server may
/// have read, and writes the record of each request to a new file, a
/// record a line, as what came of it is known.
#[derive(FromArgs)]
#[argh(subcommand, name = "drive")]
struct DriveArgs {
    /// the query plan, a request a line
    #[argh(positional)]
    plan: PathBuf,
    /// the query set the plan's requests name queries of
    #[argh(positional)]
    queries: PathBuf,
    /// the file to write
    #[argh(positional)]
    file: PathBuf,
    /// the server's query listener, as `host:port`
    #[argh(option)]
    server: String,
    /// the credential `taipe-server admin identity issue` printed
    #[argh(option)]
    credential: PathBuf,
    /// the id of the topic to search, as 32 hex digits
    #[argh(option)]
    topic: String,
    /// the connections pooled requests share; 1 by default
    #[argh(option, default = "NonZeroUsize::MIN")]
    pool: NonZeroUsize,
}

impl DriveArgs {
    fn run(self) -> io::Result<()> {
        let topic = TopicId::from_hex(&self.topic).map_err(|_| {
            io::Error::new(
                io::ErrorKind::InvalidInput,
                format!("--topic {}: not 32 hex digits", self.topic),
            )
        })?;
        let credential = Credential::load(&self.credential).map_err(io::Error::other)?;
        let addresses = self
            .server
            .to_socket_addrs()
            .map_err(|error| io::Error::new(error.kind(), format!("{}: {error}", self.server)))?
            .collect();
        let driver = Driver {
            addresses,
            credential,
            topic,
            pool: self.pool,
            clock: Arc::new(SystemClock),
            random: Arc::new(OsRandom),
        };
        driver.run(&self.plan, &self.queries, &self.file)
    }
}

fn main() -> ExitCode {
    let args: Args = argh::from_env();
    let made = match args.command {
        Command::Corpus(corpus) => match corpus.command {
            CorpusCommand::Generate(generate) => {
                Manifest::generate(&generate.dir, generate.seed, generate.bytes).map(drop)
            }
            CorpusCommand::Describe(describe) => {
                Manifest::describe(&describe.dir, &describe.root).map(drop)
            }
        },
        Command::Queries(queries) => QuerySet::build(
            &queries.index,
            &queries.file,
            queries.seed,
            queries.per_cell,
            queries.line_ceiling,
        )
        .map(|set| {
            for cell in set.unfilled() {
                eprintln!(
                    "{} {}: {} of {}",
                    cell.hits, cell.len, cell.queries, set.per_cell
                );
            }
        }),
        Command::Drive(drive) => drive.run(),
    };
    match made {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => {
            eprintln!("{error}");
            ExitCode::FAILURE
        }
    }
}
