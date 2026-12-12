use std::num::NonZeroU64;
use std::path::PathBuf;
use std::process::ExitCode;

use argh::FromArgs;
use taipe_bench::{Manifest, QuerySet};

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
    };
    match made {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => {
            eprintln!("{error}");
            ExitCode::FAILURE
        }
    }
}
