use std::num::NonZeroU64;
use std::path::PathBuf;
use std::process::ExitCode;

use argh::FromArgs;
use taipe_bench::Manifest;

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
}

/// Makes a corpus directory: a corpus and its manifest, or the manifest of
/// transcripts elsewhere.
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

/// Writes the manifest of a directory of Claude Code transcripts, copying
/// none of them.
#[derive(FromArgs)]
#[argh(subcommand, name = "describe")]
struct Describe {
    /// the directory the transcripts are under, as a collector's root
    #[argh(positional)]
    root: PathBuf,
    /// the corpus directory to make
    #[argh(positional)]
    dir: PathBuf,
}

fn main() -> ExitCode {
    let args: Args = argh::from_env();
    let Command::Corpus(corpus) = args.command;
    let made = match corpus.command {
        CorpusCommand::Generate(generate) => {
            Manifest::generate(&generate.dir, generate.seed, generate.bytes)
        }
        CorpusCommand::Describe(describe) => Manifest::transcripts(&describe.dir, &describe.root),
    };
    match made {
        Ok(_) => ExitCode::SUCCESS,
        Err(error) => {
            eprintln!("{error}");
            ExitCode::FAILURE
        }
    }
}
