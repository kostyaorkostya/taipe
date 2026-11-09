use std::fs::OpenOptions;
use std::io::Write;
use std::os::unix::fs::OpenOptionsExt;
use std::path::Path;
use std::process::ExitCode;

use taipe_wire::noise::ServerKey;
use zeroize::Zeroizing;

/// Writes a new server key to `path`, which must not exist, readable by its
/// owner alone, and prints its public half in hex.
pub fn keygen(path: &Path) -> ExitCode {
    match write_key(path) {
        Ok(public) => {
            println!("{public}");
            ExitCode::SUCCESS
        }
        Err(error) => {
            eprintln!("taipe-server: cannot write {}: {error}", path.display());
            ExitCode::FAILURE
        }
    }
}

fn write_key(path: &Path) -> std::io::Result<String> {
    let mut private = Zeroizing::new([0; 32]);
    getrandom::fill(private.as_mut_slice()).map_err(std::io::Error::other)?;
    let mut file = OpenOptions::new()
        .write(true)
        .create_new(true)
        .mode(0o600)
        .open(path)?;
    file.write_all(private.as_slice())?;
    file.sync_all()?;
    Ok(crate::child::hex(ServerKey::new(private).public()))
}
