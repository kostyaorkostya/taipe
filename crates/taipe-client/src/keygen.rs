use std::fs::{File, OpenOptions};
use std::io::{self, Write};
use std::os::unix::fs::OpenOptionsExt as _;
use std::path::{Path, PathBuf};

use argh::{ArgsInfo, FromArgs};
use hex::FromHex as _;
use taipe_wire::noise::KEY_LEN;
use taipe_wire::{Random, RandomError};

use crate::Credential;

/// Makes a credential for this host, pinning the server's public key, and
/// prints the public key of its own key pair for the operator to grant.
/// Without --output the credential goes to standard output and the public
/// key to standard error.
#[derive(FromArgs, ArgsInfo, Debug, PartialEq)]
#[argh(subcommand, name = "keygen", help_triggers("-h", "--help"))]
pub struct Keygen {
    /// the server's public key, 64 hex digits, as each front reports it and
    /// taipe-server public-key prints it
    #[argh(option, from_str_fn(server_key))]
    pub server_key: [u8; KEY_LEN],
    /// the file to write the credential to, open to its owner alone; it must
    /// not exist yet
    #[argh(option, short = 'o')]
    pub output: Option<PathBuf>,
}

#[derive(Debug, thiserror::Error)]
pub enum KeygenError {
    #[error(transparent)]
    Random(#[from] RandomError),
    #[error("cannot write the credential {}: {source}", path.display())]
    Write { path: PathBuf, source: io::Error },
    #[error("cannot print: {0}")]
    Print(#[from] io::Error),
}

impl Keygen {
    /// Makes the credential, its private key drawn from `random`, and
    /// writes it to the `--output` file, or else to `out`. Writes its public
    /// key, in hex as `taipe-server admin identity grant --key` takes it, to
    /// `out` when the credential went to a file, or else to `err`.
    ///
    /// # Errors
    ///
    /// Returns [`KeygenError`] if `random` cannot draw, the file exists or
    /// cannot be written and synced, or `out` or `err` cannot be written.
    pub fn run(
        &self,
        random: &dyn Random,
        out: &mut dyn Write,
        err: &mut dyn Write,
    ) -> Result<(), KeygenError> {
        let credential = Credential::generate(self.server_key, random)?;
        let public = format!("{}\n", hex::encode(credential.public_key().0));
        let json = credential.to_json();
        if let Some(path) = &self.output {
            Self::write(path, &json)?;
            Self::print(out, public.as_bytes())
        } else {
            Self::print(out, &json)?;
            Self::print(err, public.as_bytes())
        }
    }

    fn print(to: &mut dyn Write, bytes: &[u8]) -> Result<(), KeygenError> {
        to.write_all(bytes)?;
        to.flush()?;
        Ok(())
    }

    /// Writes `json` to the new file `path`, open to its owner alone, and
    /// syncs it and the directory that holds it, since a file's own sync
    /// does not make its name durable (fsync(2)).
    fn write(path: &Path, json: &[u8]) -> Result<(), KeygenError> {
        let at = |source| KeygenError::Write {
            path: path.to_owned(),
            source,
        };
        let mut file = OpenOptions::new()
            .write(true)
            .create_new(true)
            .mode(0o600)
            .open(path)
            .map_err(at)?;
        file.write_all(json).map_err(at)?;
        file.sync_all().map_err(at)?;
        let dir = match path.parent() {
            Some(dir) if !dir.as_os_str().is_empty() => dir,
            _ => Path::new("."),
        };
        File::open(dir).and_then(|dir| dir.sync_all()).map_err(at)
    }
}

fn server_key(digits: &str) -> Result<[u8; KEY_LEN], String> {
    <[u8; KEY_LEN]>::from_hex(digits)
        .map_err(|_| "the server's key is not 64 hex digits".to_owned())
}

#[cfg(test)]
mod tests {
    use std::fs;
    use std::os::unix::fs::PermissionsExt as _;

    use super::*;

    /// Alice's private key and public key in RFC 7748, section 6.1.
    const PRIVATE: &str = "77076d0a7318a57d3c16c17251b26645df4c2f87ebc0992ab177fba51db92c2a";
    const PUBLIC: &str = "8520f0098930a754748b7ddcb43ef75a0dbf3a0d26381af4eba4a98eaa9b4e6a";
    const SERVER: &str = "de9edb7d7b7dc1b4d35b61c2ece435373f8343c85b78674dadfc7e146f882b4f";

    /// Draws the bytes of [`PRIVATE`].
    struct Alice;

    impl Random for Alice {
        fn fill(&self, bytes: &mut [u8]) -> Result<(), RandomError> {
            hex::decode_to_slice(PRIVATE, bytes).unwrap();
            Ok(())
        }
    }

    fn keygen(args: &[&str]) -> Keygen {
        Keygen::from_args(&["keygen"], args).unwrap()
    }

    fn credential_json() -> String {
        format!("{{\"private_key\":\"{PRIVATE}\",\"server_key\":\"{SERVER}\"}}\n")
    }

    #[test]
    fn without_output_the_credential_goes_to_standard_output_and_the_public_key_to_standard_error()
    {
        let (mut out, mut err) = (Vec::new(), Vec::new());
        keygen(&["--server-key", SERVER])
            .run(&Alice, &mut out, &mut err)
            .unwrap();
        assert_eq!(String::from_utf8(out).unwrap(), credential_json());
        assert_eq!(String::from_utf8(err).unwrap(), format!("{PUBLIC}\n"));
    }

    #[test]
    fn with_output_the_credential_goes_to_a_new_file_of_its_owner_alone_and_the_public_key_to_standard_output()
     {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("cli.json");
        let (mut out, mut err) = (Vec::new(), Vec::new());
        keygen(&["--server-key", SERVER, "-o", path.to_str().unwrap()])
            .run(&Alice, &mut out, &mut err)
            .unwrap();
        assert_eq!(fs::read_to_string(&path).unwrap(), credential_json());
        assert_eq!(
            fs::metadata(&path).unwrap().permissions().mode() & 0o777,
            0o600
        );
        assert_eq!(String::from_utf8(out).unwrap(), format!("{PUBLIC}\n"));
        assert_eq!(String::from_utf8(err).unwrap(), "");
        let loaded = Credential::load(&path).unwrap();
        assert_eq!(hex::encode(*loaded.private_key), PRIVATE);
        assert_eq!(hex::encode(loaded.server_key), SERVER);
    }

    #[test]
    fn an_existing_file_is_left_as_it_is_and_nothing_is_printed() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("cli.json");
        fs::write(&path, "kept").unwrap();
        let (mut out, mut err) = (Vec::new(), Vec::new());
        let refused = keygen(&["--server-key", SERVER, "--output", path.to_str().unwrap()])
            .run(&Alice, &mut out, &mut err)
            .unwrap_err();
        assert!(
            matches!(&refused, KeygenError::Write { source, .. } if source.kind() == io::ErrorKind::AlreadyExists),
            "{refused}"
        );
        assert_eq!(fs::read_to_string(&path).unwrap(), "kept");
        assert_eq!((out.len(), err.len()), (0, 0));
    }

    #[test]
    fn a_failed_draw_prints_nothing() {
        struct Failing;

        impl Random for Failing {
            fn fill(&self, _: &mut [u8]) -> Result<(), RandomError> {
                Err(RandomError("no entropy".to_owned()))
            }
        }

        let (mut out, mut err) = (Vec::new(), Vec::new());
        let refused = keygen(&["--server-key", SERVER])
            .run(&Failing, &mut out, &mut err)
            .unwrap_err();
        assert!(matches!(refused, KeygenError::Random(_)));
        assert_eq!((out.len(), err.len()), (0, 0));
    }

    enum Refusing {
        Write,
        Flush,
    }

    impl Write for Refusing {
        fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
            match self {
                Self::Write => Err(io::Error::other("write refused")),
                Self::Flush => Ok(bytes.len()),
            }
        }

        fn flush(&mut self) -> io::Result<()> {
            match self {
                Self::Write => Ok(()),
                Self::Flush => Err(io::Error::other("flush refused")),
            }
        }
    }

    #[test]
    fn a_credential_that_cannot_be_printed_fails_and_its_public_key_is_not_printed() {
        for (mut out, says) in [
            (Refusing::Write, "cannot print: write refused"),
            (Refusing::Flush, "cannot print: flush refused"),
        ] {
            let mut err = Vec::new();
            let refused = keygen(&["--server-key", SERVER])
                .run(&Alice, &mut out, &mut err)
                .unwrap_err();
            assert_eq!(refused.to_string(), says);
            assert_eq!(err.len(), 0);
        }
    }

    #[test]
    fn a_public_key_that_cannot_be_printed_fails_after_the_credential_is_printed() {
        for (mut err, says) in [
            (Refusing::Write, "cannot print: write refused"),
            (Refusing::Flush, "cannot print: flush refused"),
        ] {
            let mut out = Vec::new();
            let refused = keygen(&["--server-key", SERVER])
                .run(&Alice, &mut out, &mut err)
                .unwrap_err();
            assert_eq!(refused.to_string(), says);
            assert_eq!(String::from_utf8(out).unwrap(), credential_json());
        }
    }

    #[test]
    fn a_public_key_that_cannot_be_printed_fails_and_leaves_the_file_made() {
        for (mut out, says) in [
            (Refusing::Write, "cannot print: write refused"),
            (Refusing::Flush, "cannot print: flush refused"),
        ] {
            let dir = tempfile::tempdir().unwrap();
            let path = dir.path().join("cli.json");
            let mut err = Vec::new();
            let refused = keygen(&["--server-key", SERVER, "-o", path.to_str().unwrap()])
                .run(&Alice, &mut out, &mut err)
                .unwrap_err();
            assert_eq!(refused.to_string(), says);
            assert_eq!(fs::read_to_string(&path).unwrap(), credential_json());
            assert_eq!(err.len(), 0);
        }
    }

    #[test]
    fn a_server_key_that_is_not_64_hex_digits_is_refused() {
        for bad in [
            &SERVER[2..],
            &format!("{SERVER}00"),
            &format!("zz{}", &SERVER[2..]),
        ] {
            let refused = Keygen::from_args(&["keygen"], &["--server-key", bad]).unwrap_err();
            assert!(
                refused
                    .output
                    .contains("the server's key is not 64 hex digits"),
                "{}",
                refused.output
            );
        }
    }
}
