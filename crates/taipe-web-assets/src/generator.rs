use std::collections::BTreeSet;
use std::ffi::OsString;
use std::fmt::Write as _;
use std::fs;
use std::io;
use std::path::{Component, Path, PathBuf};

use serde::Deserialize;
use thiserror::Error;

#[derive(Debug, Error)]
pub enum GeneratorError {
    #[error("TAIPE_WEB_ASSETS_DIR is set but empty")]
    EmptyAssetsDir,
    #[error("failed to access assets directory {path}: {source}")]
    ReadAssetsDir { path: PathBuf, source: io::Error },
    #[error("failed to read manifest {path}: {source}")]
    ReadManifest { path: PathBuf, source: io::Error },
    #[error("failed to parse manifest {path}: {source}")]
    InvalidManifestJson {
        path: PathBuf,
        source: serde_json::Error,
    },
    #[error(
        "unsupported manifest version {0} (expected {expected})",
        expected = Manifest::VERSION
    )]
    UnsupportedVersion(u32),
    #[error("invalid asset route {0:?}")]
    InvalidRoute(String),
    #[error("asset route {0:?} is reserved")]
    ReservedRoute(String),
    #[error("duplicate asset route {0:?}")]
    DuplicateRoute(String),
    #[error("manifest is missing required index route \"/\"")]
    MissingIndexRoute,
    #[error("invalid relative asset filename {0:?}")]
    InvalidAssetFile(String),
    #[error("invalid HTTP header value for {field} on route {route:?}")]
    InvalidHeaderValue { field: &'static str, route: String },
    #[error("invalid quoted ETag for {field} on route {route:?}")]
    InvalidEtag { field: &'static str, route: String },
    #[error("etag_zstd and etag_identity must differ on route {route:?}")]
    IdenticalEtags { route: String },
    #[error("uncompressed_len {len} exceeds maximum on route {route:?}")]
    UncompressedLenOutOfRange { route: String, len: u64 },
    #[error("failed to read asset file {path}: {source}")]
    ReadAssetFile { path: PathBuf, source: io::Error },
    #[error("corrupt zstd payload in {file:?}: {reason}")]
    CorruptZstd { file: String, reason: String },
    #[error("zstd uncompressed length mismatch in {file:?}: expected {expected}, got {actual}")]
    UncompressedLenMismatch {
        file: String,
        expected: u64,
        actual: u64,
    },
    #[error("non-UTF-8 path cannot be emitted to Cargo: {0:?}")]
    NonUtf8Path(PathBuf),
    #[error("path containing CR or LF cannot be emitted to Cargo: {0:?}")]
    NewlineInPath(PathBuf),
    #[error("path with leading or trailing whitespace cannot be emitted to Cargo: {0:?}")]
    UntrimmedPath(PathBuf),
    #[error("failed to write generated output {path}: {source}")]
    WriteOutput { path: PathBuf, source: io::Error },
}

#[derive(Clone, Debug, PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Manifest {
    pub version: u32,
    pub assets: Vec<ManifestEntry>,
}

#[derive(Clone, Debug, PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ManifestEntry {
    pub path: String,
    pub file: String,
    pub content_type: String,
    pub cache_control: String,
    pub etag_zstd: String,
    pub etag_identity: String,
    pub uncompressed_len: u64,
}

impl Manifest {
    pub const VERSION: u32 = 1;
    pub const FILE_NAME: &'static str = "manifest.json";

    pub fn load_dir(dir: &Path) -> Result<(Vec<PreparedAsset>, Vec<String>), GeneratorError> {
        let meta = fs::metadata(dir).map_err(|source| GeneratorError::ReadAssetsDir {
            path: dir.to_path_buf(),
            source,
        })?;
        if !meta.is_dir() {
            return Err(GeneratorError::ReadAssetsDir {
                path: dir.to_path_buf(),
                source: io::Error::new(
                    io::ErrorKind::NotADirectory,
                    "assets path is not a directory",
                ),
            });
        }
        let abs_dir: PathBuf = std::path::absolute(dir)
            .map_err(|source| GeneratorError::ReadAssetsDir {
                path: dir.to_path_buf(),
                source,
            })?
            .components()
            .collect();
        let abs_dir_str = Self::validate_cargo_path(&abs_dir)?;
        let mut symlink_ancestors = BTreeSet::new();
        for ancestor in abs_dir.ancestors().skip(1) {
            if fs::symlink_metadata(ancestor).is_ok_and(|m| m.file_type().is_symlink()) {
                symlink_ancestors.insert(Self::validate_cargo_path(ancestor)?);
            }
        }
        let manifest_path = abs_dir.join(Self::FILE_NAME);
        let manifest_path_str = Self::validate_cargo_path(&manifest_path)?;
        let raw = fs::read(&manifest_path).map_err(|source| GeneratorError::ReadManifest {
            path: manifest_path.clone(),
            source,
        })?;
        let manifest: Self =
            serde_json::from_slice(&raw).map_err(|source| GeneratorError::InvalidManifestJson {
                path: manifest_path.clone(),
                source,
            })?;
        if manifest.version != Self::VERSION {
            return Err(GeneratorError::UnsupportedVersion(manifest.version));
        }

        let mut seen_routes = BTreeSet::new();
        let mut rerun_asset_paths = BTreeSet::new();
        let mut prepared = Vec::with_capacity(manifest.assets.len());

        for entry in manifest.assets {
            let uncompressed_len = entry.validate(&mut seen_routes)?;
            let file_path = abs_dir.join(&entry.file);
            let file_path_str = Self::validate_cargo_path(&file_path)?;
            let zstd_bytes =
                fs::read(&file_path).map_err(|source| GeneratorError::ReadAssetFile {
                    path: file_path.clone(),
                    source,
                })?;
            PreparedAsset::verify_zstd(&entry.file, &zstd_bytes, uncompressed_len)?;
            rerun_asset_paths.insert(file_path_str);
            prepared.push(PreparedAsset {
                path: entry.path,
                content_type: entry.content_type,
                cache_control: entry.cache_control,
                etag_zstd: entry.etag_zstd,
                etag_identity: entry.etag_identity,
                uncompressed_len,
                zstd_bytes,
            });
        }

        if !seen_routes.contains("/") {
            return Err(GeneratorError::MissingIndexRoute);
        }

        prepared.sort_by(|a, b| a.path.cmp(&b.path));

        let mut rerun_files =
            Vec::with_capacity(symlink_ancestors.len() + 2 + rerun_asset_paths.len());
        rerun_files.extend(symlink_ancestors);
        rerun_files.push(abs_dir_str);
        rerun_files.push(manifest_path_str);
        rerun_files.extend(rerun_asset_paths);

        Ok((prepared, rerun_files))
    }

    fn validate_cargo_path(path: &Path) -> Result<String, GeneratorError> {
        let utf8 = path
            .to_str()
            .ok_or_else(|| GeneratorError::NonUtf8Path(path.to_path_buf()))?;
        if utf8.bytes().any(|b| matches!(b, b'\r' | b'\n')) {
            return Err(GeneratorError::NewlineInPath(path.to_path_buf()));
        }
        if utf8.trim() != utf8 {
            return Err(GeneratorError::UntrimmedPath(path.to_path_buf()));
        }
        Ok(utf8.to_owned())
    }
}

impl ManifestEntry {
    pub const MAX_UNCOMPRESSED_LEN: usize = 64 * 1024 * 1024;

    fn validate(&self, seen_routes: &mut BTreeSet<String>) -> Result<usize, GeneratorError> {
        Self::validate_route(&self.path)?;
        if !seen_routes.insert(self.path.clone()) {
            return Err(GeneratorError::DuplicateRoute(self.path.clone()));
        }
        Self::validate_file(&self.file)?;
        Self::validate_header_value("content_type", &self.path, &self.content_type)?;
        Self::validate_header_value("cache_control", &self.path, &self.cache_control)?;
        Self::validate_etag("etag_zstd", &self.path, &self.etag_zstd)?;
        Self::validate_etag("etag_identity", &self.path, &self.etag_identity)?;
        if self.etag_zstd == self.etag_identity {
            return Err(GeneratorError::IdenticalEtags {
                route: self.path.clone(),
            });
        }
        let Ok(uncompressed_len) = usize::try_from(self.uncompressed_len) else {
            return Err(GeneratorError::UncompressedLenOutOfRange {
                route: self.path.clone(),
                len: self.uncompressed_len,
            });
        };
        if uncompressed_len > Self::MAX_UNCOMPRESSED_LEN {
            return Err(GeneratorError::UncompressedLenOutOfRange {
                route: self.path.clone(),
                len: self.uncompressed_len,
            });
        }
        Ok(uncompressed_len)
    }

    fn validate_route(route: &str) -> Result<(), GeneratorError> {
        if !route.starts_with('/') {
            return Err(GeneratorError::InvalidRoute(route.to_owned()));
        }
        if route == "/ws" {
            return Err(GeneratorError::ReservedRoute(route.to_owned()));
        }
        if route
            .bytes()
            .any(|b| b <= 0x20 || b >= 0x7f || matches!(b, b'?' | b'#' | b'\\'))
        {
            return Err(GeneratorError::InvalidRoute(route.to_owned()));
        }
        if route != "/" {
            for segment in route[1..].split('/') {
                if segment.is_empty() || segment == "." || segment == ".." {
                    return Err(GeneratorError::InvalidRoute(route.to_owned()));
                }
            }
        }
        Ok(())
    }

    fn validate_file(file: &str) -> Result<(), GeneratorError> {
        if file.is_empty()
            || file.starts_with('/')
            || file.trim() != file
            || file.bytes().any(|b| b <= 0x1f || b == 0x7f || b == b'\\')
        {
            return Err(GeneratorError::InvalidAssetFile(file.to_owned()));
        }
        for segment in file.split('/') {
            if segment.is_empty() || segment == "." || segment == ".." {
                return Err(GeneratorError::InvalidAssetFile(file.to_owned()));
            }
        }
        let mut saw_component = false;
        for component in Path::new(file).components() {
            match component {
                Component::Normal(_) => saw_component = true,
                Component::Prefix(_)
                | Component::RootDir
                | Component::CurDir
                | Component::ParentDir => {
                    return Err(GeneratorError::InvalidAssetFile(file.to_owned()));
                }
            }
        }
        if !saw_component {
            return Err(GeneratorError::InvalidAssetFile(file.to_owned()));
        }
        Ok(())
    }

    fn validate_header_value(
        field: &'static str,
        route: &str,
        value: &str,
    ) -> Result<(), GeneratorError> {
        if value.is_empty()
            || value.trim() != value
            || !value.bytes().all(|b| (0x20..=0x7e).contains(&b))
        {
            return Err(GeneratorError::InvalidHeaderValue {
                field,
                route: route.to_owned(),
            });
        }
        Ok(())
    }

    fn validate_etag(field: &'static str, route: &str, value: &str) -> Result<(), GeneratorError> {
        let bytes = value.as_bytes();
        let valid = bytes.len() >= 3
            && bytes[0] == b'"'
            && bytes[bytes.len() - 1] == b'"'
            && bytes[1..bytes.len() - 1]
                .iter()
                .all(|&b| b == 0x21 || (0x23..=0x7e).contains(&b));
        if !valid {
            return Err(GeneratorError::InvalidEtag {
                field,
                route: route.to_owned(),
            });
        }
        Ok(())
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PreparedAsset {
    pub path: String,
    pub content_type: String,
    pub cache_control: String,
    pub etag_zstd: String,
    pub etag_identity: String,
    pub uncompressed_len: usize,
    pub zstd_bytes: Vec<u8>,
}

impl PreparedAsset {
    fn verify_zstd(
        file: &str,
        zstd_bytes: &[u8],
        uncompressed_len: usize,
    ) -> Result<(), GeneratorError> {
        if zstd_bytes.is_empty() {
            return Err(GeneratorError::CorruptZstd {
                file: file.to_owned(),
                reason: "empty zstd file".to_owned(),
            });
        }
        let expected = uncompressed_len as u64;
        let frame_len =
            zstd::zstd_safe::find_frame_compressed_size(zstd_bytes).map_err(|code| {
                GeneratorError::CorruptZstd {
                    file: file.to_owned(),
                    reason: zstd::zstd_safe::get_error_name(code).to_owned(),
                }
            })?;
        if frame_len == zstd_bytes.len() {
            match zstd::zstd_safe::get_frame_content_size(zstd_bytes) {
                Ok(Some(actual)) if actual != expected => {
                    return Err(GeneratorError::UncompressedLenMismatch {
                        file: file.to_owned(),
                        expected,
                        actual,
                    });
                }
                Ok(_) => {}
                Err(_) => {
                    return Err(GeneratorError::CorruptZstd {
                        file: file.to_owned(),
                        reason: "invalid zstd frame content size".to_owned(),
                    });
                }
            }
        }
        let decompressed = zstd::bulk::decompress(zstd_bytes, uncompressed_len).map_err(|err| {
            GeneratorError::CorruptZstd {
                file: file.to_owned(),
                reason: err.to_string(),
            }
        })?;
        if decompressed.len() != uncompressed_len {
            return Err(GeneratorError::UncompressedLenMismatch {
                file: file.to_owned(),
                expected,
                actual: decompressed.len() as u64,
            });
        }
        Ok(())
    }

    fn format_usize_literal(value: usize) -> String {
        let digits = value.to_string();
        if digits.len() < 5 {
            return digits;
        }
        let mut out = String::with_capacity(digits.len() + digits.len() / 3);
        let first_group = match digits.len() % 3 {
            0 => 3,
            rem => rem,
        };
        out.push_str(&digits[..first_group]);
        for chunk in digits.as_bytes()[first_group..].chunks(3) {
            out.push('_');
            for &b in chunk {
                out.push(char::from(b));
            }
        }
        out
    }
}

pub struct DebugFixture;

impl DebugFixture {
    pub const ZSTD_LEVEL: i32 = 19;

    const FILES: [(&'static str, &'static str, &'static str, &'static [u8]); 4] = [
        (
            "/",
            "text/html; charset=utf-8",
            "no-cache",
            b"<!doctype html><meta charset=\"utf-8\"><title>taipe</title><link rel=\"stylesheet\" href=\"/assets/app.css\"><script type=\"module\" src=\"/assets/app.js\"></script>\n",
        ),
        (
            "/assets/app.css",
            "text/css; charset=utf-8",
            "public, max-age=31536000, immutable",
            b":root{color-scheme:light dark}\n",
        ),
        (
            "/assets/app.js",
            "text/javascript; charset=utf-8",
            "public, max-age=31536000, immutable",
            b"export {};\n",
        ),
        (
            "/assets/app.wasm",
            "application/wasm",
            "public, max-age=31536000, immutable",
            b"\0asm\x01\0\0\0",
        ),
    ];

    fn build() -> Result<Vec<PreparedAsset>, GeneratorError> {
        let mut assets = Vec::with_capacity(Self::FILES.len());
        for (path, content_type, cache_control, raw) in Self::FILES {
            let zstd_bytes = zstd::bulk::compress(raw, Self::ZSTD_LEVEL).map_err(|err| {
                GeneratorError::CorruptZstd {
                    file: path.to_owned(),
                    reason: err.to_string(),
                }
            })?;
            PreparedAsset::verify_zstd(path, &zstd_bytes, raw.len())?;
            let digest = blake3::hash(raw);
            let tag = hex::encode(&digest.as_bytes()[..8]);
            assets.push(PreparedAsset {
                path: path.to_owned(),
                content_type: content_type.to_owned(),
                cache_control: cache_control.to_owned(),
                etag_zstd: format!("\"{tag}-zstd\""),
                etag_identity: format!("\"{tag}\""),
                uncompressed_len: raw.len(),
                zstd_bytes,
            });
        }
        assets.sort_by(|a, b| a.path.cmp(&b.path));
        Ok(assets)
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct BuildInput {
    pub assets_dir: Option<OsString>,
    pub debug_assertions: bool,
}

impl BuildInput {
    pub const ENV_VAR: &'static str = "TAIPE_WEB_ASSETS_DIR";
    pub const CARGO_DEBUG_ASSERTIONS_VAR: &'static str = "CARGO_CFG_DEBUG_ASSERTIONS";

    pub fn from_env(var_os: impl Fn(&str) -> Option<OsString>) -> Self {
        Self {
            assets_dir: var_os(Self::ENV_VAR),
            debug_assertions: var_os(Self::CARGO_DEBUG_ASSERTIONS_VAR).is_some(),
        }
    }

    pub fn resolve(&self) -> Result<BuildPlan, GeneratorError> {
        if let Some(dir) = &self.assets_dir {
            if dir.is_empty() {
                return Err(GeneratorError::EmptyAssetsDir);
            }
            let (assets, rerun_files) = Manifest::load_dir(Path::new(dir))?;
            return Ok(BuildPlan::Embedded {
                assets,
                rerun_files,
            });
        }
        if self.debug_assertions {
            let assets = DebugFixture::build()?;
            return Ok(BuildPlan::Embedded {
                assets,
                rerun_files: Vec::new(),
            });
        }
        Ok(BuildPlan::Unbundled)
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum BuildPlan {
    Embedded {
        assets: Vec<PreparedAsset>,
        rerun_files: Vec<String>,
    },
    Unbundled,
}

impl BuildPlan {
    pub fn write_to(&self, out_dir: &Path) -> Result<Vec<String>, GeneratorError> {
        let assets_out = out_dir.join("assets");
        if assets_out.exists() {
            fs::remove_dir_all(&assets_out).map_err(|source| GeneratorError::WriteOutput {
                path: assets_out.clone(),
                source,
            })?;
        }

        if let Self::Embedded { assets, .. } = self {
            fs::create_dir_all(&assets_out).map_err(|source| GeneratorError::WriteOutput {
                path: assets_out.clone(),
                source,
            })?;
            for (index, asset) in assets.iter().enumerate() {
                let dest = assets_out.join(format!("asset_{index}.zst"));
                fs::write(&dest, &asset.zstd_bytes)
                    .map_err(|source| GeneratorError::WriteOutput { path: dest, source })?;
            }
        }

        let generated_path = out_dir.join("generated_assets.rs");
        fs::write(&generated_path, self.render_rust()).map_err(|source| {
            GeneratorError::WriteOutput {
                path: generated_path,
                source,
            }
        })?;

        Ok(self.cargo_directives())
    }

    fn render_rust(&self) -> String {
        match self {
            Self::Unbundled => {
                "const EMBEDDED: bool = false;\n\nstatic ASSETS: [taipe_web::Asset; 0] = [];\n"
                    .to_owned()
            }
            Self::Embedded { assets, .. } => {
                let mut out = String::new();
                let _ = writeln!(out, "const EMBEDDED: bool = true;");
                let _ = writeln!(out);
                let _ = writeln!(
                    out,
                    "static ASSETS: [taipe_web::Asset; {}] = [",
                    assets.len()
                );
                for (index, asset) in assets.iter().enumerate() {
                    let _ = writeln!(out, "    taipe_web::Asset::from_static(");
                    let _ = writeln!(out, "        {:?},", asset.path);
                    let _ = writeln!(out, "        {:?},", asset.content_type);
                    let _ = writeln!(out, "        {:?},", asset.cache_control);
                    let _ = writeln!(out, "        {:?},", asset.etag_zstd);
                    let _ = writeln!(out, "        {:?},", asset.etag_identity);
                    let _ = writeln!(
                        out,
                        "        {},",
                        PreparedAsset::format_usize_literal(asset.uncompressed_len)
                    );
                    let _ = writeln!(
                        out,
                        "        include_bytes!(concat!(env!(\"OUT_DIR\"), \"/assets/asset_{index}.zst\")),"
                    );
                    let _ = writeln!(out, "    ),");
                }
                let _ = writeln!(out, "];");
                out
            }
        }
    }

    fn cargo_directives(&self) -> Vec<String> {
        let mut directives = vec![format!(
            "cargo::rerun-if-env-changed={}",
            BuildInput::ENV_VAR
        )];
        if let Self::Embedded { rerun_files, .. } = self {
            for path in rerun_files {
                directives.push(format!("cargo::rerun-if-changed={path}"));
            }
        }
        directives
    }
}
