use std::borrow::Cow;
use std::sync::OnceLock;

use thiserror::Error;

/// Failure to serve the identity representation of a compressed static asset.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Error)]
pub enum AssetError {
    #[error("failed to decompress static asset")]
    Decompress,
    #[error("decompressed static asset length did not match manifest")]
    SizeMismatch,
}

/// One embedded static asset stored as `zstd` bytes with a lazily initialized,
/// process-shared identity fallback.
#[derive(Debug)]
pub struct Asset {
    path: Cow<'static, str>,
    content_type: Cow<'static, str>,
    cache_control: Cow<'static, str>,
    etag_zstd: Cow<'static, str>,
    etag_identity: Cow<'static, str>,
    uncompressed_len: usize,
    zstd_bytes: Cow<'static, [u8]>,
    identity_cache: OnceLock<Result<Box<[u8]>, AssetError>>,
}

impl Asset {
    /// Creates an asset backed by static compile-time slices.
    ///
    /// `etag_zstd` and `etag_identity` must be quoted HTTP entity-tags
    /// (for example `"<hash>-zstd"` and `"<hash>"`).
    pub const fn from_static(
        path: &'static str,
        content_type: &'static str,
        cache_control: &'static str,
        etag_zstd: &'static str,
        etag_identity: &'static str,
        uncompressed_len: usize,
        zstd_bytes: &'static [u8],
    ) -> Self {
        Self {
            path: Cow::Borrowed(path),
            content_type: Cow::Borrowed(content_type),
            cache_control: Cow::Borrowed(cache_control),
            etag_zstd: Cow::Borrowed(etag_zstd),
            etag_identity: Cow::Borrowed(etag_identity),
            uncompressed_len,
            zstd_bytes: Cow::Borrowed(zstd_bytes),
            identity_cache: OnceLock::new(),
        }
    }

    /// Creates an asset from owned or borrowed metadata and `zstd`-compressed bytes.
    ///
    /// `etag_zstd` and `etag_identity` must be quoted HTTP entity-tags
    /// (for example `"<hash>-zstd"` and `"<hash>"`).
    pub fn new(
        path: impl Into<Cow<'static, str>>,
        content_type: impl Into<Cow<'static, str>>,
        cache_control: impl Into<Cow<'static, str>>,
        etag_zstd: impl Into<Cow<'static, str>>,
        etag_identity: impl Into<Cow<'static, str>>,
        uncompressed_len: usize,
        zstd_bytes: impl Into<Cow<'static, [u8]>>,
    ) -> Self {
        let etag_zstd = etag_zstd.into();
        let etag_identity = etag_identity.into();
        debug_assert!(Self::is_quoted_etag(&etag_zstd));
        debug_assert!(Self::is_quoted_etag(&etag_identity));
        Self {
            path: path.into(),
            content_type: content_type.into(),
            cache_control: cache_control.into(),
            etag_zstd,
            etag_identity,
            uncompressed_len,
            zstd_bytes: zstd_bytes.into(),
            identity_cache: OnceLock::new(),
        }
    }

    pub fn path(&self) -> &str {
        &self.path
    }

    pub fn content_type(&self) -> &str {
        &self.content_type
    }

    pub fn cache_control(&self) -> &str {
        &self.cache_control
    }

    pub fn etag_zstd(&self) -> &str {
        &self.etag_zstd
    }

    pub fn etag_identity(&self) -> &str {
        &self.etag_identity
    }

    pub const fn uncompressed_len(&self) -> usize {
        self.uncompressed_len
    }

    pub fn zstd_bytes(&self) -> &[u8] {
        &self.zstd_bytes
    }

    /// Returns the uncompressed identity bytes, decompressing at most once
    /// into a bounded cache verified against [`Self::uncompressed_len`].
    pub fn identity_bytes(&self) -> Result<&[u8], AssetError> {
        let cached = self.identity_cache.get_or_init(|| {
            let bytes = zstd::bulk::decompress(&self.zstd_bytes, self.uncompressed_len)
                .map_err(|_| AssetError::Decompress)?;
            if bytes.len() != self.uncompressed_len {
                return Err(AssetError::SizeMismatch);
            }
            Ok(bytes.into_boxed_slice())
        });
        match cached {
            Ok(bytes) => Ok(bytes),
            Err(err) => Err(*err),
        }
    }

    fn is_quoted_etag(etag: &str) -> bool {
        let bytes = etag.as_bytes();
        bytes.len() >= 2
            && bytes[0] == b'"'
            && bytes[bytes.len() - 1] == b'"'
            && !bytes.contains(&b'\r')
            && !bytes.contains(&b'\n')
    }
}

/// Collection of static assets served by the web server.
#[derive(Debug)]
pub struct AssetBundle {
    inner: BundleStorage,
}

#[derive(Debug)]
enum BundleStorage {
    Static(&'static [Asset]),
    Owned(Box<[Asset]>),
}

impl AssetBundle {
    pub const fn empty() -> Self {
        Self::from_static(&[])
    }

    pub const fn from_static(assets: &'static [Asset]) -> Self {
        Self {
            inner: BundleStorage::Static(assets),
        }
    }

    pub fn new(assets: Vec<Asset>) -> Self {
        Self {
            inner: BundleStorage::Owned(assets.into_boxed_slice()),
        }
    }

    pub fn as_slice(&self) -> &[Asset] {
        match &self.inner {
            BundleStorage::Static(slice) => slice,
            BundleStorage::Owned(slice) => slice,
        }
    }

    pub fn len(&self) -> usize {
        self.as_slice().len()
    }

    pub fn is_empty(&self) -> bool {
        self.as_slice().is_empty()
    }

    pub fn get(&self, path: &str) -> Option<&Asset> {
        self.as_slice().iter().find(|asset| asset.path() == path)
    }

    pub(crate) fn index_of(&self, path: &str) -> Option<usize> {
        self.as_slice()
            .iter()
            .position(|asset| asset.path() == path)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn compressed(raw: &[u8]) -> Vec<u8> {
        zstd::bulk::compress(raw, 3).unwrap()
    }

    #[test]
    fn zstd_and_cached_identity_bytes_round_trip() {
        let raw = b"<!doctype html><title>taipe</title>";
        let zst = compressed(raw);
        let asset = Asset::new(
            "/",
            "text/html; charset=utf-8",
            "no-cache",
            "\"abc-zstd\"",
            "\"abc\"",
            raw.len(),
            zst.clone(),
        );
        assert_eq!(asset.path(), "/");
        assert_eq!(asset.content_type(), "text/html; charset=utf-8");
        assert_eq!(asset.cache_control(), "no-cache");
        assert_eq!(asset.etag_zstd(), "\"abc-zstd\"");
        assert_eq!(asset.etag_identity(), "\"abc\"");
        assert_eq!(asset.uncompressed_len(), raw.len());
        assert_eq!(asset.zstd_bytes(), zst.as_slice());

        let first = asset.identity_bytes().unwrap();
        let second = asset.identity_bytes().unwrap();
        assert_eq!(first, raw);
        assert!(std::ptr::eq(first.as_ptr(), second.as_ptr()));
    }

    #[test]
    fn empty_asset_decompresses_cleanly() {
        let zst = compressed(b"");
        let asset = Asset::new(
            "/assets/empty.css",
            "text/css",
            "public, max-age=31536000, immutable",
            "\"0-zstd\"",
            "\"0\"",
            0,
            zst,
        );
        assert_eq!(asset.identity_bytes().unwrap(), b"");
    }

    #[test]
    fn identity_rejects_corrupt_bytes_and_size_mismatches() {
        let corrupt = Asset::new(
            "/",
            "text/html",
            "no-cache",
            "\"bad-zstd\"",
            "\"bad\"",
            16,
            vec![0xff, 0x00, 0x01, 0x02],
        );
        assert_eq!(corrupt.identity_bytes(), Err(AssetError::Decompress));
        assert_eq!(corrupt.identity_bytes(), Err(AssetError::Decompress));

        let raw = b"hello world";
        let zst = compressed(raw);
        let shorter = Asset::new(
            "/",
            "text/plain",
            "no-cache",
            "\"s-zstd\"",
            "\"s\"",
            raw.len() + 5,
            zst.clone(),
        );
        assert_eq!(shorter.identity_bytes(), Err(AssetError::SizeMismatch));

        let bounded = Asset::new(
            "/",
            "text/plain",
            "no-cache",
            "\"b-zstd\"",
            "\"b\"",
            raw.len() - 1,
            zst,
        );
        assert_eq!(bounded.identity_bytes(), Err(AssetError::Decompress));
    }

    #[test]
    fn bundle_lookup_supports_static_and_owned_storage() {
        static EMPTY_ZST: &[u8] = &[];
        static STATIC_ASSETS: [Asset; 1] = [Asset::from_static(
            "/",
            "text/html",
            "no-cache",
            "\"h-zstd\"",
            "\"h\"",
            0,
            EMPTY_ZST,
        )];
        let static_bundle = AssetBundle::from_static(&STATIC_ASSETS);
        assert_eq!(static_bundle.len(), 1);
        assert!(!static_bundle.is_empty());
        assert_eq!(static_bundle.get("/").unwrap().etag_identity(), "\"h\"");
        assert!(static_bundle.get("/missing").is_none());

        let owned_bundle = AssetBundle::new(vec![Asset::new(
            "/assets/app.js",
            "text/javascript",
            "public, max-age=31536000, immutable",
            "\"j-zstd\"",
            "\"j\"",
            3,
            compressed(b"1+1"),
        )]);
        assert_eq!(
            owned_bundle
                .get("/assets/app.js")
                .unwrap()
                .identity_bytes()
                .unwrap(),
            b"1+1"
        );
        assert!(AssetBundle::empty().is_empty());
    }
}
