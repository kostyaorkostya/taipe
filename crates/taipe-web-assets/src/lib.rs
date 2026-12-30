//! Embedded static web UI assets.

use taipe_web::AssetBundle;

#[cfg(test)]
mod generator;

include!(concat!(env!("OUT_DIR"), "/generated_assets.rs"));

/// Reports whether this build embeds a web UI asset bundle.
///
/// Always `true` when `TAIPE_WEB_ASSETS_DIR` is set or in debug builds;
/// `false` in release builds without `TAIPE_WEB_ASSETS_DIR`.
pub const fn is_embedded() -> bool {
    EMBEDDED
}

/// Returns the static asset bundle embedded into this binary.
///
/// Returns an empty [`AssetBundle`] when [`is_embedded`] is `false`.
pub const fn bundle() -> AssetBundle {
    AssetBundle::from_static(&ASSETS)
}

#[cfg(test)]
mod tests {
    use std::ffi::OsString;
    use std::fs;
    use std::io::Write as _;
    use std::path::Path;

    use serde_json::{Value, json};
    use tempfile::TempDir;

    use super::generator::{
        BuildInput, BuildPlan, DebugFixture, GeneratorError, Manifest, ManifestEntry,
    };
    use super::{bundle, is_embedded};
    use taipe_web::{AssetBundle, HttpConfig, HttpEvent, HttpServer};

    fn compress(raw: &[u8]) -> Vec<u8> {
        zstd::bulk::compress(raw, DebugFixture::ZSTD_LEVEL).unwrap()
    }

    fn compress_streamed_without_content_size(raw: &[u8]) -> Vec<u8> {
        let mut encoder = zstd::stream::write::Encoder::new(Vec::new(), 3).unwrap();
        encoder.write_all(raw).unwrap();
        encoder.finish().unwrap()
    }

    fn write_manifest(dir: &Path, value: &Value) {
        fs::write(
            dir.join(Manifest::FILE_NAME),
            serde_json::to_vec_pretty(value).unwrap(),
        )
        .unwrap();
    }

    fn entry_json(
        path: &str,
        file: &str,
        content_type: &str,
        cache_control: &str,
        etag_zstd: &str,
        etag_identity: &str,
        uncompressed_len: u64,
    ) -> Value {
        json!({
            "path": path,
            "file": file,
            "content_type": content_type,
            "cache_control": cache_control,
            "etag_zstd": etag_zstd,
            "etag_identity": etag_identity,
            "uncompressed_len": uncompressed_len,
        })
    }

    fn make_synthetic_dir(entries: &[(&str, &str, &str, &str, &[u8])]) -> TempDir {
        let dir = TempDir::new().unwrap();
        let mut manifest_entries = Vec::with_capacity(entries.len());
        for (path, file, content_type, cache_control, raw) in entries {
            let zst = compress(raw);
            let file_path = dir.path().join(file);
            if let Some(parent) = file_path.parent() {
                fs::create_dir_all(parent).unwrap();
            }
            fs::write(&file_path, &zst).unwrap();
            let tag = hex::encode(&blake3::hash(raw).as_bytes()[..8]);
            manifest_entries.push(entry_json(
                path,
                file,
                content_type,
                cache_control,
                &format!("\"{tag}-zstd\""),
                &format!("\"{tag}\""),
                raw.len() as u64,
            ));
        }
        write_manifest(
            dir.path(),
            &json!({
                "version": 1,
                "assets": manifest_entries,
            }),
        );
        dir
    }

    fn drain_response(server: &mut HttpServer, assets: &AssetBundle) -> Vec<u8> {
        let mut resp = Vec::new();
        loop {
            let chunk = server.poll_output(assets);
            if chunk.is_empty() {
                break;
            }
            resp.extend_from_slice(chunk);
            let len = chunk.len();
            server.consume_output(len, assets);
        }
        resp
    }

    #[test]
    fn from_env_reads_assets_dir_and_debug_assertions() {
        let unset_release = BuildInput::from_env(|_| None);
        assert_eq!(unset_release.assets_dir, None);
        assert!(!unset_release.debug_assertions);

        let debug_only = BuildInput::from_env(|name| {
            (name == BuildInput::CARGO_DEBUG_ASSERTIONS_VAR).then(OsString::new)
        });
        assert_eq!(debug_only.assets_dir, None);
        assert!(debug_only.debug_assertions);

        let with_dir = BuildInput::from_env(|name| {
            (name == BuildInput::ENV_VAR).then(|| OsString::from("/tmp/assets"))
        });
        assert_eq!(with_dir.assets_dir, Some(OsString::from("/tmp/assets")));
        assert!(!with_dir.debug_assertions);
    }

    #[test]
    fn compiled_debug_default_embeds_valid_dummy_fixture() {
        if option_env!("TAIPE_WEB_ASSETS_DIR").is_some() {
            assert!(is_embedded());
            assert!(bundle().get("/").is_some());
            return;
        }
        if !cfg!(debug_assertions) {
            assert!(!is_embedded());
            assert!(bundle().is_empty());
            return;
        }
        assert!(is_embedded());

        let assets = bundle();
        assert_eq!(assets.len(), 4);

        let expected = [
            ("/", "text/html; charset=utf-8", "no-cache"),
            (
                "/assets/app.css",
                "text/css; charset=utf-8",
                "public, max-age=31536000, immutable",
            ),
            (
                "/assets/app.js",
                "text/javascript; charset=utf-8",
                "public, max-age=31536000, immutable",
            ),
            (
                "/assets/app.wasm",
                "application/wasm",
                "public, max-age=31536000, immutable",
            ),
        ];

        let mut total_zstd_bytes = 0usize;
        for (path, content_type, cache_control) in expected {
            let asset = assets.get(path).expect("dummy route present");
            assert_eq!(asset.content_type(), content_type);
            assert_eq!(asset.cache_control(), cache_control);
            assert_ne!(asset.etag_zstd(), asset.etag_identity());
            assert!(asset.etag_zstd().starts_with('"') && asset.etag_zstd().ends_with("-zstd\""));
            assert!(
                asset.etag_identity().starts_with('"')
                    && asset.etag_identity().ends_with('"')
                    && !asset.etag_identity().ends_with("-zstd\"")
            );
            total_zstd_bytes += asset.zstd_bytes().len();

            let identity = asset.identity_bytes().unwrap();
            assert_eq!(identity.len(), asset.uncompressed_len());
            let roundtrip =
                zstd::bulk::decompress(asset.zstd_bytes(), asset.uncompressed_len()).unwrap();
            assert_eq!(roundtrip.as_slice(), identity);
        }

        assert!(
            total_zstd_bytes <= 600,
            "dummy fixture compressed size grew unexpectedly: {total_zstd_bytes} bytes"
        );
        assert_eq!(
            assets
                .get("/assets/app.wasm")
                .unwrap()
                .identity_bytes()
                .unwrap(),
            b"\0asm\x01\0\0\0"
        );

        let first_bundle = bundle();
        let second_bundle = bundle();
        let first = first_bundle.get("/").unwrap().identity_bytes().unwrap();
        let second = second_bundle.get("/").unwrap().identity_bytes().unwrap();
        assert!(std::ptr::eq(first.as_ptr(), second.as_ptr()));
    }

    #[test]
    fn compiled_bundle_serves_through_http_server_in_zstd_and_identity() {
        if !is_embedded() {
            assert!(bundle().is_empty());
            return;
        }
        let assets = bundle();
        let index = assets.get("/").unwrap();
        let config = HttpConfig::default();

        let mut zstd_srv = HttpServer::new();
        let ev = zstd_srv.push_input(
            b"GET / HTTP/1.1\r\nHost: taipe.example\r\nAccept-Encoding: zstd\r\n\r\n",
            &config,
            &assets,
            false,
        );
        assert_eq!(
            ev,
            HttpEvent::Response {
                status: 200,
                origin_rejected: false,
            }
        );
        let zstd_resp = drain_response(&mut zstd_srv, &assets);
        let split = zstd_resp.windows(4).position(|w| w == b"\r\n\r\n").unwrap();
        let head = std::str::from_utf8(&zstd_resp[..split]).unwrap();
        assert!(head.contains("Content-Encoding: zstd\r\n"));
        assert!(head.contains(&format!("ETag: {}\r\n", index.etag_zstd())));
        assert_eq!(&zstd_resp[split + 4..], index.zstd_bytes());

        let mut id_srv = HttpServer::new();
        let ev = id_srv.push_input(
            b"GET / HTTP/1.1\r\nHost: taipe.example\r\n\r\n",
            &config,
            &assets,
            false,
        );
        assert_eq!(
            ev,
            HttpEvent::Response {
                status: 200,
                origin_rejected: false,
            }
        );
        let id_resp = drain_response(&mut id_srv, &assets);
        let split = id_resp.windows(4).position(|w| w == b"\r\n\r\n").unwrap();
        let head = std::str::from_utf8(&id_resp[..split]).unwrap();
        assert!(!head.contains("Content-Encoding:"));
        assert!(head.contains(&format!("ETag: {}\r\n", index.etag_identity())));
        assert_eq!(&id_resp[split + 4..], index.identity_bytes().unwrap());
    }

    fn expected_synthetic_rust(tag_idx: &str, tag_js: &str, tag_css: &str) -> String {
        format!(
            "\
const EMBEDDED: bool = true;

static ASSETS: [taipe_web::Asset; 3] = [
    taipe_web::Asset::from_static(
        \"/\",
        \"text/html; charset=utf-8\",
        \"no-cache\",
        \"\\\"{tag_idx}-zstd\\\"\",
        \"\\\"{tag_idx}\\\"\",
        36,
        include_bytes!(concat!(env!(\"OUT_DIR\"), \"/assets/asset_0.zst\")),
    ),
    taipe_web::Asset::from_static(
        \"/assets/app.1234.js\",
        \"text/javascript; charset=utf-8\",
        \"public, max-age=31536000, immutable\",
        \"\\\"{tag_js}-zstd\\\"\",
        \"\\\"{tag_js}\\\"\",
        12_345,
        include_bytes!(concat!(env!(\"OUT_DIR\"), \"/assets/asset_1.zst\")),
    ),
    taipe_web::Asset::from_static(
        \"/assets/empty.css\",
        \"text/css; charset=utf-8\",
        \"public, max-age=31536000, immutable\",
        \"\\\"{tag_css}-zstd\\\"\",
        \"\\\"{tag_css}\\\"\",
        0,
        include_bytes!(concat!(env!(\"OUT_DIR\"), \"/assets/asset_2.zst\")),
    ),
];
"
        )
    }

    #[test]
    fn manifest_loading_codegen_and_determinism_across_dirs_and_entry_orders() {
        let large_js = vec![b'a'; 12_345];
        let entries = [
            (
                "/assets/app.1234.js",
                "app.1234.js.zst",
                "text/javascript; charset=utf-8",
                "public, max-age=31536000, immutable",
                large_js.as_slice(),
            ),
            (
                "/",
                "index.html.zst",
                "text/html; charset=utf-8",
                "no-cache",
                b"<!doctype html><title>custom</title>".as_slice(),
            ),
            (
                "/assets/empty.css",
                "sub/empty.css.zst",
                "text/css; charset=utf-8",
                "public, max-age=31536000, immutable",
                b"".as_slice(),
            ),
        ];
        let dir_a = make_synthetic_dir(&entries);
        let dir_b = make_synthetic_dir(&[entries[2], entries[1], entries[0]]);
        let out_a = TempDir::new().unwrap();
        let out_b = TempDir::new().unwrap();

        let directives_a = BuildInput {
            assets_dir: Some(dir_a.path().as_os_str().to_owned()),
            debug_assertions: false,
        }
        .resolve()
        .unwrap()
        .write_to(out_a.path())
        .unwrap();

        BuildInput {
            assets_dir: Some(dir_b.path().as_os_str().to_owned()),
            debug_assertions: false,
        }
        .resolve()
        .unwrap()
        .write_to(out_b.path())
        .unwrap();

        let rust_a = fs::read_to_string(out_a.path().join("generated_assets.rs")).unwrap();
        let rust_b = fs::read_to_string(out_b.path().join("generated_assets.rs")).unwrap();
        assert_eq!(rust_a, rust_b);
        let tag_idx = hex::encode(&blake3::hash(entries[1].4).as_bytes()[..8]);
        let tag_js = hex::encode(&blake3::hash(entries[0].4).as_bytes()[..8]);
        let tag_css = hex::encode(&blake3::hash(entries[2].4).as_bytes()[..8]);
        assert_eq!(rust_a, expected_synthetic_rust(&tag_idx, &tag_js, &tag_css));

        let abs_a = std::path::absolute(dir_a.path()).unwrap();
        assert_eq!(
            directives_a,
            vec![
                "cargo::rerun-if-env-changed=TAIPE_WEB_ASSETS_DIR".to_owned(),
                format!("cargo::rerun-if-changed={}", abs_a.display()),
                format!(
                    "cargo::rerun-if-changed={}",
                    abs_a.join("manifest.json").display()
                ),
                format!(
                    "cargo::rerun-if-changed={}",
                    abs_a.join("app.1234.js.zst").display()
                ),
                format!(
                    "cargo::rerun-if-changed={}",
                    abs_a.join("index.html.zst").display()
                ),
                format!(
                    "cargo::rerun-if-changed={}",
                    abs_a.join("sub/empty.css.zst").display()
                ),
            ]
        );

        assert_eq!(
            zstd::bulk::decompress(
                &fs::read(out_a.path().join("assets/asset_0.zst")).unwrap(),
                36
            )
            .unwrap(),
            b"<!doctype html><title>custom</title>"
        );
        assert_eq!(
            zstd::bulk::decompress(
                &fs::read(out_a.path().join("assets/asset_1.zst")).unwrap(),
                large_js.len()
            )
            .unwrap(),
            large_js
        );
        assert_eq!(
            zstd::bulk::decompress(
                &fs::read(out_a.path().join("assets/asset_2.zst")).unwrap(),
                0
            )
            .unwrap(),
            b""
        );
    }

    #[test]
    fn shared_file_emits_deduplicated_rerun_directive_and_formats_large_lengths() {
        let dir = TempDir::new().unwrap();
        let payload_1m = vec![b'x'; 1_000_000];
        let payload_100k = vec![b'y'; 100_000];
        fs::write(dir.path().join("shared.zst"), compress(&payload_1m)).unwrap();
        fs::write(dir.path().join("sixdigit.zst"), compress(&payload_100k)).unwrap();
        write_manifest(
            dir.path(),
            &json!({
                "version": 1,
                "assets": [
                    entry_json("/", "shared.zst", "text/html", "no-cache", "\"a-z\"", "\"a\"", 1_000_000),
                    entry_json("/assets/mirror.html", "shared.zst", "text/html", "no-cache", "\"b-z\"", "\"b\"", 1_000_000),
                    entry_json("/assets/six.js", "sixdigit.zst", "text/javascript", "no-cache", "\"c-z\"", "\"c\"", 100_000),
                ],
            }),
        );
        let out = TempDir::new().unwrap();
        let directives = BuildInput {
            assets_dir: Some(dir.path().as_os_str().to_owned()),
            debug_assertions: true,
        }
        .resolve()
        .unwrap()
        .write_to(out.path())
        .unwrap();
        let abs = std::path::absolute(dir.path()).unwrap();
        assert_eq!(
            directives,
            vec![
                "cargo::rerun-if-env-changed=TAIPE_WEB_ASSETS_DIR".to_owned(),
                format!("cargo::rerun-if-changed={}", abs.display()),
                format!(
                    "cargo::rerun-if-changed={}",
                    abs.join("manifest.json").display()
                ),
                format!(
                    "cargo::rerun-if-changed={}",
                    abs.join("shared.zst").display()
                ),
                format!(
                    "cargo::rerun-if-changed={}",
                    abs.join("sixdigit.zst").display()
                ),
            ]
        );
        let generated = fs::read_to_string(out.path().join("generated_assets.rs")).unwrap();
        assert!(generated.contains("\n        1_000_000,\n"));
        assert!(generated.contains("\n        100_000,\n"));
    }

    #[cfg(unix)]
    #[test]
    fn symlinked_assets_dir_emits_uncanonicalized_symlink_paths() {
        use std::os::unix::fs::symlink;

        let target = make_synthetic_dir(&[(
            "/",
            "index.html.zst",
            "text/html; charset=utf-8",
            "no-cache",
            b"ok",
        )]);
        let holder = TempDir::new().unwrap();
        let link = holder.path().join("result");
        symlink(target.path(), &link).unwrap();

        let out = TempDir::new().unwrap();
        let link_with_slash = format!("{}/", link.display());
        let directives = BuildInput {
            assets_dir: Some(OsString::from(link_with_slash)),
            debug_assertions: false,
        }
        .resolve()
        .unwrap()
        .write_to(out.path())
        .unwrap();

        let abs_link = std::path::absolute(&link).unwrap();
        assert_eq!(
            directives,
            vec![
                "cargo::rerun-if-env-changed=TAIPE_WEB_ASSETS_DIR".to_owned(),
                format!("cargo::rerun-if-changed={}", abs_link.display()),
                format!(
                    "cargo::rerun-if-changed={}",
                    abs_link.join("manifest.json").display()
                ),
                format!(
                    "cargo::rerun-if-changed={}",
                    abs_link.join("index.html.zst").display()
                ),
            ]
        );
        let canonical_target = fs::canonicalize(target.path()).unwrap();
        for directive in &directives {
            assert!(
                !directive.contains(&canonical_target.display().to_string()),
                "directive unexpectedly canonicalized symlink target: {directive}"
            );
        }

        let parent_real = TempDir::new().unwrap();
        let bundle_real = parent_real.path().join("bundle");
        fs::create_dir(&bundle_real).unwrap();
        fs::write(bundle_real.join("index.html.zst"), compress(b"hi")).unwrap();
        write_manifest(
            &bundle_real,
            &json!({
                "version": 1,
                "assets": [entry_json("/", "index.html.zst", "text/html", "no-cache", "\"a-z\"", "\"a\"", 2)],
            }),
        );
        let parent_link = holder.path().join("env");
        symlink(parent_real.path(), &parent_link).unwrap();
        let nested_dir = parent_link.join("bundle");
        let nested_out = TempDir::new().unwrap();
        let nested_directives = BuildInput {
            assets_dir: Some(nested_dir.as_os_str().to_owned()),
            debug_assertions: false,
        }
        .resolve()
        .unwrap()
        .write_to(nested_out.path())
        .unwrap();
        let abs_parent_link = std::path::absolute(&parent_link).unwrap();
        let abs_nested = std::path::absolute(&nested_dir).unwrap();
        assert_eq!(
            nested_directives,
            vec![
                "cargo::rerun-if-env-changed=TAIPE_WEB_ASSETS_DIR".to_owned(),
                format!("cargo::rerun-if-changed={}", abs_parent_link.display()),
                format!("cargo::rerun-if-changed={}", abs_nested.display()),
                format!(
                    "cargo::rerun-if-changed={}",
                    abs_nested.join("manifest.json").display()
                ),
                format!(
                    "cargo::rerun-if-changed={}",
                    abs_nested.join("index.html.zst").display()
                ),
            ]
        );
    }

    #[cfg(unix)]
    #[test]
    fn rejects_non_utf8_and_newline_assets_dir_paths() {
        use std::ffi::OsStr;
        use std::os::unix::ffi::OsStrExt;

        let root = TempDir::new().unwrap();
        let bad_utf8_dir = root.path().join(OsStr::from_bytes(b"assets-\xff"));
        fs::create_dir(&bad_utf8_dir).unwrap();
        fs::write(bad_utf8_dir.join("index.zst"), compress(b"hi")).unwrap();
        write_manifest(
            &bad_utf8_dir,
            &json!({
                "version": 1,
                "assets": [entry_json("/", "index.zst", "text/html", "no-cache", "\"a-z\"", "\"a\"", 2)],
            }),
        );
        assert!(matches!(
            Manifest::load_dir(&bad_utf8_dir).unwrap_err(),
            GeneratorError::NonUtf8Path(_)
        ));

        for name in ["dir\nwith-lf", "dir\rwith-cr"] {
            let nl_dir = root.path().join(name);
            fs::create_dir(&nl_dir).unwrap();
            fs::write(nl_dir.join("index.zst"), compress(b"hi")).unwrap();
            write_manifest(
                &nl_dir,
                &json!({
                    "version": 1,
                    "assets": [entry_json("/", "index.zst", "text/html", "no-cache", "\"a-z\"", "\"a\"", 2)],
                }),
            );
            assert!(
                matches!(
                    Manifest::load_dir(&nl_dir).unwrap_err(),
                    GeneratorError::NewlineInPath(_)
                ),
                "dir name {name:?} should be rejected"
            );
        }

        let trailing_space_dir = root.path().join("dir-space ");
        fs::create_dir(&trailing_space_dir).unwrap();
        fs::write(trailing_space_dir.join("index.zst"), compress(b"hi")).unwrap();
        write_manifest(
            &trailing_space_dir,
            &json!({
                "version": 1,
                "assets": [entry_json("/", "index.zst", "text/html", "no-cache", "\"a-z\"", "\"a\"", 2)],
            }),
        );
        assert!(matches!(
            Manifest::load_dir(&trailing_space_dir).unwrap_err(),
            GeneratorError::UntrimmedPath(_)
        ));
    }

    #[test]
    fn accepts_streamed_zstd_without_content_size_header_when_length_matches() {
        let dir = TempDir::new().unwrap();
        let raw = b"streamed html payload";
        fs::write(
            dir.path().join("index.zst"),
            compress_streamed_without_content_size(raw),
        )
        .unwrap();
        write_manifest(
            dir.path(),
            &json!({
                "version": 1,
                "assets": [entry_json(
                    "/",
                    "index.zst",
                    "text/html; charset=utf-8",
                    "no-cache",
                    "\"s-zstd\"",
                    "\"s\"",
                    raw.len() as u64,
                )],
            }),
        );
        let (assets, _) = Manifest::load_dir(dir.path()).unwrap();
        assert_eq!(assets.len(), 1);
        assert_eq!(
            zstd::bulk::decompress(&assets[0].zstd_bytes, assets[0].uncompressed_len).unwrap(),
            raw
        );
    }

    #[test]
    fn release_unbundled_and_debug_default_mode_selection() {
        let release_out = TempDir::new().unwrap();
        fs::create_dir_all(release_out.path().join("assets")).unwrap();
        fs::write(release_out.path().join("assets/stale.zst"), b"stale").unwrap();

        let release_plan = BuildInput {
            assets_dir: None,
            debug_assertions: false,
        }
        .resolve()
        .unwrap();
        assert_eq!(release_plan, BuildPlan::Unbundled);

        let release_directives = release_plan.write_to(release_out.path()).unwrap();
        assert_eq!(
            release_directives,
            vec!["cargo::rerun-if-env-changed=TAIPE_WEB_ASSETS_DIR"]
        );
        assert!(!release_out.path().join("assets").exists());
        assert_eq!(
            fs::read_to_string(release_out.path().join("generated_assets.rs")).unwrap(),
            "const EMBEDDED: bool = false;\n\nstatic ASSETS: [taipe_web::Asset; 0] = [];\n"
        );

        let debug_out_1 = TempDir::new().unwrap();
        let debug_out_2 = TempDir::new().unwrap();
        let debug_plan = BuildInput {
            assets_dir: None,
            debug_assertions: true,
        }
        .resolve()
        .unwrap();
        let BuildPlan::Embedded {
            assets,
            rerun_files,
        } = &debug_plan
        else {
            panic!("expected debug default to embed dummy fixture");
        };
        assert_eq!(rerun_files.len(), 0);
        assert_eq!(assets.len(), 4);
        let routes: Vec<&str> = assets.iter().map(|a| a.path.as_str()).collect();
        assert_eq!(
            routes,
            vec!["/", "/assets/app.css", "/assets/app.js", "/assets/app.wasm"]
        );
        let total_zstd: usize = assets.iter().map(|a| a.zstd_bytes.len()).sum();
        assert!(total_zstd <= 600);

        let d1 = debug_plan.write_to(debug_out_1.path()).unwrap();
        let d2 = debug_plan.write_to(debug_out_2.path()).unwrap();
        assert_eq!(d1, vec!["cargo::rerun-if-env-changed=TAIPE_WEB_ASSETS_DIR"]);
        assert_eq!(d1, d2);
        assert_eq!(
            fs::read_to_string(debug_out_1.path().join("generated_assets.rs")).unwrap(),
            fs::read_to_string(debug_out_2.path().join("generated_assets.rs")).unwrap()
        );
        for index in 0..4 {
            assert_eq!(
                fs::read(debug_out_1.path().join(format!("assets/asset_{index}.zst"))).unwrap(),
                fs::read(debug_out_2.path().join(format!("assets/asset_{index}.zst"))).unwrap(),
            );
        }

        let synthetic = make_synthetic_dir(&[(
            "/",
            "index.html.zst",
            "text/html; charset=utf-8",
            "no-cache",
            b"ok",
        )]);
        let embedded_out = TempDir::new().unwrap();
        BuildInput {
            assets_dir: Some(synthetic.path().as_os_str().to_owned()),
            debug_assertions: false,
        }
        .resolve()
        .unwrap()
        .write_to(embedded_out.path())
        .unwrap();
        let rs = fs::read_to_string(embedded_out.path().join("generated_assets.rs")).unwrap();
        assert!(rs.contains("const EMBEDDED: bool = true;"));
    }

    #[test]
    fn rejects_empty_missing_and_corrupt_manifests() {
        let err = BuildInput {
            assets_dir: Some(OsString::new()),
            debug_assertions: true,
        }
        .resolve()
        .unwrap_err();
        assert!(matches!(err, GeneratorError::EmptyAssetsDir));

        let missing_dir = TempDir::new().unwrap();
        let nonexistent = missing_dir.path().join("does-not-exist");
        let err = BuildInput {
            assets_dir: Some(nonexistent.into_os_string()),
            debug_assertions: true,
        }
        .resolve()
        .unwrap_err();
        assert!(matches!(err, GeneratorError::ReadAssetsDir { .. }));

        let file_as_dir = TempDir::new().unwrap();
        let regular_file = file_as_dir.path().join("not-a-dir");
        fs::write(&regular_file, b"file").unwrap();
        let err = Manifest::load_dir(&regular_file).unwrap_err();
        assert!(matches!(err, GeneratorError::ReadAssetsDir { .. }));

        let no_manifest = TempDir::new().unwrap();
        let err = Manifest::load_dir(no_manifest.path()).unwrap_err();
        assert!(matches!(err, GeneratorError::ReadManifest { .. }));

        let corrupt_json = TempDir::new().unwrap();
        fs::write(
            corrupt_json.path().join("manifest.json"),
            b"{not valid json",
        )
        .unwrap();
        let err = Manifest::load_dir(corrupt_json.path()).unwrap_err();
        assert!(matches!(err, GeneratorError::InvalidManifestJson { .. }));

        let unknown_field = TempDir::new().unwrap();
        write_manifest(
            unknown_field.path(),
            &json!({"version": 1, "assets": [], "extra": true}),
        );
        let err = Manifest::load_dir(unknown_field.path()).unwrap_err();
        assert!(matches!(err, GeneratorError::InvalidManifestJson { .. }));

        let unknown_entry_field = TempDir::new().unwrap();
        write_manifest(
            unknown_entry_field.path(),
            &json!({
                "version": 1,
                "assets": [{
                    "path": "/",
                    "file": "a.zst",
                    "content_type": "text/html",
                    "cache_control": "no-cache",
                    "etag_zstd": "\"a-z\"",
                    "etag_identity": "\"a\"",
                    "uncompressed_len": 2,
                    "unexpected": 1,
                }],
            }),
        );
        let err = Manifest::load_dir(unknown_entry_field.path()).unwrap_err();
        assert!(matches!(err, GeneratorError::InvalidManifestJson { .. }));

        let bad_version = TempDir::new().unwrap();
        write_manifest(bad_version.path(), &json!({"version": 2, "assets": []}));
        let err = Manifest::load_dir(bad_version.path()).unwrap_err();
        assert!(matches!(err, GeneratorError::UnsupportedVersion(2)));
    }

    #[test]
    fn rejects_missing_duplicate_reserved_and_malformed_routes() {
        let missing_index = TempDir::new().unwrap();
        fs::write(missing_index.path().join("a.zst"), compress(b"hi")).unwrap();
        write_manifest(
            missing_index.path(),
            &json!({
                "version": 1,
                "assets": [entry_json("/assets/a.js", "a.zst", "text/javascript", "no-cache", "\"a-z\"", "\"a\"", 2)],
            }),
        );
        assert!(matches!(
            Manifest::load_dir(missing_index.path()).unwrap_err(),
            GeneratorError::MissingIndexRoute
        ));

        let dup_route = TempDir::new().unwrap();
        fs::write(dup_route.path().join("a.zst"), compress(b"hi")).unwrap();
        write_manifest(
            dup_route.path(),
            &json!({
                "version": 1,
                "assets": [
                    entry_json("/", "a.zst", "text/html", "no-cache", "\"a-z\"", "\"a\"", 2),
                    entry_json("/", "a.zst", "text/html", "no-cache", "\"b-z\"", "\"b\"", 2),
                ],
            }),
        );
        assert!(matches!(
            Manifest::load_dir(dup_route.path()).unwrap_err(),
            GeneratorError::DuplicateRoute(ref r) if r == "/"
        ));

        let reserved_ws = TempDir::new().unwrap();
        fs::write(reserved_ws.path().join("a.zst"), compress(b"hi")).unwrap();
        write_manifest(
            reserved_ws.path(),
            &json!({
                "version": 1,
                "assets": [
                    entry_json("/", "a.zst", "text/html", "no-cache", "\"a-z\"", "\"a\"", 2),
                    entry_json("/ws", "a.zst", "text/plain", "no-cache", "\"b-z\"", "\"b\"", 2),
                ],
            }),
        );
        assert!(matches!(
            Manifest::load_dir(reserved_ws.path()).unwrap_err(),
            GeneratorError::ReservedRoute(ref r) if r == "/ws"
        ));

        for bad_route in [
            "",
            "index.html",
            "/assets/../secret",
            "/assets/./app.js",
            "/assets//app.js",
            "/assets\\app.js",
            "/assets/\x7f",
            "/assets/app.js?v=1",
            "/assets/app.js#x",
            "/assets/app js",
            "/assets/a\r\nb",
        ] {
            let dir = TempDir::new().unwrap();
            write_manifest(
                dir.path(),
                &json!({
                    "version": 1,
                    "assets": [entry_json(bad_route, "a.zst", "text/html", "no-cache", "\"a-z\"", "\"a\"", 2)],
                }),
            );
            assert!(
                matches!(
                    Manifest::load_dir(dir.path()).unwrap_err(),
                    GeneratorError::InvalidRoute(_)
                ),
                "route {bad_route:?} should be rejected"
            );
        }
    }

    #[test]
    fn rejects_path_traversal_and_invalid_asset_filenames() {
        for bad_file in [
            "",
            "../escape.zst",
            "sub/../escape.zst",
            "sub/./a.zst",
            "sub//a.zst",
            "sub/",
            "/etc/passwd",
            "./index.zst",
            ".",
            "sub\\file.zst",
            "a\nb.zst",
            "a\rb.zst",
            "a\x7fb.zst",
            "a\0b.zst",
            "a.zst ",
            " a.zst",
        ] {
            let dir = TempDir::new().unwrap();
            write_manifest(
                dir.path(),
                &json!({
                    "version": 1,
                    "assets": [entry_json("/", bad_file, "text/html", "no-cache", "\"a-z\"", "\"a\"", 2)],
                }),
            );
            assert!(
                matches!(
                    Manifest::load_dir(dir.path()).unwrap_err(),
                    GeneratorError::InvalidAssetFile(_)
                ),
                "file {bad_file:?} should be rejected"
            );
        }
    }

    #[test]
    fn rejects_invalid_headers_and_etags() {
        for (ct, cc) in [
            ("", "no-cache"),
            ("text/html\r\nX-Injected: 1", "no-cache"),
            ("text/html\x7f", "no-cache"),
            (" text/html", "no-cache"),
            ("text/html", ""),
            ("text/html", "no-cache\n"),
        ] {
            let dir = TempDir::new().unwrap();
            write_manifest(
                dir.path(),
                &json!({
                    "version": 1,
                    "assets": [entry_json("/", "a.zst", ct, cc, "\"a-z\"", "\"a\"", 2)],
                }),
            );
            assert!(matches!(
                Manifest::load_dir(dir.path()).unwrap_err(),
                GeneratorError::InvalidHeaderValue { .. }
            ));
        }

        for (ez, ei) in [
            ("unquoted-zstd", "\"id\""),
            ("\"zstd\"", "unquoted"),
            ("\"unterminated", "\"id\""),
            ("\"\"", "\"id\""),
            ("W/\"weak\"", "\"id\""),
            ("\"has space\"", "\"id\""),
            ("\"bad\"quote\"", "\"id\""),
            ("\"bad\r\n\"", "\"id\""),
            ("\"bad\x7f\"", "\"id\""),
        ] {
            let dir = TempDir::new().unwrap();
            write_manifest(
                dir.path(),
                &json!({
                    "version": 1,
                    "assets": [entry_json("/", "a.zst", "text/html", "no-cache", ez, ei, 2)],
                }),
            );
            assert!(
                matches!(
                    Manifest::load_dir(dir.path()).unwrap_err(),
                    GeneratorError::InvalidEtag { .. }
                ),
                "etags ({ez:?}, {ei:?}) should be rejected"
            );
        }

        let identical = TempDir::new().unwrap();
        write_manifest(
            identical.path(),
            &json!({
                "version": 1,
                "assets": [entry_json("/", "a.zst", "text/html", "no-cache", "\"same\"", "\"same\"", 2)],
            }),
        );
        assert!(matches!(
            Manifest::load_dir(identical.path()).unwrap_err(),
            GeneratorError::IdenticalEtags { .. }
        ));
    }

    #[test]
    fn rejects_missing_empty_corrupt_and_trailing_garbage_zstd() {
        let missing = TempDir::new().unwrap();
        write_manifest(
            missing.path(),
            &json!({
                "version": 1,
                "assets": [entry_json("/", "missing.zst", "text/html", "no-cache", "\"a-z\"", "\"a\"", 2)],
            }),
        );
        assert!(matches!(
            Manifest::load_dir(missing.path()).unwrap_err(),
            GeneratorError::ReadAssetFile { .. }
        ));

        let empty_file = TempDir::new().unwrap();
        fs::write(empty_file.path().join("empty.zst"), b"").unwrap();
        write_manifest(
            empty_file.path(),
            &json!({
                "version": 1,
                "assets": [entry_json("/", "empty.zst", "text/html", "no-cache", "\"a-z\"", "\"a\"", 0)],
            }),
        );
        assert!(matches!(
            Manifest::load_dir(empty_file.path()).unwrap_err(),
            GeneratorError::CorruptZstd { .. }
        ));

        let corrupt = TempDir::new().unwrap();
        fs::write(corrupt.path().join("bad.zst"), [0xff, 0x00, 0x12, 0x34]).unwrap();
        write_manifest(
            corrupt.path(),
            &json!({
                "version": 1,
                "assets": [entry_json("/", "bad.zst", "text/html", "no-cache", "\"a-z\"", "\"a\"", 4)],
            }),
        );
        assert!(matches!(
            Manifest::load_dir(corrupt.path()).unwrap_err(),
            GeneratorError::CorruptZstd { .. }
        ));

        let trailing = TempDir::new().unwrap();
        let mut with_garbage = compress(b"hello");
        with_garbage.extend_from_slice(b"junk");
        fs::write(trailing.path().join("trailing.zst"), &with_garbage).unwrap();
        write_manifest(
            trailing.path(),
            &json!({
                "version": 1,
                "assets": [entry_json("/", "trailing.zst", "text/html", "no-cache", "\"a-z\"", "\"a\"", 5)],
            }),
        );
        assert!(matches!(
            Manifest::load_dir(trailing.path()).unwrap_err(),
            GeneratorError::CorruptZstd { .. }
        ));
    }

    #[test]
    fn rejects_uncompressed_len_mismatches_and_oversized_declarations() {
        for declared_len in [4u64, 6u64] {
            let mismatch = TempDir::new().unwrap();
            fs::write(mismatch.path().join("index.zst"), compress(b"hello")).unwrap();
            write_manifest(
                mismatch.path(),
                &json!({
                    "version": 1,
                    "assets": [entry_json("/", "index.zst", "text/html", "no-cache", "\"a-z\"", "\"a\"", declared_len)],
                }),
            );
            assert!(
                matches!(
                    Manifest::load_dir(mismatch.path()).unwrap_err(),
                    GeneratorError::UncompressedLenMismatch {
                        expected,
                        actual: 5,
                        ..
                    } if expected == declared_len
                ),
                "expected mismatch for declared_len={declared_len}"
            );
        }

        let streamed_longer_declared = TempDir::new().unwrap();
        fs::write(
            streamed_longer_declared.path().join("stream.zst"),
            compress_streamed_without_content_size(b"hello"),
        )
        .unwrap();
        write_manifest(
            streamed_longer_declared.path(),
            &json!({
                "version": 1,
                "assets": [entry_json("/", "stream.zst", "text/html", "no-cache", "\"a-z\"", "\"a\"", 10)],
            }),
        );
        assert!(matches!(
            Manifest::load_dir(streamed_longer_declared.path()).unwrap_err(),
            GeneratorError::UncompressedLenMismatch {
                expected: 10,
                actual: 5,
                ..
            }
        ));

        let streamed_shorter_declared = TempDir::new().unwrap();
        fs::write(
            streamed_shorter_declared.path().join("stream.zst"),
            compress_streamed_without_content_size(b"hello"),
        )
        .unwrap();
        write_manifest(
            streamed_shorter_declared.path(),
            &json!({
                "version": 1,
                "assets": [entry_json("/", "stream.zst", "text/html", "no-cache", "\"a-z\"", "\"a\"", 3)],
            }),
        );
        assert!(matches!(
            Manifest::load_dir(streamed_shorter_declared.path()).unwrap_err(),
            GeneratorError::CorruptZstd { .. }
        ));

        let oversized = TempDir::new().unwrap();
        write_manifest(
            oversized.path(),
            &json!({
                "version": 1,
                "assets": [entry_json(
                    "/",
                    "huge.zst",
                    "text/html",
                    "no-cache",
                    "\"a-z\"",
                    "\"a\"",
                    (ManifestEntry::MAX_UNCOMPRESSED_LEN as u64) + 1,
                )],
            }),
        );
        assert!(matches!(
            Manifest::load_dir(oversized.path()).unwrap_err(),
            GeneratorError::UncompressedLenOutOfRange { .. }
        ));
    }
}
