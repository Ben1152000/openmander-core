//! Download cache for block-data source files.
//!
//! Files live under `<root>/<subdir>/<file name>`, where the root is `SourceOptions::cache_dir`,
//! else `$OPENMANDER_CACHE`, else `~/.cache/openmander/sources`. Next to each file a
//! `<file>.meta` holds the server's `Last-Modified` (or `ETag`) from when it was downloaded,
//! so a refresh only downloads again when the server's copy has changed.

use std::{fs::File, io::Write, path::{Path, PathBuf}, time::Duration};

use anyhow::{Context, Result, anyhow};
use reqwest::{blocking::{Client, Response}, header};
use sha2::{Digest, Sha256};

use super::SourceOptions;

/// The cache root for `opts`.
pub(crate) fn cache_root(opts: &SourceOptions) -> Result<PathBuf> {
    if let Some(dir) = &opts.cache_dir { return Ok(dir.clone()) }
    if let Some(dir) = std::env::var_os("OPENMANDER_CACHE") { return Ok(PathBuf::from(dir)) }
    let home = std::env::var_os("HOME").or_else(|| std::env::var_os("USERPROFILE"))
        .ok_or_else(|| anyhow!("no cache directory: set SourceOptions::cache_dir or OPENMANDER_CACHE"))?;
    Ok(PathBuf::from(home).join(".cache").join("openmander").join("sources"))
}

fn client() -> Result<Client> {
    Ok(Client::builder()
        .user_agent("openmander (+https://github.com/Ben1152000/openmander-core)")
        .timeout(Duration::from_secs(600))
        .build()?)
}

/// The server's validator for a response: `Last-Modified`, else `ETag`.
fn validator(resp: &Response) -> Option<String> {
    [header::LAST_MODIFIED, header::ETAG].iter()
        .find_map(|h| resp.headers().get(h))
        .and_then(|v| v.to_str().ok())
        .map(str::to_string)
}

fn meta_path(file: &Path) -> PathBuf {
    let mut name = file.file_name().unwrap_or_default().to_os_string();
    name.push(".meta");
    file.with_file_name(name)
}

/// Return a local copy of `url` under `<cache root>/<subdir>/`, downloading it if it is
/// missing, or (with `opts.refresh`) if the server reports a different version than the
/// one cached. A server that gives no `Last-Modified`/`ETag` is always re-downloaded on
/// refresh.
pub(crate) fn fetch(url: &str, subdir: &str, opts: &SourceOptions) -> Result<PathBuf> {
    let file_name = url.rsplit('/').next().filter(|s| !s.is_empty())
        .ok_or_else(|| anyhow!("can't take a file name from URL {url}"))?;
    let dest = cache_root(opts)?.join(subdir).join(file_name);
    let meta = meta_path(&dest);

    if dest.exists() {
        if !opts.refresh {
            if opts.verbose > 0 { eprintln!("[sources] cached: {}", dest.display()) }
            return Ok(dest);
        }
        // Probe the server's version with a one-byte range request (HEAD is unreliable
        // on some hosts).
        let cached = std::fs::read_to_string(&meta).ok();
        let probe = client()?.get(url).header(header::RANGE, "bytes=0-0").send()
            .with_context(|| format!("GET {url}"))?
            .error_for_status()
            .with_context(|| format!("GET {url} returned an error status"))?;
        if let (Some(server), Some(cached)) = (validator(&probe), cached)
            && server == cached.trim()
        {
            if opts.verbose > 0 { eprintln!("[sources] up to date: {}", dest.display()) }
            return Ok(dest);
        }
    }

    eprintln!("[sources] downloading {url}");
    let dir = dest.parent().expect("cache path has a parent");
    std::fs::create_dir_all(dir).with_context(|| format!("create {}", dir.display()))?;
    let mut resp = client()?.get(url).send()
        .with_context(|| format!("GET {url}"))?
        .error_for_status()
        .with_context(|| format!("GET {url} returned an error status"))?;
    let version = validator(&resp);

    let mut tmp = tempfile::NamedTempFile::new_in(dir).context("create temp file")?;
    std::io::copy(&mut resp, &mut tmp).with_context(|| format!("download {url}"))?;
    tmp.as_file().sync_all().ok();
    tmp.persist(&dest).with_context(|| format!("write {}", dest.display()))?;

    match version {
        Some(v) => File::create(&meta)?.write_all(v.as_bytes())?,
        None => { let _ = std::fs::remove_file(&meta); }
    }
    Ok(dest)
}

/// SHA-256 of a file, hex encoded.
pub(crate) fn sha256_file(path: &Path) -> Result<String> {
    let mut hasher = Sha256::new();
    let mut file = File::open(path).with_context(|| format!("open {}", path.display()))?;
    std::io::copy(&mut file, &mut hasher)?;
    Ok(hex::encode(hasher.finalize()))
}

/// Expand a leading `~` and resolve a relative path against `base`.
pub(crate) fn resolve_path(path: &Path, base: Option<&Path>) -> PathBuf {
    let expanded = match path.strip_prefix("~") {
        Ok(rest) => std::env::var_os("HOME").map(|h| PathBuf::from(h).join(rest)),
        Err(_) => None,
    }.unwrap_or_else(|| path.to_path_buf());
    match base {
        Some(base) if expanded.is_relative() => base.join(expanded),
        _ => expanded,
    }
}

/// Run `f` on a reader over a CSV file, or over a CSV member of a `.zip` file.
/// With no `member`, a zip must contain exactly one `.csv` (or one whose name equals
/// `preferred`, if given).
pub(crate) fn with_csv_reader<T>(
    path: &Path,
    member: Option<&str>,
    preferred: Option<&str>,
    f: impl FnOnce(&mut dyn std::io::Read) -> Result<T>,
) -> Result<T> {
    let file = File::open(path).with_context(|| format!("open {}", path.display()))?;
    let is_zip = path.extension().is_some_and(|e| e.eq_ignore_ascii_case("zip"));
    if !is_zip {
        let mut reader = std::io::BufReader::new(file);
        return f(&mut reader);
    }

    let mut archive = zip::ZipArchive::new(file)
        .with_context(|| format!("read zip {}", path.display()))?;
    let csvs: Vec<String> = archive.file_names()
        .filter(|n| n.to_ascii_lowercase().ends_with(".csv"))
        .map(str::to_string)
        .collect();
    let basename = |n: &str| n.rsplit('/').next().unwrap_or(n).to_string();
    let name = match member {
        Some(m) => csvs.iter().find(|n| *n == m || basename(n) == m).cloned()
            .ok_or_else(|| anyhow!("{} has no member {m:?} (CSV members: {csvs:?})", path.display()))?,
        None => match preferred.and_then(|p| csvs.iter().find(|n| basename(n).eq_ignore_ascii_case(p))) {
            Some(n) => n.clone(),
            None if csvs.len() == 1 => csvs[0].clone(),
            None => return Err(anyhow!(
                "{} has {} CSV members; set `member` to pick one: {csvs:?}", path.display(), csvs.len()
            )),
        },
    };
    let mut entry = archive.by_name(&name)?;
    f(&mut entry)
}
