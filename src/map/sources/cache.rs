//! Download cache for block-data source files.
//!
//! Files live under `<root>/<subdir>/<file name>`, where the root is `SourceOptions::cache_dir`,
//! else `$OPENMANDER_CACHE`, else `~/.cache/openmander/sources`. Next to each file a
//! `<file>.meta` holds the server's `Last-Modified` (or `ETag`) from when it was downloaded,
//! so a refresh only downloads again when the server's copy has changed.

use std::{fs::File, io::Write, path::{Path, PathBuf}, time::Duration};

use anyhow::{Context, Result, anyhow, bail};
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

const RDH_API_FILE: &str = "https://redistrictingdatahub.org/wp-json/download/file/";
const RDH_USER_VAR: &str = "RDH_USERNAME";
const RDH_PASS_VAR: &str = "RDH_PASSWORD";

/// Return a local copy of the Redistricting Data Hub file `file` (e.g.
/// `"de_2024_gen_2020_blocks_csv.zip"`), cached under `<cache root>/rdh/`.
///
/// If it is not cached (or `opts.refresh` is set and a login is available) it is
/// downloaded through the RDH API, which takes the account's username and password as
/// query parameters and needs an account approved for API access. They are read from
/// `RDH_USERNAME` / `RDH_PASSWORD` and are never printed, logged, cached, or put in
/// error messages: request errors are reported without their URL.
pub(crate) fn fetch_rdh(file: &str, opts: &SourceOptions) -> Result<PathBuf> {
    if file.is_empty() || file.contains('/') || file.contains('\\') || file.starts_with('.') {
        bail!("rdh_file must be a bare RDH file name, got {file:?}");
    }
    let dest = cache_root(opts)?.join("rdh").join(file);
    let login = match (std::env::var(RDH_USER_VAR), std::env::var(RDH_PASS_VAR)) {
        (Ok(u), Ok(p)) if !u.is_empty() && !p.is_empty() => Some((u, p)),
        _ => None,
    };

    if dest.exists() && (!opts.refresh || login.is_none()) {
        if opts.refresh {
            eprintln!("[sources] {RDH_USER_VAR}/{RDH_PASS_VAR} not set; using cached {}", dest.display());
        } else if opts.verbose > 0 {
            eprintln!("[sources] cached: {}", dest.display());
        }
        return Ok(dest);
    }
    let Some((user, pass)) = login else {
        bail!(
            "RDH file {file} is not cached and {RDH_USER_VAR}/{RDH_PASS_VAR} are not set. \
             Either set them (the account needs RDH API access) or download {file} from \
             redistrictingdatahub.org yourself and put it at {}",
            dest.display()
        );
    };

    eprintln!("[sources] downloading {file} from the Redistricting Data Hub API");
    let dir = dest.parent().expect("cache path has a parent");
    std::fs::create_dir_all(dir).with_context(|| format!("create {}", dir.display()))?;

    // `without_url` keeps the credential-bearing query string out of error messages.
    let mut resp = client()?
        .get(format!("{RDH_API_FILE}{file}"))
        .query(&[("username", user.as_str()), ("password", pass.as_str())])
        .send()
        .map_err(|e| anyhow!("RDH download of {file} failed: {}", e.without_url()))?;

    // Read the start of the body first, so a non-file answer (an error message, a login
    // page) can be reported instead of saved.
    let mut head = Vec::with_capacity(4096);
    {
        use std::io::Read;
        (&mut resp).take(4096).read_to_end(&mut head)
            .map_err(|e| anyhow!("RDH download of {file} failed while reading: {e}"))?;
    }
    let status = resp.status();
    let looks_right = if file.to_ascii_lowercase().ends_with(".zip") {
        head.starts_with(b"PK")
    } else {
        !head.is_empty()
    };
    if !status.is_success() || !looks_right {
        let content_type = resp.headers().get(header::CONTENT_TYPE)
            .and_then(|v| v.to_str().ok()).unwrap_or("none").to_string();
        // The final URL after redirects, without its query string (which may hold the login
        // or a signed token).
        let final_url = { let u = resp.url(); format!("{}{}", u.host_str().unwrap_or(""), u.path()) };
        let snippet = redact(&String::from_utf8_lossy(&head), &[&user, &pass]);
        let snippet: String = snippet.chars()
            .map(|c| if c.is_control() && c != '\n' { ' ' } else { c })
            .take(500).collect();
        if snippet.contains("rest_cannot_access") || snippet.contains("Not authorized") {
            bail!(
                "RDH refused the download of {file} (\"Not authorized\"): the username/password \
                 was rejected, or the account is not a designated RDH API user yet (email \
                 info@redistrictingdatahub.org to request API access). Until then, download \
                 {file} from redistrictingdatahub.org and put it at {}",
                dest.display()
            );
        }
        bail!(
            "RDH did not return {file} (HTTP {status}, content type {content_type}, from {final_url}). \
             This usually means the file name is wrong, the login was rejected, or the account \
             does not have RDH API access yet. Response starts with:\n{}",
            snippet.trim()
        );
    }
    drop((user, pass));

    let mut tmp = tempfile::NamedTempFile::new_in(dir).context("create temp file")?;
    tmp.write_all(&head)?;
    std::io::copy(&mut resp, &mut tmp)
        .map_err(|e| anyhow!("RDH download of {file} failed while reading: {e}"))?;
    tmp.as_file().sync_all().ok();
    tmp.persist(&dest).with_context(|| format!("write {}", dest.display()))?;
    Ok(dest)
}

/// Replace every occurrence of each secret (raw and URL-encoded) in `text` with `***`.
fn redact(text: &str, secrets: &[&str]) -> String {
    let mut out = text.to_string();
    for &secret in secrets {
        if secret.is_empty() { continue }
        let encoded: String = reqwest::Url::parse_with_params("http://x/", &[("v", secret)])
            .ok().and_then(|u| u.query().map(|q| q.trim_start_matches("v=").to_string()))
            .unwrap_or_default();
        for form in [secret.to_string(), encoded.clone(), encoded.replace('+', "%20")] {
            if !form.is_empty() { out = out.replace(&form, "***") }
        }
    }
    out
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

#[cfg(test)]
mod tests {
    #[test]
    fn redact_hides_raw_and_encoded_secrets() {
        let text = "user=me@x.org pass=a b&c url=?username=me%40x.org&password=a+b%26c or a%20b%26c";
        let out = super::redact(text, &["me@x.org", "a b&c"]);
        assert!(!out.contains("me@x.org") && !out.contains("me%40x.org"), "{out}");
        assert!(!out.contains("a b&c") && !out.contains("a+b%26c") && !out.contains("a%20b%26c"), "{out}");
    }
}
