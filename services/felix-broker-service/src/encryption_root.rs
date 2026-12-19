//! `felix-broker encryption-root`: make a root key and move every tenant key
//! to a new one.
//!
//! The control plane holds only the root's public half, so it cannot move a
//! tenant key between roots. This runs where the old root's key file is,
//! the way the broker holds it: it reads every tenant key version from the
//! control plane, reseals each one still under the old root to the new root
//! (the same key pair, only the wrap of its key-encryption key changes), and
//! puts it back with `PUT /v1/tenants/{t}/encryption-keys/{kid}`. See
//! "Rotation and re-encryption" in `docs/encryption-at-rest-design.md`.

use std::path::{Path, PathBuf};

use anyhow::{Context, Result, bail};
use base64::Engine as _;
use felix_keys::{KeyCustody, KeyId, LocalCustody, SealedTenantKey};

use crate::cluster::tenant_keys::Tenant;

const USAGE: &str = "\
usage: felix-broker encryption-root generate --out FILE
       felix-broker encryption-root rotate --from OLD_KEY --to NEW [--dry-run | --check]

generate  writes a new root key file FILE (FLKK, mode 0600) and its public
          half FILE.pub (FLKP), the file the control plane is given.

rotate    reseals every tenant key version still under the root key file
          OLD_KEY to the root NEW (its key file or its .pub file), through
          the control plane at FELIX_CONTROLPLANE_URL with the token in
          FELIX_CONTROLPLANE_TOKEN or FELIX_CONTROLPLANE_TOKEN_FILE, which
          needs node.view and tenant.manage on the cluster. Run it once
          every control-plane member holds NEW's public half and every
          broker opens keys under both roots; it refuses to start while the
          control plane seals under another root. --dry-run lists what it
          would move. --check moves nothing and exits non-zero unless no
          version is left under OLD_KEY or under any other root: run it
          before OLD_KEY is destroyed.";

/// Run `encryption-root`; `args` starts after the subcommand.
pub async fn run(args: Vec<String>) -> Result<()> {
    let mut args = args.into_iter();
    match args.next().as_deref() {
        Some("generate") => {
            let mut out = None;
            while let Some(arg) = args.next() {
                match arg.as_str() {
                    "--out" => {
                        out = Some(PathBuf::from(args.next().context("--out needs a path")?))
                    }
                    other => bail!("unknown argument {other}\n\n{USAGE}"),
                }
            }
            let out = out.with_context(|| format!("--out is required\n\n{USAGE}"))?;
            let id = generate(&out)?;
            println!(
                "root key {id}: {} (keep it secret) and {} (give it to the control plane)",
                out.display(),
                public_path(&out).display()
            );
            Ok(())
        }
        Some("rotate") => {
            let (mut from, mut to, mut dry_run, mut check) = (None, None, false, false);
            while let Some(arg) = args.next() {
                match arg.as_str() {
                    "--from" => {
                        from = Some(PathBuf::from(args.next().context("--from needs a path")?))
                    }
                    "--to" => to = Some(PathBuf::from(args.next().context("--to needs a path")?)),
                    "--dry-run" => dry_run = true,
                    "--check" => check = true,
                    other => bail!("unknown argument {other}\n\n{USAGE}"),
                }
            }
            let from = from.with_context(|| format!("--from is required\n\n{USAGE}"))?;
            let to = to.with_context(|| format!("--to is required\n\n{USAGE}"))?;
            let from = LocalCustody::load(&from)
                .with_context(|| format!("load the old root key {}", from.display()))?;
            let to = load_target(&to)?;
            let target = Target::from_env()?;
            let report = rotate(&target, &from, &to, dry_run || check).await?;
            report.print(dry_run || check);
            report.verdict(check)
        }
        Some("-h" | "--help" | "help") | None => {
            println!("{USAGE}");
            Ok(())
        }
        Some(other) => bail!("unknown command {other}\n\n{USAGE}"),
    }
}

/// The public half's file beside the key file `out`.
fn public_path(out: &Path) -> PathBuf {
    let mut name = out.as_os_str().to_owned();
    name.push(".pub");
    PathBuf::from(name)
}

/// Write a new root key to `out` and its public half beside it. Neither
/// file may exist.
fn generate(out: &Path) -> Result<KeyId> {
    let public = public_path(out);
    anyhow::ensure!(!public.exists(), "{} already exists", public.display());
    let root = LocalCustody::generate().context("generate a root key")?;
    root.save(out)
        .with_context(|| format!("write the root key {}", out.display()))?;
    // A retry refuses to replace the key file, and that key was never used.
    root.save_public(&public).with_context(|| {
        format!(
            "write the public half {}; delete {} before trying again",
            public.display(),
            out.display()
        )
    })?;
    Ok(root.root_id())
}

/// The root to move keys to: a key file, or its public half's file, which
/// is all a reseal needs.
fn load_target(path: &Path) -> Result<LocalCustody> {
    let bytes = std::fs::read(path).with_context(|| format!("read {}", path.display()))?;
    if bytes.starts_with(b"FLKP") {
        return LocalCustody::from_public_file_bytes(&bytes)
            .with_context(|| format!("load the new root's public half {}", path.display()));
    }
    LocalCustody::load(path).with_context(|| format!("load the new root key {}", path.display()))
}

/// Where the control plane is and the token to ask it with.
pub(crate) struct Target {
    pub(crate) client: reqwest::Client,
    pub(crate) base_url: String,
    pub(crate) token: String,
}

impl Target {
    fn from_env() -> Result<Self> {
        let base_url = std::env::var("FELIX_CONTROLPLANE_URL")
            .ok()
            .filter(|url| !url.trim().is_empty())
            .context("FELIX_CONTROLPLANE_URL is not set")?;
        let token = match std::env::var("FELIX_CONTROLPLANE_TOKEN")
            .ok()
            .filter(|token| !token.trim().is_empty())
        {
            Some(token) => token,
            None => {
                let path = std::env::var("FELIX_CONTROLPLANE_TOKEN_FILE").context(
                    "set FELIX_CONTROLPLANE_TOKEN or FELIX_CONTROLPLANE_TOKEN_FILE to an \
                     operator token with node.view and tenant.manage on the cluster",
                )?;
                std::fs::read_to_string(&path)
                    .with_context(|| format!("read the token file {path}"))?
            }
        };
        Ok(Self {
            client: crate::cluster::controlplane_client::build()?,
            base_url: base_url.trim_end_matches('/').to_string(),
            token: token.trim().to_string(),
        })
    }

    fn url(&self, path: &[&str]) -> Result<reqwest::Url> {
        let mut url = reqwest::Url::parse(&self.base_url).context("control plane url")?;
        url.path_segments_mut()
            .map_err(|()| anyhow::anyhow!("control plane url cannot take a path"))?
            .pop_if_empty()
            .extend(path);
        Ok(url)
    }

    async fn get<T: serde::de::DeserializeOwned>(&self, path: &[&str]) -> Result<T> {
        let url = self.url(path)?;
        self.client
            .get(url.clone())
            .bearer_auth(&self.token)
            .send()
            .await
            .with_context(|| format!("GET {url}"))?
            .error_for_status()
            .with_context(|| format!("GET {url}"))?
            .json()
            .await
            .with_context(|| format!("GET {url} body"))
    }
}

/// The cluster a seal binds: the metadata group's id, or empty without one.
async fn cluster(target: &Target) -> Result<String> {
    #[derive(serde::Deserialize)]
    struct Identity {
        group_id: Option<String>,
    }
    let identity: Identity = target.get(&["v1", "cluster", "identity"]).await?;
    Ok(identity.group_id.unwrap_or_default())
}

/// What `GET /v1/encryption-keys` answers: every tenant's keys, and the
/// root the answering member seals under.
#[derive(Debug, Default, serde::Serialize, serde::Deserialize)]
pub(crate) struct Listing {
    #[serde(default)]
    pub(crate) tenants: std::collections::BTreeMap<String, Tenant>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) root: Option<String>,
}

/// What a rotation did, or with `dry_run` would do.
#[derive(Debug, Default, PartialEq, Eq)]
pub(crate) struct Report {
    /// Versions resealed from the old root to the new.
    pub(crate) moved: Vec<(String, String)>,
    /// Versions already under the new root.
    pub(crate) already: usize,
    /// Versions under neither root, left as they are.
    pub(crate) other_roots: usize,
    /// Versions that could not be read or resealed, with why.
    pub(crate) failed: Vec<String>,
    /// Versions under NEW that could not be opened to check them, because
    /// NEW was given as its public half.
    pub(crate) unverified: usize,
    /// Whether the control plane said which root it seals under.
    pub(crate) root_known: bool,
}

impl Report {
    fn print(&self, dry_run: bool) {
        let verb = if dry_run { "would move" } else { "moved" };
        for (tenant, kid) in &self.moved {
            println!("{verb} {tenant}/{kid}");
        }
        println!(
            "{verb} {}, already under the new root {}, under another root {}",
            self.moved.len(),
            self.already,
            self.other_roots
        );
        if self.unverified > 0 {
            println!(
                "{} version(s) under the new root not opened: give NEW's key file, not its \
                 .pub, to check them",
                self.unverified
            );
        }
        for failure in &self.failed {
            eprintln!("failed {failure}");
        }
    }

    /// The exit: an error for any version not moved, and with `check`, for
    /// any version still under the old root.
    fn verdict(&self, check: bool) -> Result<()> {
        if !self.failed.is_empty() {
            bail!(
                "{} key version(s) could not be resealed; see above",
                self.failed.len()
            );
        }
        if self.other_roots > 0 {
            bail!(
                "{} key version(s) are under a root that is neither OLD_KEY nor NEW",
                self.other_roots
            );
        }
        if check {
            anyhow::ensure!(
                self.root_known,
                "the control plane does not say which root it seals under"
            );
            anyhow::ensure!(
                self.moved.is_empty(),
                "{} key version(s) are still under OLD_KEY: run rotate again, and check that \
                 every control-plane member holds NEW's public half",
                self.moved.len()
            );
        }
        Ok(())
    }
}

/// Reseal every tenant key version under `from` to `to`.
pub(crate) async fn rotate(
    target: &Target,
    from: &dyn KeyCustody,
    to: &dyn KeyCustody,
    dry_run: bool,
) -> Result<Report> {
    anyhow::ensure!(
        from.root_id() != to.root_id(),
        "the old and new root are the same key"
    );
    let cluster = cluster(target).await?;
    let listing: Listing = target.get(&["v1", "encryption-keys"]).await?;
    let mut report = Report::default();
    // A member still on the old public half seals new keys under the old
    // root, which would be lost with it, and refuses every reseal.
    match &listing.root {
        Some(root) if *root != to.root_id().to_string() => bail!(
            "the control plane seals new keys under root {root}, not NEW ({}): give every \
             control-plane member NEW's public half first",
            to.root_id()
        ),
        Some(_) => report.root_known = true,
        None => eprintln!(
            "warning: the control plane does not say which root it seals under; check that \
             every member holds NEW's public half"
        ),
    }
    for (tenant, keys) in &listing.tenants {
        let context = SealedTenantKey::context(&cluster, tenant);
        for key in &keys.keys {
            let sealed = match base64::engine::general_purpose::STANDARD
                .decode(&key.sealed)
                .map_err(anyhow::Error::from)
                .and_then(|bytes| SealedTenantKey::decode(&bytes).map_err(Into::into))
            {
                Ok(sealed) => sealed,
                Err(err) => {
                    report
                        .failed
                        .push(format!("{tenant}/{}: does not decode: {err}", key.kid));
                    continue;
                }
            };
            if sealed.root() == to.root_id() {
                report.already += 1;
                // The control plane cannot check the wrapped key, so with
                // NEW's key file this is where a bad reseal shows.
                match sealed.open(to, &context) {
                    Ok(_) => {}
                    Err(felix_keys::KeyError::WrapOnly) => report.unverified += 1,
                    Err(err) => report.failed.push(format!(
                        "{tenant}/{}: under NEW but does not open: {err}",
                        key.kid
                    )),
                }
                continue;
            }
            if sealed.root() != from.root_id() {
                eprintln!(
                    "{tenant}/{}: under root {}, which is neither; left as it is",
                    key.kid,
                    sealed.root()
                );
                report.other_roots += 1;
                continue;
            }
            // Opens with the old root first, so a key that will not open is
            // found before anything is written.
            let moved = match sealed.rewrap(from, to, &context) {
                Ok(moved) => moved,
                Err(err) => {
                    report.failed.push(format!(
                        "{tenant}/{}: does not open under OLD_KEY: {err}",
                        key.kid
                    ));
                    continue;
                }
            };
            if !dry_run && let Err(err) = put(target, tenant, &key.kid, &moved).await {
                report.failed.push(format!("{tenant}/{}: {err:#}", key.kid));
                continue;
            }
            report.moved.push((tenant.clone(), key.kid.clone()));
        }
    }
    Ok(report)
}

async fn put(target: &Target, tenant: &str, kid: &str, sealed: &SealedTenantKey) -> Result<()> {
    let url = target.url(&["v1", "tenants", tenant, "encryption-keys", kid])?;
    let body = serde_json::json!({
        "sealed": base64::engine::general_purpose::STANDARD.encode(sealed.encode()),
    });
    let response = target
        .client
        .put(url.clone())
        .bearer_auth(&target.token)
        .json(&body)
        .send()
        .await
        .with_context(|| format!("PUT {url}"))?;
    if !response.status().is_success() {
        let status = response.status();
        let text = response.text().await.unwrap_or_default();
        bail!("PUT {url}: {status} {text}");
    }
    Ok(())
}

#[cfg(test)]
mod tests;
