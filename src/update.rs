use std::thread;
use std::time::Duration;

use anyhow::{Context, Result, anyhow, bail};
use futures_util::StreamExt;
use reqwest::header;
use self_update::update::{Release, ReleaseAsset};
use serde::Deserialize;
use sha2::{Digest, Sha256};
use tokio::io::AsyncWriteExt;
use tokio::sync::{mpsc, watch};
use tokio::time::timeout;

use crate::{AppState, Message, State};

fn is_newer_version(release: &str, current: &str) -> Result<bool> {
    let release = semver::Version::parse(release.trim_start_matches('v'))
        .context("release has an invalid semantic version")?;
    let current = semver::Version::parse(current.trim_start_matches('v'))
        .context("current build has an invalid semantic version")?;
    Ok(release > current)
}

pub fn check_for_new_version() -> Result<Option<Release>> {
    // This needs to be outside of an async context otherwise it panics.
    let releases = thread::spawn(move || -> Result<Vec<Release>> {
        let releases = self_update::backends::github::ReleaseList::configure()
            .repo_owner("ujjukumar")
            .repo_name("irminsul")
            .build()?
            .fetch()?;
        Ok(releases)
    })
    .join();
    let releases = releases
        .map_err(|_| anyhow!("error joining update thread"))?
        .context("error fetching releases")?;

    // Assume the first release is the latest.
    let release = releases
        .first()
        .ok_or(anyhow!("No releases found"))?
        .clone();

    let current = self_update::cargo_crate_version!();

    if !is_newer_version(&release.version, current)? {
        tracing::info!(
            "{} is current or newer than {}, continuing with app startup",
            current,
            release.version
        );
        return Ok(None);
    }

    tracing::info!("Found update {current} -> {}", release.version);
    Ok(Some(release))
}

/// Find the asset matching the platform we're running on.
fn asset_for_target(release: &Release) -> Result<ReleaseAsset> {
    let target = if cfg!(windows) {
        "windows-x64"
    } else if cfg!(target_os = "linux") {
        "linux-x64"
    } else if cfg!(target_os = "macos") {
        "macos-arm64"
    } else {
        return Err(anyhow!("no release assets are published for this platform"));
    };

    release
        .asset_for(target, None)
        .with_context(|| format!("release {} has no {target} asset", release.version))
}

const PE_MAGIC: &[u8] = b"MZ";
const ELF_MAGIC: &[u8] = b"\x7fELF";
const MACHO_MAGIC: &[u8] = b"\xcf\xfa\xed\xfe";

/// Reject a download that is not an executable for this platform before it
/// overwrites the running one.  Installing the wrong platform's binary leaves
/// an app that cannot run, and so cannot update itself back out of it.
fn check_is_native_executable(path: &::std::path::Path) -> Result<()> {
    use ::std::io::Read;

    let magic = if cfg!(windows) {
        PE_MAGIC
    } else if cfg!(target_os = "linux") {
        ELF_MAGIC
    } else if cfg!(target_os = "macos") {
        MACHO_MAGIC
    } else {
        return Err(anyhow!("no release assets are published for this platform"));
    };

    let mut header = [0u8; 4];
    let read = ::std::fs::File::open(path)?.read(&mut header)?;

    if !header[..read].starts_with(magic) {
        return Err(anyhow!(
            "the downloaded update is not an executable for this platform"
        ));
    }

    Ok(())
}

#[derive(Deserialize)]
struct DownloadMetadata {
    browser_download_url: String,
}

/// Resolves the URL that the asset's actual bytes are served from.
async fn asset_download_url(client: &reqwest::Client, asset: &ReleaseAsset) -> Result<String> {
    let metadata: DownloadMetadata = client
        .get(&asset.download_url)
        .header(header::USER_AGENT, "rust-reqwest/self-update")
        .send()
        .await
        .with_context(|| format!("failed to fetch asset metadata for {}", asset.name))?
        .error_for_status()?
        .json()
        .await
        .with_context(|| format!("failed to parse asset metadata for {}", asset.name))?;

    Ok(metadata.browser_download_url)
}

/// Downloads a small asset, such as the checksum file, into memory.
async fn download_asset(client: &reqwest::Client, asset: &ReleaseAsset) -> Result<Vec<u8>> {
    let url = asset_download_url(client, asset).await?;

    Ok(client
        .get(url)
        .header(header::USER_AGENT, "rust-reqwest/self-update")
        .send()
        .await
        .with_context(|| format!("failed to download {}", asset.name))?
        .error_for_status()?
        .bytes()
        .await?
        .to_vec())
}

/// Streams the release binary to disk without a total-duration timeout, so a
/// large download over a slow connection can still finish.
async fn download_binary_to_file(
    metadata_client: &reqwest::Client,
    download_client: &reqwest::Client,
    asset: &ReleaseAsset,
    path: &::std::path::Path,
) -> Result<()> {
    let url = asset_download_url(metadata_client, asset).await?;
    let response = download_client
        .get(url)
        .header(header::USER_AGENT, "rust-reqwest/self-update")
        .send()
        .await
        .with_context(|| format!("failed to download {}", asset.name))?
        .error_for_status()?;

    let mut file = tokio::fs::File::create(path)
        .await
        .with_context(|| format!("couldn't create {path:?}"))?;
    let mut stream = response.bytes_stream();
    while let Some(chunk) = stream.next().await {
        let chunk = chunk.with_context(|| format!("failed while downloading {}", asset.name))?;
        file.write_all(&chunk).await?;
    }
    file.flush().await?;

    Ok(())
}

fn verify_sha256(path: &::std::path::Path, sums: &[u8], asset_name: &str) -> Result<()> {
    let expected = String::from_utf8_lossy(sums)
        .lines()
        .find_map(|line| {
            let mut fields = line.split_whitespace();
            let hash = fields.next()?;
            let name = fields.next()?.trim_start_matches('*');
            (name == asset_name).then_some(hash.to_ascii_lowercase())
        })
        .ok_or_else(|| anyhow!("SHA256SUMS.txt has no entry for {asset_name}"))?;

    let mut file = ::std::fs::File::open(path)?;
    let mut hasher = Sha256::new();
    let mut buffer = [0u8; 8192];
    loop {
        let read = ::std::io::Read::read(&mut file, &mut buffer)?;
        if read == 0 {
            break;
        }
        hasher.update(&buffer[..read]);
    }
    let actual = format!("{:x}", hasher.finalize());
    if actual != expected {
        bail!("SHA-256 mismatch for {asset_name}: expected {expected}, got {actual}");
    }
    Ok(())
}

/// Replace the running executable, returning whether packet capture
/// permissions need to be re-granted afterwards.
async fn download_new_version_and_replace_current(release: Release) -> Result<bool> {
    // File capabilities are an attribute of the inode, so replacing the
    // executable drops them.  Running as root loses nothing, since that
    // privilege comes from the invocation rather than from the file.
    #[cfg(unix)]
    let caps_lost = !crate::admin::is_root() && crate::admin::has_cap_net_raw();
    #[cfg(not(unix))]
    let caps_lost = false;

    let asset = asset_for_target(&release)?;
    tracing::info!("asset: {asset:#?}");

    // Stage the download next to the executable being replaced.  self_replace
    // finishes with a rename, which cannot cross filesystems, and the current
    // directory is neither guaranteed to be writable nor on the same mount.
    let current_exe = ::std::env::current_exe().context("could not find the current exe")?;
    let exe_dir = current_exe
        .parent()
        .context("current exe has no parent directory")?;
    let tmp_dir = tempfile::Builder::new()
        .prefix("self_update")
        .tempdir_in(exe_dir)?;
    let tmp_exe_path = tmp_dir.path().join(&asset.name);

    // Metadata and checksums are small, so a total timeout is fine for them.
    let metadata_client = reqwest::Client::builder()
        .gzip(true)
        .timeout(Duration::from_secs(30))
        .build()?;
    // The binary can be tens of megabytes; bound each connection and read
    // instead of the whole download so slow connections don't fail it.
    let download_client = reqwest::Client::builder()
        .gzip(true)
        .connect_timeout(Duration::from_secs(15))
        .read_timeout(Duration::from_secs(30))
        .build()?;

    tracing::info!("fetching artifact info {}", asset.download_url);
    download_binary_to_file(&metadata_client, &download_client, &asset, &tmp_exe_path).await?;

    check_is_native_executable(&tmp_exe_path)?;

    if let Some(checksums) = release
        .assets
        .iter()
        .find(|candidate| candidate.name == "SHA256SUMS.txt")
    {
        let sums = download_asset(&metadata_client, checksums).await?;
        verify_sha256(&tmp_exe_path, &sums, &asset.name)
            .context("downloaded update failed SHA-256 verification")?;
    } else {
        tracing::warn!("release has no SHA256SUMS.txt; skipping checksum verification");
    }

    // Release assets are written without the executable bit.
    #[cfg(unix)]
    {
        use ::std::os::unix::fs::PermissionsExt;
        ::std::fs::set_permissions(&tmp_exe_path, ::std::fs::Permissions::from_mode(0o755))
            .context("could not make the downloaded binary executable")?;
    }

    tracing::info!("replacing current exe");
    self_update::self_replace::self_replace(tmp_exe_path)?;

    Ok(caps_lost)
}

pub async fn check_for_app_update(
    state_tx: &watch::Sender<AppState>,
    ui_message_rx: &mut mpsc::UnboundedReceiver<Message>,
    ui_message_tx: &mpsc::UnboundedSender<Message>,
    no_update: bool,
) -> Result<()> {
    if no_update || cfg!(debug_assertions) {
        tracing::info!("Skipping application update check");
        return Ok(());
    }
    let mut app_state = state_tx.borrow().clone();
    app_state.state = State::CheckingForUpdate;
    state_tx.send(app_state.clone()).unwrap();

    let Some(release) = timeout(
        Duration::from_secs(30),
        tokio::task::spawn_blocking(check_for_new_version),
    )
    .await
    .context("timed out checking for application updates")??
    .context("error checking for application updates")?
    else {
        return Ok(());
    };

    // Notify user of update and ask for acknowledgement.
    app_state.state = State::WaitingForUpdateConfirmation(release.version.clone());
    state_tx.send(app_state.clone()).unwrap();

    // Wait for the update decision without losing messages intended for the monitor.
    let mut pending_messages = Vec::new();
    loop {
        match ui_message_rx.recv().await {
            Some(Message::UpdateAcknowledged) => break,
            Some(Message::UpdateCanceled) => {
                for message in pending_messages {
                    let _ = ui_message_tx.send(message);
                }
                return Ok(());
            }
            Some(message) => pending_messages.push(message),
            None => return Ok(()),
        };
    }

    app_state.state = State::Updating;
    state_tx.send(app_state.clone()).unwrap();

    let needs_caps = download_new_version_and_replace_current(release).await?;

    app_state.state = State::Updated { needs_caps };
    state_tx.send(app_state.clone()).unwrap();

    // The updated process normally exits before another message arrives.
    // Do not spin if the UI has already closed its channel.
    loop {
        match ui_message_rx.recv().await {
            Some(Message::UpdateCanceled) | None => break,
            Some(message) => pending_messages.push(message),
        }
    }
    for message in pending_messages {
        let _ = ui_message_tx.send(message);
    }

    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn release(assets: &[&str]) -> Release {
        Release {
            version: "0.1.20".to_owned(),
            assets: assets
                .iter()
                .map(|name| ReleaseAsset {
                    download_url: format!("https://example.invalid/{name}"),
                    name: (*name).to_owned(),
                })
                .collect(),
            ..Default::default()
        }
    }

    /// Every asset published by .github/workflows/release.yaml.  Keep the two
    /// in sync.
    const PUBLISHED_ASSETS: &[&str] = &[
        "irminsul-legacy-x64.exe",
        "irminsul-macos-arm64",
        "irminsul-windows-x64.exe",
        "irminsul.exe",
        "irminsul-linux-x64",
    ];

    #[test]
    fn picks_the_asset_for_this_platform() {
        let release = release(PUBLISHED_ASSETS);
        let asset = asset_for_target(&release).expect("an asset for this platform");

        #[cfg(windows)]
        assert_eq!(asset.name, "irminsul-windows-x64.exe");
        #[cfg(target_os = "linux")]
        assert_eq!(asset.name, "irminsul-linux-x64");
        #[cfg(target_os = "macos")]
        assert_eq!(asset.name, "irminsul-macos-arm64");
    }

    /// Builds of main only publish a Windows binary and its checksums.  Keep
    /// in sync with the publish job in .github/workflows/rust.yml.
    #[cfg(windows)]
    #[test]
    fn picks_the_exe_from_a_main_build() {
        let release = release(&["SHA256SUMS.txt", "irminsul-windows-x64.exe"]);
        let asset = asset_for_target(&release).expect("an asset for this platform");

        assert_eq!(asset.name, "irminsul-windows-x64.exe");
    }

    #[test]
    fn never_picks_another_platforms_asset() {
        #[cfg(windows)]
        let release = release(&["irminsul-linux-x64"]);
        #[cfg(target_os = "linux")]
        let release = release(&["irminsul-windows-x64.exe"]);
        #[cfg(target_os = "macos")]
        let release = release(&["irminsul-windows-x64.exe"]);

        asset_for_target(&release)
            .expect_err("a release with only another platform's asset must not resolve");
    }

    /// The bare `irminsul.exe` predates per platform assets and is on its way
    /// out, so it is not a candidate on any platform.
    #[test]
    fn a_legacy_only_release_does_not_resolve() {
        let release = release(&["irminsul.exe"]);

        asset_for_target(&release).expect_err("irminsul.exe is not a platform specific asset");
    }

    /// Updaters up to 0.1.19 install whichever asset GitHub lists first, and
    /// GitHub lists them by name, so the first name has to be a Windows binary
    /// or those clients end up with an ELF named irminsul.exe.
    #[test]
    fn the_first_asset_by_name_is_a_windows_binary() {
        let mut by_name = PUBLISHED_ASSETS.to_vec();
        by_name.sort_unstable();

        assert!(
            by_name[0].ends_with(".exe"),
            "{} sorts first and a legacy updater would install it",
            by_name[0]
        );
    }

    /// The asset that exists only to be first must not divert current clients
    /// from the properly named one.
    #[test]
    fn current_clients_ignore_the_legacy_first_asset() {
        let release = release(PUBLISHED_ASSETS);
        let asset = asset_for_target(&release).expect("an asset for this platform");

        assert_ne!(asset.name, "irminsul-legacy-x64.exe");
    }

    #[test]
    fn semantic_versions_handle_build_prereleases() {
        assert!(is_newer_version("3.0.1", "3.0.0").unwrap());
        assert!(is_newer_version("3.0.0", "3.0.0-build.7").unwrap());
        assert!(!is_newer_version("3.0.0-build.7", "3.0.0").unwrap());
        assert!(!is_newer_version("3.0.0", "3.0.1").unwrap());
    }

    #[test]
    fn sha256_sums_verify_the_named_asset() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("irminsul.exe");
        std::fs::write(&path, b"update").unwrap();
        let hash = format!("{:x}", Sha256::digest(b"update"));

        verify_sha256(
            &path,
            format!("{hash}  irminsul.exe\n").as_bytes(),
            "irminsul.exe",
        )
        .unwrap();
        verify_sha256(&path, b"bad  other.exe\n", "irminsul.exe").unwrap_err();
        verify_sha256(&path, b"bad  irminsul.exe\n", "irminsul.exe").unwrap_err();
    }

    #[test]
    fn a_foreign_binary_is_rejected() {
        let dir = tempfile::tempdir().unwrap();

        #[cfg(windows)]
        let native_magic = PE_MAGIC;
        #[cfg(target_os = "linux")]
        let native_magic = ELF_MAGIC;
        #[cfg(target_os = "macos")]
        let native_magic = MACHO_MAGIC;

        let native = dir.path().join("native");
        ::std::fs::write(&native, native_magic).unwrap();
        check_is_native_executable(&native).expect("this platform's magic must be accepted");

        let foreign = dir.path().join("foreign");
        ::std::fs::write(&foreign, b"\x00not an executable").unwrap();
        check_is_native_executable(&foreign).expect_err("a foreign binary must be rejected");

        let empty = dir.path().join("empty");
        ::std::fs::write(&empty, b"").unwrap();
        check_is_native_executable(&empty).expect_err("a truncated download must be rejected");
    }
}
