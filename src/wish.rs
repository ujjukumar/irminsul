// Set-ExecutionPolicy Bypass -Scope Process -Force; [System.Net.ServicePointManager]::SecurityProtocol = [System.Net.ServicePointManager]::SecurityProtocol -bor 3072; iex "&{$((New-Object System.Net.WebClient).DownloadString('https://gist.github.com/MadeBaruna/1d75c1d37d19eca71591ec8a31178235/raw/getlink.ps1'))} global"

use std::collections::HashSet;
use std::env;
use std::path::PathBuf;
use std::time::{Duration, SystemTime};

use anyhow::{Context, Result, anyhow};
// RecommendedWatcher is ReadDirectoryChangesWatcher on Windows, and INotifyWatcher on Linux
use async_watcher::notify::{RecommendedWatcher, RecursiveMode};
use async_watcher::{AsyncDebouncer, DebouncedEvent};
use regex::Regex;
use reqwest::Url;
use serde::Deserialize;
use tokio::fs;
use tokio::io::{AsyncBufReadExt, BufReader};
use tokio::sync::{mpsc, watch};

pub struct Wish {
    url_tx: watch::Sender<Option<String>>,
    output_log_path: PathBuf,
    web_cache_path: Option<PathBuf>,
    debouncer: AsyncDebouncer<RecommendedWatcher>,
    file_events: mpsc::Receiver<Result<Vec<DebouncedEvent>, Vec<async_watcher::notify::Error>>>,
    prev_url: String,
    /// The log directories that are currently being watched.
    watched_log_dirs: HashSet<PathBuf>,
}

impl Wish {
    pub async fn new(url_tx: watch::Sender<Option<String>>) -> Result<Self> {
        let output_log_path = output_log_path()?;
        let (debouncer, file_events) =
            AsyncDebouncer::new_with_channel(Duration::from_secs(1), Some(Duration::from_secs(1)))
                .await?;
        Ok(Self {
            url_tx,
            output_log_path,
            web_cache_path: None,
            debouncer,
            file_events,
            prev_url: String::new(),
            watched_log_dirs: HashSet::new(),
        })
    }

    pub async fn monitor(&mut self) -> Result<()> {
        // The game creates output_log.txt when it starts, so watching the file
        // itself would fail (and stop the wish watcher for good) whenever the
        // game hasn't run yet or this isn't Windows.  Watch the containing
        // directories instead, and retry the ones that don't exist yet.
        self.watch_log_dirs();

        if let Err(e) = self.handle_log_update().await {
            tracing::info!("handle log didn't find web cache dir: {e}");
        }

        let mut retry = tokio::time::interval(Duration::from_secs(5));
        retry.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);

        loop {
            tokio::select! {
                event = self.file_events.recv() => match event {
                    Some(Ok(events)) => {
                        for event in events {
                            if output_log_candidates().iter().any(|path| path == &event.path) {
                                if let Err(e) = self.handle_log_update().await {
                                    tracing::info!("handle log didn't find web cache dir: {e}");
                                }
                            } else if let Some(web_cache_dir) = &self.web_cache_path
                                && &event.path == web_cache_dir
                            {
                                if let Err(e) = self.handle_web_cache_dir_update().await {
                                    tracing::info!("no url found in web cache dir: {e}");
                                }
                            }
                        }
                    }
                    Some(Err(errors)) => {
                        for error in errors {
                            tracing::debug!("file watcher error: {error}");
                        }
                    }
                    None => break,
                },
                _ = retry.tick() => self.watch_log_dirs(),
            }
        }

        Ok(())
    }

    /// Watches the directories that contain the game's output log, so the log
    /// is noticed when the game creates it.
    fn watch_log_dirs(&mut self) {
        for path in output_log_candidates() {
            let Some(dir) = path.parent() else {
                continue;
            };
            if self.watched_log_dirs.contains(dir) || !dir.exists() {
                continue;
            }
            match self
                .debouncer
                .watcher()
                .watch(dir, RecursiveMode::NonRecursive)
            {
                Ok(()) => {
                    tracing::debug!("watching log directory {dir:?}");
                    self.watched_log_dirs.insert(dir.to_path_buf());
                }
                Err(e) => tracing::debug!("could not watch log directory {dir:?}: {e}"),
            }
        }
    }

    async fn handle_log_update(&mut self) -> Result<()> {
        tracing::debug!("output log path changed");

        // Follow the client that is actually installed, which can differ from
        // the first candidate if the game was installed after startup.
        if let Some(path) = output_log_candidates()
            .into_iter()
            .find(|path| path.exists())
        {
            self.output_log_path = path;
        }

        let web_cache_path = self.get_web_cache_path().await?;

        // Unwatch the old path if we were previously watching to avoid leaking
        // watchers.
        if let Some(old_cache_path) = self.web_cache_path.take() {
            tracing::debug!("unwatching old cache dir {old_cache_path:?}");
            let _ = self.debouncer.watcher().unwatch(&old_cache_path);
        }

        tracing::debug!("watching new cache dir {web_cache_path:?}");
        self.web_cache_path = Some(web_cache_path.clone());

        let _ = self
            .debouncer
            .watcher()
            .watch(&web_cache_path, RecursiveMode::NonRecursive);

        if let Err(e) = self.handle_web_cache_dir_update().await {
            tracing::info!("no url found in web cache dir: {e}");
        }

        Ok(())
    }

    async fn get_web_cache_path(&self) -> Result<PathBuf> {
        let data_dir = self.get_data_dir().await?;
        let mut web_cache_path = get_web_cache_dir(data_dir).await?;

        web_cache_path.push("Cache/Cache_Data/data_2");

        Ok(web_cache_path)
    }

    async fn get_data_dir(&self) -> Result<PathBuf> {
        let output_log_path = &self.output_log_path;
        let file = fs::File::open(output_log_path)
            .await
            .with_context(|| format!("could not open {output_log_path:?}"))?;
        let reader = BufReader::new(file);
        let mut lines = reader.lines();

        let game_data_re = Regex::new(r"(?m).:[/\\].+(GenshinImpact_Data|YuanShen_Data)")?;
        while let Some(line) = lines.next_line().await? {
            if let Some(game_data_path) = game_data_re.captures_iter(&line).next()
                && let Some(game_data_path) = game_data_path.get(0)
            {
                return Ok(game_data_path.as_str().into());
            }
        }

        Err(anyhow!("Can't find game data path in {output_log_path:?}"))
    }

    async fn handle_web_cache_dir_update(&mut self) -> Result<()> {
        tracing::info!("handling web cache dir update");
        let Some(data_path) = &mut self.web_cache_path else {
            return Ok(());
        };

        let data = fs::read(&data_path)
            .await
            .with_context(|| format!("could not open file {data_path:?}"))?;
        let strings = String::from_utf8_lossy(&data);

        let url_re = Regex::new("(https.+?webview_gacha.+?game_biz=)")?;

        let url = url_re
            .captures_iter(&strings)
            .filter_map(|c| c.get(0).map(|s| s.as_str().to_string()))
            .last()
            .ok_or_else(|| anyhow!("Can't find URL in {data_path:?}"))?;

        // Don't attempt to validate the same URL more than once.
        if url == self.prev_url {
            return Ok(());
        }

        validate_url(&url).await?;

        tracing::info!("found {url}");
        crate::activity::success("Found the wish history URL. It's ready to copy.");
        self.prev_url = url.to_string();
        let _ = self.url_tx.send(Some(url));

        Ok(())
    }
}

fn output_log_path() -> Result<PathBuf> {
    let candidates = output_log_candidates();
    candidates
        .iter()
        .find(|path| path.exists())
        .cloned()
        .or_else(|| candidates.into_iter().next())
        .ok_or_else(|| anyhow!("could not determine the user profile directory"))
}

/// Every place the game may write its log, in preference order.
fn output_log_candidates() -> Vec<PathBuf> {
    // The game writes its log under AppData/LocalLow. The profile directory is
    // read from the environment so that non-ASCII user names (for example
    // Chinese ones) work, and the Chinese client directory is checked as well.
    let mut roots = Vec::new();
    for var in ["USERPROFILE", "HOME"] {
        if let Ok(value) = env::var(var) {
            if !value.is_empty() {
                roots.push(PathBuf::from(value));
            }
        }
    }

    candidate_log_paths(&roots)
}

fn candidate_log_paths(roots: &[PathBuf]) -> Vec<PathBuf> {
    let mut candidates = Vec::new();
    for root in roots {
        for client in ["Genshin Impact", "原神"] {
            candidates.push(
                root.join("AppData")
                    .join("LocalLow")
                    .join("miHoYo")
                    .join(client)
                    .join("output_log.txt"),
            );
        }
    }
    candidates
}

async fn get_web_cache_dir(data_dir: PathBuf) -> Result<PathBuf> {
    let mut web_caches = data_dir;
    web_caches.push("webCaches");
    let mut dir = fs::read_dir(&web_caches)
        .await
        .with_context(|| format!("could not open directory {web_caches:?}"))?;
    let mut latest_dir = (SystemTime::UNIX_EPOCH, None);
    while let Some(entry) = dir.next_entry().await? {
        let metadata = entry.metadata().await?;
        if !metadata.is_dir() {
            continue;
        }
        let modified = metadata.modified()?;
        if modified > latest_dir.0 {
            latest_dir = (modified, Some(entry.path()))
        }
    }

    latest_dir
        .1
        .ok_or_else(|| anyhow!("Unable to find directory in {web_caches:?}"))
}

async fn validate_url(url: &str) -> Result<()> {
    let url = Url::parse_with_params(
        url,
        [
            ("lang", "en"),
            ("gacha_type", "301"),
            ("size", "5"),
            ("lang", "en-us"),
        ],
    )?;

    #[derive(Deserialize)]
    struct Response {
        retcode: i32,
    }

    let response: Response = reqwest::get(url).await?.error_for_status()?.json().await?;
    if response.retcode != 0 {
        return Err(anyhow!("error code: {}", response.retcode));
    }

    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn log_candidates_cover_both_clients() {
        let root = PathBuf::from("C:/Users/test");
        let candidates = candidate_log_paths(std::slice::from_ref(&root));

        assert_eq!(candidates.len(), 2);
        assert!(
            candidates[0].ends_with(
                PathBuf::from("miHoYo")
                    .join("Genshin Impact")
                    .join("output_log.txt")
            )
        );
        assert!(
            candidates[1].ends_with(PathBuf::from("miHoYo").join("原神").join("output_log.txt"))
        );
    }

    #[test]
    fn log_candidates_are_absent_without_a_profile_directory() {
        assert!(candidate_log_paths(&[]).is_empty());
    }
}
