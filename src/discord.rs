use discord_rich_presence::{activity, DiscordIpc, DiscordIpcClient};
use std::collections::HashMap;
use std::sync::mpsc::{self, Sender};
use std::thread::{self, JoinHandle};
use std::time::{SystemTime, UNIX_EPOCH};

use crate::storage::format_duration;

fn discord_cover_url(url: &str) -> String {
    let encoded: String = url
        .bytes()
        .map(|b| {
            if b.is_ascii_alphanumeric() || b"-_.~".contains(&b) {
                (b as char).to_string()
            } else {
                format!("%{:02X}", b)
            }
        })
        .collect();

    format!(
        "https://wsrv.nl/?url={}&w=309&h=309&fit=contain&output=png&transparency=true",
        encoded
    )
}

fn format_playback_status(position_secs: u64, duration_secs: Option<u64>, paused: bool) -> String {
    let status = if paused {
        "⏸ Pausado"
    } else {
        "▶ Reproduciendo"
    };

    let Some(duration) = duration_secs.filter(|duration| *duration > 0) else {
        return status.to_string();
    };

    let position = position_secs.min(duration);
    let percent = (u128::from(position) * 100 / u128::from(duration)) as u64;

    format!(
        "{} · {:>3}% · -{}",
        status,
        percent,
        format_duration(duration - position)
    )
}

enum Command {
    Update {
        anime_slug: String,
        title: String,
        episode: u32,
        cover_url: Option<String>,
    },
    Playback {
        anime_slug: String,
        episode: u32,
        position_secs: u64,
        duration_secs: Option<u64>,
        paused: bool,
        stopped: bool,
    },
    Shutdown,
}

struct PlaybackStatus {
    anime_slug: String,
    episode: u32,
    position_secs: u64,
    duration_secs: Option<u64>,
    paused: bool,
    stopped: bool,
}

struct PresenceState {
    anime_slug: String,
    title: String,
    episode: u32,
    cover_url: Option<String>,
    playback: Option<PlaybackStatus>,
}

fn cover_url_for_update(
    cover_cache: &HashMap<String, String>,
    anime_slug: &str,
    new_cover_url: Option<String>,
) -> Option<String> {
    new_cover_url.or_else(|| cover_cache.get(anime_slug).cloned())
}

impl PresenceState {
    fn activity(&self) -> activity::Activity<'_> {
        let mut presence = activity::Activity::new()
            .name(self.title.clone())
            .details(format!("Episodio {}", self.episode))
            .activity_type(activity::ActivityType::Watching);

        if let Some(url) = &self.cover_url {
            presence = presence.assets(
                activity::Assets::new()
                    .large_image(discord_cover_url(url))
                    .large_text(self.title.clone()),
            );
        }

        if let Some(playback) = &self.playback {
            presence = presence.state(format_playback_status(
                playback.position_secs,
                playback.duration_secs,
                playback.paused,
            ));
            if !playback.paused {
                let now_ms = SystemTime::now()
                    .duration_since(UNIX_EPOCH)
                    .unwrap_or_default()
                    .as_millis();
                let now_ms = i64::try_from(now_ms).unwrap_or(i64::MAX);
                let (start, end) = playback_timestamp_bounds(
                    now_ms,
                    playback.position_secs,
                    playback.duration_secs,
                );
                let mut timestamps = activity::Timestamps::new().start(start);
                if let Some(end) = end {
                    timestamps = timestamps.end(end);
                }
                presence = presence.timestamps(timestamps);
            }
        }

        presence
    }
}

pub struct DiscordRpc {
    tx: Sender<Command>,
    worker: Option<JoinHandle<()>>,
}

impl DiscordRpc {
    pub fn start(app_id: String) -> Self {
        let (tx, rx) = mpsc::channel();

        let worker = thread::spawn(move || {
            let mut client: Option<DiscordIpcClient> = None;
            let mut presence_state: Option<PresenceState> = None;
            let mut latest_playback: Option<PlaybackStatus> = None;
            let mut cover_cache = HashMap::new();

            while let Ok(command) = rx.recv() {
                match command {
                    Command::Update {
                        anime_slug,
                        title,
                        episode,
                        cover_url,
                    } => {
                        let cover_url = cover_url_for_update(&cover_cache, &anime_slug, cover_url);
                        if let Some(url) = &cover_url {
                            cover_cache.insert(anime_slug.clone(), url.clone());
                        }
                        let playback = latest_playback.take().filter(|status| {
                            status.anime_slug == anime_slug && status.episode == episode
                        });
                        if playback.as_ref().is_some_and(|status| status.stopped) {
                            if let Some(active_client) = client.as_mut() {
                                if let Err(error) = active_client.clear_activity() {
                                    crate::logger::log_warn(
                                        "discord",
                                        &format!("Error al limpiar la actividad: {error}"),
                                    );
                                }
                            }
                            presence_state = None;
                            continue;
                        }
                        presence_state = Some(PresenceState {
                            anime_slug,
                            title,
                            episode,
                            cover_url,
                            playback: playback.filter(|status| !status.stopped),
                        });
                    }
                    Command::Playback {
                        anime_slug,
                        episode,
                        position_secs,
                        duration_secs,
                        paused,
                        stopped,
                    } => {
                        let playback = PlaybackStatus {
                            anime_slug: anime_slug.clone(),
                            episode,
                            position_secs,
                            duration_secs,
                            paused,
                            stopped,
                        };
                        let matches_current = presence_state.as_ref().is_some_and(|state| {
                            state.anime_slug == anime_slug && state.episode == episode
                        });
                        if stopped {
                            if matches_current {
                                if let Some(active_client) = client.as_mut() {
                                    if let Err(error) = active_client.clear_activity() {
                                        crate::logger::log_warn(
                                            "discord",
                                            &format!("Error al limpiar la actividad: {error}"),
                                        );
                                    }
                                }
                                presence_state = None;
                                latest_playback = None;
                            } else {
                                latest_playback = Some(playback);
                            }
                        } else {
                            latest_playback = Some(playback);
                            if matches_current {
                                if let Some(state) = presence_state.as_mut() {
                                    state.playback = latest_playback.take();
                                }
                            }
                        }
                    }
                    Command::Shutdown => {
                        if let Some(mut active_client) = client {
                            let _ = active_client.clear_activity();
                            let _ = active_client.close();
                        }
                        break;
                    }
                }

                let Some(state) = presence_state.as_ref() else {
                    continue;
                };
                if client.is_none() {
                    let mut new_client = DiscordIpcClient::new(&app_id);
                    match new_client.connect() {
                        Ok(()) => client = Some(new_client),
                        Err(error) => {
                            crate::logger::log_warn(
                                "discord",
                                &format!("No se pudo conectar: {error}"),
                            );
                        }
                    }
                }

                let mut failed = false;
                if let Some(active_client) = client.as_mut() {
                    if let Err(error) = active_client.set_activity(state.activity()) {
                        crate::logger::log_warn(
                            "discord",
                            &format!("Error al actualizar: {error}"),
                        );
                        let _ = active_client.close();
                        failed = true;
                    }
                }
                if failed {
                    client = None;
                }
            }
        });

        Self {
            tx,
            worker: Some(worker),
        }
    }

    pub fn update(
        &self,
        anime_slug: String,
        title: String,
        episode: u32,
        cover_url: Option<String>,
    ) {
        let _ = self.tx.send(Command::Update {
            anime_slug,
            title,
            episode,
            cover_url,
        });
    }

    pub fn update_playback(&self, update: &crate::player::ProgressUpdate) {
        let _ = self.tx.send(Command::Playback {
            anime_slug: update.anime_slug.clone(),
            episode: update.episode_number,
            position_secs: update.position_secs,
            duration_secs: update.duration_secs,
            paused: update.paused,
            stopped: update.stopped,
        });
    }
}

fn seconds_to_millis(seconds: u64) -> i64 {
    i64::try_from(seconds)
        .unwrap_or(i64::MAX)
        .saturating_mul(1_000)
}

fn playback_timestamp_bounds(
    now_ms: i64,
    position_secs: u64,
    duration_secs: Option<u64>,
) -> (i64, Option<i64>) {
    let duration_ms = duration_secs
        .filter(|duration| *duration > 0)
        .map(seconds_to_millis);
    let mut position_ms = seconds_to_millis(position_secs);
    if let Some(duration_ms) = duration_ms {
        position_ms = position_ms.min(duration_ms);
    }

    let start = now_ms.saturating_sub(position_ms);
    let end = duration_ms
        .map(|duration_ms| now_ms.saturating_add(duration_ms.saturating_sub(position_ms)));
    (start, end)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn playback_timestamps_include_end_and_remaining_duration_when_known() {
        assert_eq!(
            playback_timestamp_bounds(10_000_000, 120, Some(1_200)),
            (9_880_000, Some(11_080_000))
        );
    }

    #[test]
    fn playback_timestamps_only_include_start_when_duration_is_unknown() {
        assert_eq!(
            playback_timestamp_bounds(10_000_000, 120, None),
            (9_880_000, None)
        );
    }

    #[test]
    fn playback_timestamps_clamp_positions_past_episode_duration() {
        assert_eq!(
            playback_timestamp_bounds(10_000_000, 1_300, Some(1_200)),
            (8_800_000, Some(10_000_000))
        );
    }

    #[test]
    fn playback_status_shows_remaining_time_and_pause_icon() {
        assert_eq!(
            format_playback_status(872, Some(1440), false),
            "▶ Reproduciendo ·  60% · -09:28"
        );
        assert_eq!(
            format_playback_status(872, Some(1440), true),
            "⏸ Pausado ·  60% · -09:28"
        );
        assert_eq!(format_playback_status(872, None, true), "⏸ Pausado");
    }

    #[test]
    fn playback_status_clamps_progress_to_episode_duration() {
        assert_eq!(
            format_playback_status(150, Some(100), false),
            "▶ Reproduciendo · 100% · -00:00"
        );
        assert_eq!(
            format_playback_status(50, Some(0), false),
            "▶ Reproduciendo"
        );
    }

    #[test]
    fn update_without_cover_keeps_the_cached_anime_cover() {
        let cover_cache = HashMap::from([(
            "anime-a".to_string(),
            "https://example.com/cover.jpg".to_string(),
        )]);

        assert_eq!(
            cover_url_for_update(&cover_cache, "anime-a", None),
            Some("https://example.com/cover.jpg".into())
        );
    }

    #[test]
    fn update_does_not_reuse_another_animes_cached_cover() {
        let cover_cache = HashMap::from([(
            "anime-a".to_string(),
            "https://example.com/cover.jpg".to_string(),
        )]);

        assert_eq!(cover_url_for_update(&cover_cache, "anime-b", None), None);
    }
}

impl Drop for DiscordRpc {
    fn drop(&mut self) {
        let _ = self.tx.send(Command::Shutdown);

        if let Some(worker) = self.worker.take() {
            let _ = worker.join();
        }
    }
}
