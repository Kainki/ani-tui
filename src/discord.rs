use discord_rich_presence::{activity, DiscordIpc, DiscordIpcClient};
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
        paused: bool,
        stopped: bool,
    },
    Shutdown,
}

struct PlaybackStatus {
    anime_slug: String,
    episode: u32,
    position_secs: u64,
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
            let status = if playback.paused {
                "⏸ Pausado"
            } else {
                "▶ Reproduciendo"
            };
            presence = presence.state(format!(
                "{} · {}",
                status,
                format_duration(playback.position_secs)
            ));

            if !playback.paused {
                let now = SystemTime::now()
                    .duration_since(UNIX_EPOCH)
                    .unwrap_or_default()
                    .as_secs();
                let position = i64::try_from(playback.position_secs).unwrap_or(i64::MAX);
                let start = i64::try_from(now)
                    .unwrap_or(i64::MAX)
                    .saturating_sub(position);
                presence = presence.timestamps(activity::Timestamps::new().start(start));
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

            while let Ok(command) = rx.recv() {
                match command {
                    Command::Update {
                        anime_slug,
                        title,
                        episode,
                        cover_url,
                    } => {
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
                        paused,
                        stopped,
                    } => {
                        let playback = PlaybackStatus {
                            anime_slug: anime_slug.clone(),
                            episode,
                            position_secs,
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
            paused: update.paused,
            stopped: update.stopped,
        });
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
