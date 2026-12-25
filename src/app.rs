use std::collections::HashMap;
use std::fmt::Display;
use std::fs::File;
use std::io::{BufWriter, Write};
use std::path::{Path, PathBuf};
use std::thread;

use anyhow::{Context as _, Result, anyhow};
use chrono::{DateTime, Local};
use egui::{
    Align, Button, Color32, Context, DragValue, Id, Key, KeyboardShortcut, Label, Layout, Modal,
    Modifiers, OpenUrl, PointerButton, Rect, RichText, ScrollArea, Sense, UiBuilder,
    ViewportCommand,
};
use egui_file_dialog::FileDialog;
use egui_material_icons::icons;
use egui_notify::Toasts;
use serde::{Deserialize, Serialize};
use tokio::sync::{mpsc, oneshot, watch};

use crate::accounts::{AccountId, AccountSummary, DataKind, DataSummary};
use crate::activity::{self, format_count};
use crate::monitor::Monitor;
use crate::player_data::ExportSettings;
use crate::update::check_for_app_update;
use crate::{
    AppState, ConfirmationType, LinkStatus, Message, ReloadHandle, State, TracingLevel, admin,
    capture, open_exports_dir, open_log_dir, wish,
};

const INFO_COLOR: Color32 = Color32::from_gray(170);
const HINT_COLOR: Color32 = Color32::from_gray(185);
const SUCCESS_COLOR: Color32 = Color32::from_rgb(0x00, 0xab, 0x3f);
const WARNING_COLOR: Color32 = Color32::from_rgb(0xf0, 0xb4, 0x29);
const ERROR_COLOR: Color32 = Color32::from_rgb(0xef, 0x53, 0x50);

/// Where the activity panel sits over the background art, below its title.
const ACTIVITY_PANEL_MIN: egui::Pos2 = egui::pos2(12., 110.);
const ACTIVITY_PANEL_MAX: egui::Pos2 = egui::pos2(505., 470.);

#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct SavedAppState {
    export_settings: ExportSettings,
    #[serde(default)]
    auto_start_capture: bool,
    log_raw_packets: bool,
    #[serde(default)]
    tracing_level: TracingLevel,
    #[serde(default)]
    nicknames: HashMap<u32, String>,
}

impl SavedAppState {
    /// The user's label for an account, if one has been set.
    fn nickname(&self, uid: u32) -> Option<String> {
        self.nicknames
            .get(&uid)
            .map(|nickname| nickname.trim())
            .filter(|nickname| !nickname.is_empty())
            .map(str::to_string)
    }
}

impl Default for SavedAppState {
    fn default() -> Self {
        Self {
            export_settings: ExportSettings {
                include_characters: true,
                include_artifacts: true,
                include_weapons: true,
                include_materials: true,
                fake_initialize_4th_line: false,
                min_character_level: 1,
                min_character_ascension: 0,
                min_character_constellation: 0,
                min_artifact_level: 0,
                min_artifact_rarity: 5,
                min_weapon_level: 1,
                min_weapon_refinement: 1,
                min_weapon_ascension: 0,
                min_weapon_rarity: 3,
            },
            auto_start_capture: false,
            log_raw_packets: false,
            tracing_level: Default::default(),
            nicknames: HashMap::new(),
        }
    }
}

#[derive(Clone, Debug)]
enum ExportTarget {
    None,
    Clipboard,
    File,
}

pub struct IrminsulApp {
    ui_message_tx: mpsc::UnboundedSender<Message>,
    state_rx: watch::Receiver<AppState>,
    wish_url_rx: watch::Receiver<Option<String>>,
    log_packets_tx: watch::Sender<bool>,
    tracing_reload_handle: ReloadHandle,

    toasts: Toasts,

    power_tools_open: bool,
    bug_report_open: bool,

    capture_settings_open: bool,

    /// The account Genshin Optimizer exports are made from.
    selected_account: Option<AccountId>,
    /// The latest capture the account selection has followed.
    seen_last_capture: Option<(AccountId, DateTime<Local>)>,
    /// An account waiting for confirmation before being forgotten.
    forget_account: Option<AccountId>,

    optimizer_settings_open: bool,
    optimizer_export_rx: Option<oneshot::Receiver<Result<String>>>,
    optimizer_export_account: Option<AccountId>,
    optimizer_save_dialog: Option<FileDialog>,
    optimizer_save_account: Option<AccountId>,
    optimizer_save_path: Option<PathBuf>,
    optimizer_export_target: ExportTarget,
    achievement_export_rx: Option<oneshot::Receiver<Result<String>>>,
    achievement_export_account: Option<AccountId>,
    achievement_save_dialog: Option<FileDialog>,
    achievement_save_account: Option<AccountId>,
    achievement_save_path: Option<PathBuf>,
    achievement_export_target: ExportTarget,

    /// Set when the saved settings asked for capture to start on launch.
    /// The start is delayed until the update check and data load finish.
    auto_start_capture_pending: bool,
    restarting: bool,

    saved_state: SavedAppState,
}

trait ToastError<T> {
    fn toast_error(self, app: &mut IrminsulApp) -> Option<T>;
}

impl<T, E: Display> ToastError<T> for std::result::Result<T, E> {
    fn toast_error(self, app: &mut IrminsulApp) -> Option<T> {
        match self {
            Ok(val) => Some(val),
            Err(e) => {
                activity::error(e.to_string());
                app.toasts.error(e.to_string());
                None
            }
        }
    }
}

fn start_async_runtime(
    egui_ctx: Context,
    log_packets_rx: watch::Receiver<bool>,
    capture_backend: capture::BackendType,
    no_update: bool,
) -> (
    mpsc::UnboundedSender<Message>,
    watch::Receiver<AppState>,
    watch::Receiver<Option<String>>,
) {
    tracing::info!("starting tokio async");
    let (ui_message_tx, mut ui_message_rx) = mpsc::unbounded_channel::<Message>();

    let (state_tx, state_rx) = watch::channel(AppState::new());
    let (wish_url_tx, wish_url_rx) = watch::channel(None);
    let mut updater_state_rx = state_rx.clone();
    let updater_ctx = egui_ctx.clone();
    let update_tx = ui_message_tx.clone();
    thread::spawn(move || {
        let rt = tokio::runtime::Runtime::new().unwrap();

        rt.block_on(async {
            // Before starting the monitor, check for updates if not in debug mode.
            tracing::info!("Checking for update");
            if let Err(e) =
                check_for_app_update(&state_tx, &mut ui_message_rx, &update_tx, no_update).await
            {
                tracing::error!("error checking for update: {e}");
            }

            // Check for wish URL
            tokio::spawn(async move {
                let Ok(mut wish) = wish::Wish::new(wish_url_tx).await else {
                    tracing::error!("Failed to create new wish monitor");
                    return;
                };

                if let Err(e) = wish.monitor().await {
                    tracing::error!("Error monitoring for wishes: {e}");
                }
            });

            // Notify egui of state changes.
            tokio::spawn(async move {
                loop {
                    let _ = updater_state_rx.changed().await;
                    updater_ctx.request_repaint();
                }
            });
            tracing::info!("Starting monitor");
            let monitor = match Monitor::new(
                state_tx,
                ui_message_rx,
                log_packets_rx,
                capture_backend,
            )
            .await
            {
                Ok(monitor) => monitor,
                Err(e) => {
                    tracing::error!("error loading monitor task: {e}");
                    return;
                }
            };
            monitor.run().await;
        });
    });
    tracing::info!("started tokio");
    (ui_message_tx, state_rx, wish_url_rx)
}

impl IrminsulApp {
    pub fn new(
        cc: &eframe::CreationContext<'_>,
        mut tracing_reload_handle: ReloadHandle,
        capture_backend: capture::BackendType,
        no_update: bool,
    ) -> Self {
        egui_extras::install_image_loaders(&cc.egui_ctx);
        egui_material_icons::initialize(&cc.egui_ctx);
        activity::set_repaint_context(cc.egui_ctx.clone());

        let saved_state: SavedAppState = if let Some(storage) = cc.storage {
            eframe::get_value(storage, eframe::APP_KEY).unwrap_or_default()
        } else {
            Default::default()
        };

        tracing_reload_handle.set_filter(saved_state.tracing_level.get_filter());
        let (log_packets_tx, log_packets_rx) = watch::channel(false);
        let (ui_message_tx, state_rx, wish_url_rx) = start_async_runtime(
            cc.egui_ctx.clone(),
            log_packets_rx,
            capture_backend,
            no_update,
        );

        // Raw packet logs are intentionally session-only: they can be very large
        // and should never resume silently after a restart.
        let auto_start_capture_pending = saved_state.auto_start_capture;
        let saved_state = SavedAppState {
            log_raw_packets: false,
            ..saved_state
        };

        // Bottom left is taken by the activity panel.  The margin keeps toasts
        // clear of the footer.
        let toasts = Toasts::default()
            .with_anchor(egui_notify::Anchor::BottomRight)
            .with_margin(egui::vec2(8., 32.));

        Self {
            saved_state,
            ui_message_tx,
            log_packets_tx,
            tracing_reload_handle,
            toasts,
            power_tools_open: false,
            bug_report_open: false,
            capture_settings_open: false,
            selected_account: None,
            seen_last_capture: None,
            forget_account: None,
            optimizer_settings_open: false,
            optimizer_export_rx: None,
            optimizer_export_account: None,
            optimizer_save_dialog: None,
            optimizer_save_account: None,
            optimizer_save_path: None,
            optimizer_export_target: ExportTarget::None,
            achievement_export_rx: None,
            achievement_export_account: None,
            achievement_save_dialog: None,
            achievement_save_account: None,
            achievement_save_path: None,
            achievement_export_target: ExportTarget::None,
            auto_start_capture_pending,
            restarting: false,
            state_rx,
            wish_url_rx,
        }
    }
}

impl eframe::App for IrminsulApp {
    /// Called by the framework to save state before shutdown.
    fn save(&mut self, storage: &mut dyn eframe::Storage) {
        // A blank label is the same as no label; don't store empty entries.
        self.saved_state.nicknames.retain(|_, nickname| {
            *nickname = nickname.trim().to_string();
            !nickname.is_empty()
        });
        eframe::set_value(storage, eframe::APP_KEY, &self.saved_state);
    }

    /// Called each time the UI needs repainting, which may be many times per second.
    fn update(&mut self, ctx: &egui::Context, _frame: &mut eframe::Frame) {
        ctx.style_mut(|style| {
            style.interaction.selectable_labels = false;
            style.interaction.tooltip_delay = 0.25;
        });

        self.toasts.show(ctx);
        if let Some(optimizer_save_dialog) = &mut self.optimizer_save_dialog {
            optimizer_save_dialog.update(ctx);
        }
        if let Some(achievement_save_dialog) = &mut self.achievement_save_dialog {
            achievement_save_dialog.update(ctx);
        }

        egui::CentralPanel::default().show(ctx, |ui| {
            ui.with_layout(egui::Layout::top_down(egui::Align::LEFT), |ui| {
                egui::Image::new(egui::include_image!("../assets/background.webp"))
                    .paint_at(ui, ui.ctx().screen_rect());
            });
            self.activity_panel(ui);

            ui.vertical(|ui| {
                self.title_bar(ui);
                ui.add_space(25.);

                // Handle power tools here instead of main UI to allow it to be opened
                // in other app states.
                let power_tools_shortcut = KeyboardShortcut {
                    modifiers: Modifiers {
                        command: true,
                        shift: true,
                        ..Default::default()
                    },
                    logical_key: Key::P,
                };
                ui.ctx().input_mut(|i| {
                    if i.consume_shortcut(&power_tools_shortcut) {
                        self.power_tools_open = true;
                    }
                });

                if self.power_tools_open {
                    let modal = Modal::new(Id::new("Power Tools")).show(ui.ctx(), |ui| {
                        self.power_tools_modal(ui);
                    });
                    if modal.should_close() {
                        self.power_tools_open = false;
                    }
                }

                if self.bug_report_open {
                    let modal = Modal::new(Id::new("Bug Report")).show(ui.ctx(), |ui| {
                        self.bug_report_modal(ui);
                    });
                    if modal.should_close() {
                        self.bug_report_open = false;
                    }
                }

                let panel_height = (ui.available_height() - 28.).max(0.);
                ui.horizontal_top(|ui| {
                    ui.add_space(525.);
                    let state = self.state_rx.borrow_and_update().clone();
                    if matches!(state.state, State::Main) && self.auto_start_capture_pending {
                        self.auto_start_capture_pending = false;
                        if let Err(e) = self.ui_message_tx.send(Message::StartCapture) {
                            tracing::error!("Failed to send auto start message: {e}");
                        }
                    }
                    ui.vertical(|ui| {
                        ScrollArea::vertical()
                            .max_height(panel_height)
                            .auto_shrink([false, true])
                            .show(ui, |ui| match state.state {
                                State::Starting => (),
                                State::CheckingForUpdate => self.checking_for_update_ui(ui),
                                State::WaitingForUpdateConfirmation(status) => {
                                    self.waiting_for_update_confirmation_ui(ui, status)
                                }
                                State::Updating => self.updating_ui(ui),
                                State::Updated { needs_caps } => self.updated_ui(ui, needs_caps),
                                State::CheckingForData => self.checking_for_data_ui(ui),
                                State::WaitingForDownloadConfirmation(confirmation_type) => {
                                    self.waiting_for_download_confirmation_ui(ui, confirmation_type)
                                }
                                State::Downloading => self.load_data_ui(ui),
                                State::Main => self.main_ui(ui, &state),
                            });
                    });
                });
            });

            ui.with_layout(egui::Layout::bottom_up(egui::Align::RIGHT), |ui| {
                ui.horizontal(|ui| {
                    let discord_icon = egui::include_image!("../assets/discord.svg");
                    if ui
                        .add(
                            Button::image(discord_icon)
                                .frame(false)
                                .image_tint_follows_text_color(true),
                        )
                        .clicked()
                    {
                        ui.ctx()
                            .open_url(OpenUrl::new_tab("https://discord.gg/aQqdZPHEpP"));
                    }

                    use egui::special_emojis::GITHUB;
                    if ui
                        .add(Button::new(RichText::new(GITHUB).size(16.)).frame(false))
                        .clicked()
                    {
                        ui.ctx()
                            .open_url(OpenUrl::new_tab("https://github.com/ujjukumar/irminsul"));
                    }

                    let button = ui.add(
                        Button::new(
                            RichText::new(egui_material_icons::icons::ICON_BUG_REPORT).size(16.),
                        )
                        .frame(false),
                    );
                    if button.clicked() {
                        self.bug_report_open = true;
                    }
                    ui.label(env!("CARGO_PKG_VERSION").to_string());
                    egui::warn_if_debug_build(ui);
                });
            });
        });
    }
}

impl IrminsulApp {
    fn title_bar(&self, ui: &mut egui::Ui) {
        let (_, button_width) = egui::Sides::new().show(
            ui,
            |_ui| {},
            |ui| {
                // `Sides` lays out the right closure right-to-left, so Close comes first.
                let close = ui.add(
                    Button::new(RichText::new(egui_material_icons::icons::ICON_CLOSE).size(24.))
                        .frame(false),
                );
                if close.clicked() {
                    ui.ctx().send_viewport_cmd(egui::ViewportCommand::Close);
                }
                let minimize = ui.add(
                    Button::new(RichText::new(egui_material_icons::icons::ICON_MINIMIZE).size(24.))
                        .frame(false),
                );
                if minimize.clicked() {
                    ui.ctx().send_viewport_cmd(ViewportCommand::Minimized(true));
                }
                close.rect.width() + ui.spacing().item_spacing.x + minimize.rect.width()
            },
        );

        let app_rect = ui.max_rect();

        let title_bar_height = 32.0;
        let title_bar_rect = {
            let mut rect = app_rect;
            rect.max.y = rect.min.y + title_bar_height;
            rect.max.x -= button_width;
            rect
        };

        let response = ui.interact(
            title_bar_rect,
            Id::new("title_bar"),
            Sense::click_and_drag(),
        );

        if response.drag_started_by(PointerButton::Primary) {
            ui.ctx().send_viewport_cmd(ViewportCommand::StartDrag);
        }
    }

    fn checking_for_update_ui(&self, ui: &mut egui::Ui) {
        ui.horizontal(|ui| {
            ui.label("Checking for Irminsul updates".to_string());
        });
    }

    fn waiting_for_update_confirmation_ui(&self, ui: &mut egui::Ui, version: String) {
        ui.label(format!(
            "Update {} available.  Download and install?",
            version
        ));

        ui.horizontal(|ui| {
            if ui.add(egui::Button::new("Yes")).clicked()
                && let Err(e) = self.ui_message_tx.send(Message::UpdateAcknowledged)
            {
                tracing::error!("Unable to send UI message: {e}");
            }
            if ui.add(egui::Button::new("No")).clicked()
                && let Err(e) = self.ui_message_tx.send(Message::UpdateCanceled)
            {
                tracing::error!("Unable to send UI message: {e}");
            }
        });
    }

    fn updating_ui(&self, ui: &mut egui::Ui) {
        ui.horizontal(|ui| {
            ui.label("Downloading and updating...".to_string());
            ui.spinner();
        });
    }

    /// Relaunch Irminsul and close this instance.
    ///
    /// Uses the executable's own path rather than argv[0], which may be a bare
    /// name that only resolves through PATH, or be relative to a directory we
    /// are no longer in.
    fn restart(&mut self, ui: &mut egui::Ui) {
        match std::env::current_exe() {
            Ok(exe_path) => {
                let _ = std::process::Command::new(exe_path).spawn();
            }
            Err(e) => tracing::error!("unable to find Irminsul to restart it: {e}"),
        }
        ui.ctx().send_viewport_cmd(egui::ViewportCommand::Close);
        self.restarting = true;
    }

    fn updated_ui(&mut self, ui: &mut egui::Ui, needs_caps: bool) {
        if needs_caps {
            return self.update_reset_permissions_ui(ui);
        }

        ui.horizontal(|ui| {
            ui.label("Updated. Restarting...".to_string());
        });
        if !self.restarting {
            self.restart(ui);
        }
    }

    /// Shown when the update dropped the packet capture permissions the user
    /// had granted.  Restarting without re-granting them just lands in the
    /// missing permissions dialog, so ask here instead of restarting straight
    /// away.
    fn update_reset_permissions_ui(&mut self, ui: &mut egui::Ui) {
        let exe_path = admin::current_exe_path();
        let command = admin::setcap_command(&exe_path);

        ui.label("Updated.  The update reset Irminsul's packet capture");
        ui.label("permissions.  Re-grant them with:");
        ui.add_space(5.0);
        ui.label(&command);
        ui.add_space(5.0);

        ui.horizontal(|ui| {
            if ui.button("Copy").clicked() {
                ui.ctx().copy_text(command.clone());
            }
            if ui.button("Restart").clicked() && !self.restarting {
                self.restart(ui);
            }
        });
    }

    fn checking_for_data_ui(&self, ui: &mut egui::Ui) {
        ui.horizontal(|ui| {
            ui.label("Checking for game data updates".to_string());
        });
    }

    fn waiting_for_download_confirmation_ui(
        &self,
        ui: &mut egui::Ui,
        confirmation_type: ConfirmationType,
    ) {
        let label = match confirmation_type {
            ConfirmationType::Initial => "Irminsul needs to download initial data",
            ConfirmationType::Update => "New data available",
        };
        ui.label(label.to_string());
        if ui.add(egui::Button::new("Download")).clicked()
            && let Err(e) = self.ui_message_tx.send(Message::DownloadAcknowledged)
        {
            tracing::error!("Unable to send UI message{e}");
        }
    }

    fn load_data_ui(&self, ui: &mut egui::Ui) {
        ui.horizontal(|ui| {
            ui.label("Downloading Data".to_string());
            ui.spinner();
        });
    }

    fn main_ui(&mut self, ui: &mut egui::Ui, app_state: &AppState) {
        self.sync_selected_account(app_state);

        if self.capture_settings_open {
            let modal = Modal::new(Id::new("Capture Settings")).show(ui.ctx(), |ui| {
                self.capture_settings_modal(ui);
            });
            if modal.should_close() {
                self.capture_settings_open = false;
            }
        }

        if self.optimizer_settings_open {
            let modal = Modal::new(Id::new("Optimizer Settings")).show(ui.ctx(), |ui| {
                self.optimizer_settings_modal(ui);
            });
            if modal.should_close() {
                self.optimizer_settings_open = false;
            }
        }

        if let Some(id) = self.forget_account {
            let modal = Modal::new(Id::new("Forget Account")).show(ui.ctx(), |ui| {
                self.forget_account_modal(ui, id);
            });
            if modal.should_close() {
                self.forget_account = None;
            }
        }

        self.capture_ui(ui, app_state);
        ui.separator();
        self.genshin_optimizer_ui(ui, app_state);
        ui.separator();
        self.wish_ui(ui);
        ui.separator();
        self.achievement_ui(ui, app_state);
    }

    /// Selects the account that was just captured, so exporting right after
    /// a capture exports that account.
    fn sync_selected_account(&mut self, app_state: &AppState) {
        if app_state.last_capture != self.seen_last_capture {
            self.seen_last_capture = app_state.last_capture;
            if let Some((id, _)) = app_state.last_capture {
                self.selected_account = Some(id);
            }
        }

        let selection_exists = self
            .selected_account
            .is_some_and(|id| app_state.accounts.iter().any(|account| account.id == id));
        if !selection_exists {
            self.selected_account = app_state
                .accounts
                .iter()
                .max_by_key(|account| account.last_captured())
                .map(|account| account.id);
        }
    }

    fn selected_account<'a>(&self, app_state: &'a AppState) -> Option<&'a AccountSummary> {
        let id = self.selected_account?;
        app_state.accounts.iter().find(|account| account.id == id)
    }

    fn capture_ui(&mut self, ui: &mut egui::Ui, app_state: &AppState) {
        ui.vertical(|ui| {
            egui::Sides::new().show(
                ui,
                |ui| {
                    Self::section_header(ui, "Packet Capture");
                },
                |ui| {
                    if ui
                        .button(egui_material_icons::icons::ICON_SETTINGS)
                        .clicked()
                    {
                        self.capture_settings_open = true;
                    }

                    if app_state.capturing {
                        if ui.button(egui_material_icons::icons::ICON_PAUSE).clicked() {
                            let _ = self.ui_message_tx.send(Message::StopCapture);
                        }
                    } else if ui
                        .button(egui_material_icons::icons::ICON_PLAY_ARROW)
                        .clicked()
                    {
                        let _ = self.ui_message_tx.send(Message::StartCapture);
                    }
                },
            );
        });
        Self::link_status_ui(ui, app_state.link);
        ui.add_space(4.);
        self.accounts_ui(ui, app_state);
    }

    fn link_status_ui(ui: &mut egui::Ui, link: LinkStatus) {
        let (icon, text, color) = match link {
            LinkStatus::Stopped => (
                icons::ICON_RADIO_BUTTON_UNCHECKED,
                "Not capturing",
                INFO_COLOR,
            ),
            LinkStatus::WaitingForGame => (
                icons::ICON_HOURGLASS_EMPTY,
                "Waiting for Genshin to connect",
                INFO_COLOR,
            ),
            LinkStatus::MissedLogin => (
                icons::ICON_WARNING,
                "Missed the login, relaunch Genshin",
                WARNING_COLOR,
            ),
            LinkStatus::Connecting => (icons::ICON_SYNC, "Genshin is connecting", INFO_COLOR),
            LinkStatus::LoggingIn => (icons::ICON_SYNC, "Login seen, finding key", INFO_COLOR),
            LinkStatus::Decrypting => (
                icons::ICON_CHECK_CIRCLE,
                "Decrypting game traffic",
                SUCCESS_COLOR,
            ),
            LinkStatus::DecryptFailed => (
                icons::ICON_ERROR,
                "Can't decrypt, see activity log",
                ERROR_COLOR,
            ),
            LinkStatus::CaptureFailed => (
                icons::ICON_ERROR,
                "Capture failed, see activity log",
                ERROR_COLOR,
            ),
        };
        ui.label(RichText::new(format!("{icon} {text}")).color(color));
    }

    fn accounts_ui(&mut self, ui: &mut egui::Ui, app_state: &AppState) {
        if app_state.accounts.is_empty() {
            ui.label(RichText::new("No account data captured yet").weak());
            return;
        }

        for account in &app_state.accounts {
            let nickname = match account.id {
                AccountId::Uid(uid) => self.saved_state.nickname(uid),
                _ => None,
            };
            egui::Sides::new().show(
                ui,
                |ui| {
                    let label = match &nickname {
                        Some(nickname) => format!("{} ({nickname})", account.id),
                        None => account.id.to_string(),
                    };
                    ui.radio_value(&mut self.selected_account, Some(account.id), label)
                        .on_hover_text("Export this account to Genshin Optimizer");
                },
                |ui| {
                    if ui
                        .small_button(icons::ICON_DELETE)
                        .on_hover_text("Forget this account's captured data")
                        .clicked()
                    {
                        self.forget_account = Some(account.id);
                    }
                },
            );
            ui.horizontal(|ui| {
                ui.add_space(24.);
                Self::data_badge(ui, icons::ICON_PERSON, DataKind::Characters, account);
                Self::data_badge(ui, icons::ICON_BACKPACK, DataKind::Items, account);
                Self::data_badge(ui, icons::ICON_TROPHY, DataKind::Achievements, account);
                if let Some(last_captured) = account.last_captured() {
                    ui.label(
                        RichText::new(format_capture_time(last_captured))
                            .size(12.)
                            .weak(),
                    )
                    .on_hover_text(format!(
                        "Last captured {}",
                        last_captured.format("%b %-d, %H:%M")
                    ));
                }
            });
            if let AccountId::Uid(uid) = account.id {
                ui.horizontal(|ui| {
                    ui.add_space(24.);
                    ui.label(RichText::new("Label:").size(12.).weak());
                    let nickname = self.saved_state.nicknames.entry(uid).or_default();
                    ui.add(
                        egui::TextEdit::singleline(nickname)
                            .desired_width(140.)
                            .hint_text("optional name"),
                    )
                    .on_hover_text("Shown next to the UID instead of replacing it");
                });
            }
        }
    }

    fn data_badge(ui: &mut egui::Ui, icon: &str, kind: DataKind, account: &AccountSummary) {
        let data: Option<DataSummary> = account.get(kind);
        let (text, tooltip) = match data {
            Some(data) => (
                RichText::new(format!("{icon} {}", format_count(data.count))).size(12.),
                format!(
                    "{} {} captured {}",
                    format_count(data.count),
                    kind.noun(),
                    data.captured_at.format("%b %-d, %H:%M")
                ),
            ),
            None => (
                RichText::new(format!("{icon} -")).size(12.).weak(),
                format!("No {} captured yet", kind.noun()),
            ),
        };
        ui.label(text).on_hover_text(tooltip);
    }

    fn forget_account_modal(&mut self, ui: &mut egui::Ui, id: AccountId) {
        ui.set_width(300.0);
        ui.heading("Forget Account");
        ui.separator();
        ui.label(format!(
            "Forget the captured data for {id}?  It will need to be captured again before it can be exported."
        ));
        ui.separator();
        egui::Sides::new().show(
            ui,
            |_ui| {},
            |ui| {
                if ui.button("Forget").clicked() {
                    if let AccountId::Uid(uid) = id {
                        self.saved_state.nicknames.remove(&uid);
                    }
                    let _ = self.ui_message_tx.send(Message::ForgetAccount(id));
                    ui.close()
                }
                if ui.button("Cancel").clicked() {
                    ui.close()
                }
            },
        );
    }

    fn genshin_optimizer_ui(&mut self, ui: &mut egui::Ui, app_state: &AppState) {
        self.optimizer_handle_export(ui).toast_error(self);

        let selected = self.selected_account(app_state);
        let export_account = selected
            .filter(|account| account.can_export_optimizer())
            .map(|account| account.id);
        let disabled_reason = match selected {
            None => "Capture an account first".to_string(),
            Some(account) => format!("{} is missing characters or items", account.id),
        };

        ui.vertical(|ui| {
            egui::Sides::new().show(
                ui,
                |ui| {
                    Self::section_header(ui, "Genshin Optimizer");
                },
                |ui| {
                    if ui
                        .button(egui_material_icons::icons::ICON_SETTINGS)
                        .clicked()
                    {
                        self.optimizer_settings_open = true;
                    }

                    if ui
                        .button(icons::ICON_FOLDER_OPEN)
                        .on_hover_text("Open the folder where captures are exported automatically")
                        .clicked()
                    {
                        thread::spawn(|| {
                            let _ = open_exports_dir();
                        });
                    }

                    ui.add_enabled_ui(
                        export_account.is_some() && self.optimizer_export_rx.is_none(),
                        |ui| {
                            let target =
                                export_account.map(|id| id.to_string()).unwrap_or_default();

                            if ui
                                .button(egui_material_icons::icons::ICON_DOWNLOAD)
                                .on_hover_text(format!("Save {target} to a file"))
                                .on_disabled_hover_text(&disabled_reason)
                                .clicked()
                                && let Some(id) = export_account
                            {
                                let now = Local::now();
                                let mut optimizer_save_dialog = FileDialog::new()
                                    .add_file_filter_extensions("JSON files", vec!["json"])
                                    .default_file_name(&format!(
                                        "genshin_export_{}_{}.json",
                                        id.file_tag(),
                                        now.format("%Y-%m-%d_%H-%M")
                                    ));
                                optimizer_save_dialog.save_file();
                                self.optimizer_save_dialog = Some(optimizer_save_dialog);
                                self.optimizer_save_account = Some(id);
                            }

                            if let Some(optimizer_save_dialog) = &mut self.optimizer_save_dialog
                                && let Some(path) = optimizer_save_dialog.take_picked()
                                && let Some(id) = self.optimizer_save_account.take()
                            {
                                self.optimizer_save_path = Some(path);
                                self.genshin_optimizer_request_export(id, ExportTarget::File);
                            }

                            if ui
                                .button(egui_material_icons::icons::ICON_CONTENT_PASTE_GO)
                                .on_hover_text(format!("Copy {target} to the clipboard"))
                                .on_disabled_hover_text(&disabled_reason)
                                .clicked()
                                && let Some(id) = export_account
                            {
                                self.genshin_optimizer_request_export(id, ExportTarget::Clipboard);
                            }
                        },
                    );
                },
            );
        });
    }

    fn genshin_optimizer_request_export(&mut self, id: AccountId, target: ExportTarget) {
        let (tx, rx) = oneshot::channel();
        let _ = self.ui_message_tx.send(Message::ExportGenshinOptimizer(
            id,
            self.saved_state.export_settings.clone(),
            tx,
        ));
        self.optimizer_export_target = target;
        self.optimizer_export_rx = Some(rx);
        self.optimizer_export_account = Some(id);
    }

    fn wish_ui(&mut self, ui: &mut egui::Ui) {
        let wish_url = self.wish_url_rx.borrow_and_update().clone();
        ui.vertical(|ui| {
            egui::Sides::new().show(
                ui,
                |ui| {
                    Self::section_header(ui, "Wish History");
                    ui.label(egui_material_icons::icons::ICON_HELP)
                        .on_hover_text("Click the Copy icon to copy the wish URL to the clipboard.  Paste this into paimon.moe using the Manual auto-import method.");
                },
                |ui| {
                    ui.add_enabled_ui(wish_url.is_some(), |ui| {
                        let button = ui
                            .button(egui_material_icons::icons::ICON_CONTENT_PASTE_GO)
                            .on_disabled_hover_text("Open Wish History in Genshin first");
                        if button.clicked()
                            && let Some(url) = wish_url.as_ref()
                        {
                            ui.ctx().copy_text(url.clone());
                            self.toasts.info("Wish history URL copied to clipboard");
                            activity::success("Copied the wish history URL to the clipboard");
                        }
                    });
                },
            );
        });
    }

    fn power_tools_modal(&mut self, ui: &mut egui::Ui) {
        ui.set_width(300.0);
        ui.heading("Power Tools");
        ui.separator();
        if ui
            .checkbox(&mut self.saved_state.log_raw_packets, "Log raw packets")
            .changed()
        {
            let _ = self.log_packets_tx.send(self.saved_state.log_raw_packets);
        };
        let prev_level = self.saved_state.tracing_level;
        egui::ComboBox::from_label("Logging Level")
            .selected_text(format!("{}", self.saved_state.tracing_level))
            .show_ui(ui, |ui| {
                ui.selectable_value(
                    &mut self.saved_state.tracing_level,
                    TracingLevel::Default,
                    "Default",
                );
                ui.selectable_value(
                    &mut self.saved_state.tracing_level,
                    TracingLevel::VerboseInfo,
                    "Verbose Info",
                );
                ui.selectable_value(
                    &mut self.saved_state.tracing_level,
                    TracingLevel::VerboseDebug,
                    "Verbose Debug",
                );
                ui.selectable_value(
                    &mut self.saved_state.tracing_level,
                    TracingLevel::VerboseTrace,
                    "Verbose Trace",
                );
            });
        if prev_level != self.saved_state.tracing_level {
            self.tracing_reload_handle
                .set_filter(self.saved_state.tracing_level.get_filter());
        }
        ui.end_row();
        ui.separator();
        egui::Sides::new().show(
            ui,
            |_ui| {},
            |ui| {
                if ui.button("Ok").clicked() {
                    ui.close()
                }
            },
        );
    }

    fn bug_report_modal(&mut self, ui: &mut egui::Ui) {
        ui.set_width(300.0);
        ui.heading("Bug Report");
        ui.separator();
        ui.label("When filing a bug, please include the latest log file:");
        if ui.button("Open log directory").clicked() {
            thread::spawn(|| {
                let _ = open_log_dir();
            });
        }
        ui.separator();
        egui::Sides::new().show(
            ui,
            |_ui| {},
            |ui| {
                if ui.button("New GitHub Issue").clicked() {
                    ui.ctx().open_url(OpenUrl::new_tab(
                        "https://github.com/ujjukumar/irminsul/issues/new",
                    ));
                    ui.close()
                }
                if ui.button("Cancel").clicked() {
                    ui.close()
                }
            },
        );
    }

    fn capture_settings_modal(&mut self, ui: &mut egui::Ui) {
        ui.set_width(300.0);
        ui.heading("Capture Settings");
        ui.separator();
        ui.checkbox(
            &mut self.saved_state.auto_start_capture,
            "Start capture on Irminsul launch",
        );
        ui.separator();
        egui::Sides::new().show(
            ui,
            |_ui| {},
            |ui| {
                if ui.button("Ok").clicked() {
                    ui.close()
                }
            },
        );
    }

    fn optimizer_settings_modal(&mut self, ui: &mut egui::Ui) {
        ui.set_width(300.0);
        ui.heading("Genshin Optimizer Settings");
        ui.separator();
        let body_height = (ui.available_height() - 40.0).max(120.0);
        egui::ScrollArea::vertical()
            .max_height(body_height)
            .show(ui, |ui| {
                ui.checkbox(
                    &mut self.saved_state.export_settings.include_characters,
                    "Characters",
                );
                ui.horizontal(|ui| {
                    ui.add_space(20.);
                    egui::Grid::new("char_options")
                        .striped(true)
                        .show(ui, |ui| {
                            ui.label("Min level".to_string());
                            ui.add(
                                DragValue::new(&mut self.saved_state.export_settings.min_character_level)
                                    .range(1..=90),
                            );
                            ui.end_row();
                            ui.label("Min ascension".to_string());
                            ui.add(
                                DragValue::new(
                                    &mut self.saved_state.export_settings.min_character_ascension,
                                )
                                .range(0..=6),
                            );
                            ui.end_row();
                            ui.label("Min constellation".to_string());
                            ui.add(
                                DragValue::new(
                                    &mut self.saved_state.export_settings.min_character_constellation,
                                )
                                .range(0..=6),
                            );
                            ui.end_row();
                        });
                });
                ui.checkbox(
                    &mut self.saved_state.export_settings.include_artifacts,
                    "Artifacts",
                );
                ui.horizontal(|ui| {
                    ui.add_space(20.);
                    egui::Grid::new("artifact_options")
                        .striped(true)
                        .show(ui, |ui| {
                            ui.label("Min level".to_string());
                            ui.add(
                                DragValue::new(&mut self.saved_state.export_settings.min_artifact_level)
                                    .range(0..=20),
                            );
                            ui.end_row();
                            ui.label("Min rarity".to_string());
                            ui.add(
                                DragValue::new(&mut self.saved_state.export_settings.min_artifact_rarity)
                                    .range(0..=6),
                            );
                            ui.end_row();
                        });
                });
                ui.checkbox(
                    &mut self.saved_state.export_settings.include_weapons,
                    "Weapons",
                );
                ui.horizontal(|ui| {
                    ui.add_space(20.);
                    egui::Grid::new("weapon_options")
                        .striped(true)
                        .show(ui, |ui| {
                            ui.label("Min level".to_string());
                            ui.add(
                                DragValue::new(&mut self.saved_state.export_settings.min_weapon_level)
                                    .range(1..=90),
                            );
                            ui.end_row();

                            ui.label("Min refinement".to_string());
                            ui.add(
                                DragValue::new(&mut self.saved_state.export_settings.min_weapon_refinement)
                                    .range(1..=5),
                            );
                            ui.end_row();

                            ui.label("Min ascension".to_string());
                            ui.add(
                                DragValue::new(&mut self.saved_state.export_settings.min_weapon_ascension)
                                    .range(0..=6),
                            );
                            ui.end_row();

                            ui.label("Min rarity".to_string());
                            ui.add(
                                DragValue::new(&mut self.saved_state.export_settings.min_weapon_rarity)
                                    .range(1..=5),
                            );
                            ui.end_row();
                        });
                });
                ui.checkbox(
                    &mut self.saved_state.export_settings.include_materials,
                    "Materials",
                );
                ui.checkbox(
                    &mut self.saved_state.export_settings.fake_initialize_4th_line,
                    "Fake level-up 5* artifacts with unactivated stats (hover for more info)"
                ).on_hover_text(
                    "Genshin Optimizer still internally treats 5* 3-liners like pre-6.0, where the new stat is \"hidden\" and unknown to GO's optimizer.\nThis is a temporary workaround by activating that last stat line, but to prevent unintended effects, the artifacts are set to level 4, mimicking the player leveling it up.\nThe last line *should* be the unlockable 4th line."
                );
            });
        ui.separator();
        egui::Sides::new().show(
            ui,
            |_ui| {},
            |ui| {
                if ui.button("Ok").clicked() {
                    ui.close()
                }
            },
        );
    }

    fn optimizer_handle_export(&mut self, ui: &mut egui::Ui) -> Result<()> {
        use tokio::sync::oneshot::error::TryRecvError;

        let Some(mut rx) = self.optimizer_export_rx.take() else {
            return Ok(());
        };

        let json = match rx.try_recv() {
            Ok(result) => result?,
            Err(TryRecvError::Empty) => {
                self.optimizer_export_rx = Some(rx);
                ui.ctx().request_repaint();
                return Ok(());
            }
            Err(TryRecvError::Closed) => return Err(anyhow!("export task ended without a result")),
        };
        let account = self
            .optimizer_export_account
            .take()
            .map(|id| id.to_string())
            .unwrap_or_else(|| "Genshin Optimizer data".to_string());

        match self.optimizer_export_target {
            ExportTarget::None => {
                tracing::warn!("Unexpected json export");
            }
            ExportTarget::Clipboard => {
                self.optimizer_save_to_clipboard(ui, json, &account)?;
            }
            ExportTarget::File => {
                let path = self
                    .optimizer_save_path
                    .take()
                    .ok_or_else(|| anyhow!("No save file path set"))?;
                self.save_to_file(json, &account, &path)?;
            }
        }

        self.optimizer_export_target = ExportTarget::None;
        Ok(())
    }

    fn optimizer_save_to_clipboard(
        &mut self,
        ui: &mut egui::Ui,
        json: String,
        account: &str,
    ) -> Result<()> {
        ui.ctx().copy_text(json);
        self.toasts.info(format!("{account} copied to clipboard"));
        activity::success(format!(
            "Copied {account} to the clipboard for Genshin Optimizer"
        ));
        Ok(())
    }

    fn save_to_file(&mut self, json: String, account: &str, path: &Path) -> Result<()> {
        let file = File::create(path).with_context(|| format!("Unable to open file {path:?}"))?;
        let mut writer = BufWriter::new(file);
        writer.write_all(json.as_bytes())?;

        self.toasts.info(format!("{account} saved to file"));
        activity::success(format!("Saved {account} to {}", path.display()));
        Ok(())
    }

    fn achievement_ui(&mut self, ui: &mut egui::Ui, app_state: &AppState) {
        self.achievement_handle_export(ui).toast_error(self);

        let selected = self.selected_account(app_state);
        let export_account = selected
            .filter(|account| account.achievements.is_some())
            .map(|account| account.id);
        let disabled_reason = match selected {
            None => "Capture an account first",
            Some(account) if account.achievements.is_none() => {
                "No achievements captured for this account"
            }
            Some(_) => "",
        };

        egui::Sides::new().show(
            ui,
            |ui| Self::section_header(ui, "Achievement Export"),
            |ui| {
                ui.add_enabled_ui(
                    export_account.is_some() && self.achievement_export_rx.is_none(),
                    |ui| {
                        let target = export_account.map(|id| id.to_string()).unwrap_or_default();

                        if ui
                            .button(icons::ICON_DOWNLOAD)
                            .on_hover_text(format!("Save {target} to a file"))
                            .on_disabled_hover_text(disabled_reason)
                            .clicked()
                            && let Some(id) = export_account
                        {
                            let now = Local::now();
                            let mut achievement_save_dialog = FileDialog::new()
                                .add_file_filter_extensions("JSON files", vec!["json"])
                                .default_file_name(&format!(
                                    "achievements_{}_{}.json",
                                    id.file_tag(),
                                    now.format("%Y-%m-%d_%H-%M")
                                ));
                            achievement_save_dialog.save_file();
                            self.achievement_save_dialog = Some(achievement_save_dialog);
                            self.achievement_save_account = Some(id);
                        }

                        if let Some(achievement_save_dialog) = &mut self.achievement_save_dialog
                            && let Some(path) = achievement_save_dialog.take_picked()
                            && let Some(id) = self.achievement_save_account.take()
                        {
                            self.achievement_save_path = Some(path);
                            self.achievement_request_export(id, ExportTarget::File);
                        }

                        if ui
                            .button(icons::ICON_CONTENT_PASTE_GO)
                            .on_hover_text(format!("Copy {target} to the clipboard"))
                            .on_disabled_hover_text(disabled_reason)
                            .clicked()
                            && let Some(id) = export_account
                        {
                            self.achievement_request_export(id, ExportTarget::Clipboard);
                        }
                    },
                );
            },
        );
        ui.label("Exports captured achievement IDs and completion fields as Irminsul JSON.");
    }

    fn achievement_request_export(&mut self, id: AccountId, target: ExportTarget) {
        let (tx, rx) = oneshot::channel();
        let _ = self.ui_message_tx.send(Message::ExportAchievements(id, tx));
        self.achievement_export_account = Some(id);
        self.achievement_export_target = target;
        self.achievement_export_rx = Some(rx);
    }

    fn achievement_handle_export(&mut self, ui: &mut egui::Ui) -> Result<()> {
        use tokio::sync::oneshot::error::TryRecvError;

        let Some(mut rx) = self.achievement_export_rx.take() else {
            return Ok(());
        };
        let json = match rx.try_recv() {
            Ok(result) => result?,
            Err(TryRecvError::Empty) => {
                self.achievement_export_rx = Some(rx);
                ui.ctx().request_repaint();
                return Ok(());
            }
            Err(TryRecvError::Closed) => {
                return Err(anyhow!("achievement export task ended without a result"));
            }
        };
        let account = self
            .achievement_export_account
            .take()
            .map(|id| id.to_string())
            .unwrap_or_else(|| "Achievements".to_string());

        match self.achievement_export_target {
            ExportTarget::None => tracing::warn!("Unexpected achievement export"),
            ExportTarget::Clipboard => {
                ui.ctx().copy_text(json);
                self.toasts
                    .info(format!("{account} achievements copied to clipboard"));
                activity::success(format!("Copied {account} achievements to the clipboard"));
            }
            ExportTarget::File => {
                let path = self
                    .achievement_save_path
                    .take()
                    .ok_or_else(|| anyhow!("No save file path set"))?;
                self.save_to_file(json, &account, &path)?;
            }
        }
        self.achievement_export_target = ExportTarget::None;
        Ok(())
    }

    fn section_header(ui: &mut egui::Ui, name: &str) {
        ui.label(RichText::new(name).size(18.));
    }

    /// A log of what Irminsul is doing, drawn over the background art.
    fn activity_panel(&mut self, ui: &mut egui::Ui) {
        let rect = Rect::from_min_max(ACTIVITY_PANEL_MIN, ACTIVITY_PANEL_MAX);
        ui.painter()
            .rect_filled(rect, 8., Color32::from_black_alpha(170));

        let mut ui = ui.new_child(
            UiBuilder::new()
                .id_salt("activity_panel")
                .max_rect(rect.shrink(10.))
                .layout(Layout::top_down(Align::LEFT)),
        );

        egui::Sides::new().show(
            &mut ui,
            |ui| {
                Self::section_header(ui, "Activity");
            },
            |ui| {
                if ui
                    .button(icons::ICON_FOLDER_OPEN)
                    .on_hover_text("Open the detailed log folder")
                    .clicked()
                {
                    thread::spawn(|| {
                        let _ = open_log_dir();
                    });
                }
                if ui
                    .button(icons::ICON_DELETE_SWEEP)
                    .on_hover_text("Clear the activity log")
                    .clicked()
                {
                    activity::clear();
                }
            },
        );
        ui.separator();

        let entries = activity::entries();
        ScrollArea::vertical()
            .auto_shrink([false, false])
            .stick_to_bottom(true)
            .show(&mut ui, |ui| {
                if entries.is_empty() {
                    ui.label(RichText::new("Nothing has happened yet").weak());
                }
                for entry in &entries {
                    Self::activity_entry(ui, entry);
                }
            });
    }

    fn activity_entry(ui: &mut egui::Ui, entry: &activity::Entry) {
        let (icon, color) = match entry.level {
            activity::Level::Info => (icons::ICON_INFO, INFO_COLOR),
            activity::Level::Success => (icons::ICON_CHECK_CIRCLE, SUCCESS_COLOR),
            activity::Level::Warning => (icons::ICON_WARNING, WARNING_COLOR),
            activity::Level::Error => (icons::ICON_ERROR, ERROR_COLOR),
        };

        let mut message = RichText::new(if entry.repeats > 1 {
            format!("{} (×{})", entry.message, entry.repeats)
        } else {
            entry.message.clone()
        });
        if matches!(
            entry.level,
            activity::Level::Warning | activity::Level::Error
        ) {
            message = message.color(color);
        }

        ui.horizontal_top(|ui| {
            ui.label(
                RichText::new(entry.time.format("%H:%M:%S").to_string())
                    .monospace()
                    .size(11.)
                    .weak(),
            );
            ui.label(RichText::new(icon).color(color));
            ui.vertical(|ui| {
                ui.add(Label::new(message).wrap());
                if let Some(hint) = &entry.hint {
                    ui.add(Label::new(RichText::new(hint).size(12.).color(HINT_COLOR)).wrap());
                }
            });
        });
        ui.add_space(2.);
    }
}

/// A short capture time: the time of day for today's captures, otherwise
/// the date.
fn format_capture_time(time: DateTime<Local>) -> String {
    if time.date_naive() == Local::now().date_naive() {
        time.format("%H:%M").to_string()
    } else {
        time.format("%b %-d").to_string()
    }
}
