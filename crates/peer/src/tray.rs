use homedrive_core::engine::HomeDriveEngine;
use homedrive_core::model::SyncProgressSnapshot;
use std::sync::Arc;

const ICON_SIZE: usize = 32;

#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub enum TrayVisualState {
    Idle,
    Syncing(u8),
    PausedUntrusted,
    PausedUser,
    Alert,
}

impl TrayVisualState {
    pub fn from_snapshot(s: &SyncProgressSnapshot) -> Self {
        if !s.network_trusted {
            Self::PausedUntrusted
        } else if s.paused_by_user {
            Self::PausedUser
        } else if s.pending_conflicts > 0 || s.storage_full_alert {
            Self::Alert
        } else if s.active_transfers > 0 || s.draining_bytes_remaining > 0 {
            Self::Syncing(s.progress_pct.min(100))
        } else {
            Self::Idle
        }
    }
}

pub fn format_tooltip(s: &SyncProgressSnapshot) -> String {
    if !s.network_trusted {
        let net = s
            .current_network_name
            .as_deref()
            .unwrap_or("Unknown network");
        return format!("HomeDrive — Paused (Untrusted: {net})");
    }
    if s.paused_by_user {
        return "HomeDrive — Sync Paused".to_string();
    }
    if s.pending_conflicts > 0 {
        return format!(
            "HomeDrive — {} conflict(s) need resolution",
            s.pending_conflicts
        );
    }
    if s.storage_full_alert {
        return "HomeDrive — Cluster reserved storage full".to_string();
    }
    if s.active_transfers > 0 {
        let speed_mb = (s.speed_bps as f64) / (1024.0 * 1024.0);
        return format!(
            "HomeDrive — Syncing {}% ({:.1} MB/s)",
            s.progress_pct, speed_mb
        );
    }
    format!(
        "HomeDrive — Up to date ({} peer{} connected)",
        s.connected_peers,
        if s.connected_peers == 1 { "" } else { "s" }
    )
}

/// Render a crisp 32x32 RGBA tray icon reflecting sync progress, untrusted-network pause, or alerts.
pub fn render_tray_rgba(state: TrayVisualState) -> Vec<u8> {
    let mut rgba = vec![0u8; ICON_SIZE * ICON_SIZE * 4];
    let cx = (ICON_SIZE as f32 - 1.0) / 2.0;
    let cy = (ICON_SIZE as f32 - 1.0) / 2.0;

    let (ring_color, core_color) = match state {
        TrayVisualState::Idle => ([34, 197, 94, 255], [22, 163, 74, 255]), // green
        TrayVisualState::Syncing(_) => ([59, 130, 246, 255], [37, 99, 235, 255]), // blue
        TrayVisualState::PausedUntrusted => ([245, 158, 11, 255], [217, 119, 6, 255]), // amber
        TrayVisualState::PausedUser => ([148, 163, 184, 255], [100, 116, 139, 255]), // slate
        TrayVisualState::Alert => ([239, 68, 68, 255], [220, 38, 38, 255]), // red
    };

    let progress_angle = match state {
        TrayVisualState::Syncing(pct) => {
            (pct.clamp(5, 100) as f32 / 100.0) * std::f32::consts::TAU
        }
        _ => std::f32::consts::TAU,
    };

    for y in 0..ICON_SIZE {
        for x in 0..ICON_SIZE {
            let dx = x as f32 - cx;
            let dy = y as f32 - cy;
            let dist = (dx * dx + dy * dy).sqrt();
            let idx = (y * ICON_SIZE + x) * 4;

            if (10.5..=14.5).contains(&dist) {
                // Outer ring (filled proportionally to sync progress starting from 12 o'clock)
                let mut angle = dy.atan2(dx) + std::f32::consts::FRAC_PI_2;
                if angle < 0.0 {
                    angle += std::f32::consts::TAU;
                }
                let px = if angle <= progress_angle {
                    ring_color
                } else {
                    [71, 85, 105, 180] // track background
                };
                rgba[idx..idx + 4].copy_from_slice(&px);
            } else if dist <= 8.5 {
                // Inner drive emblem disc
                rgba[idx..idx + 4].copy_from_slice(&core_color);
            }
        }
    }

    rgba
}

/// Start the platform system tray if running in desktop mode (`!headless`).
/// Never triggers `quit_notify` unless the user explicitly clicks "Quit HomeDrive".
pub fn spawn_tray(
    engine: Arc<HomeDriveEngine>,
    ui_url: String,
    headless: bool,
    quit_notify: Arc<tokio::sync::Notify>,
) {
    if headless {
        return;
    }

    #[cfg(target_os = "linux")]
    {
        linux_tray::spawn(engine, ui_url, quit_notify);
    }

    #[cfg(target_os = "windows")]
    {
        windows_tray::spawn(engine, ui_url, quit_notify);
    }

    #[cfg(not(any(target_os = "linux", target_os = "windows")))]
    {
        let _ = (engine, ui_url, quit_notify);
    }
}

#[cfg(target_os = "linux")]
mod linux_tray {
    use super::*;
    use ksni::menu::StandardItem;
    use ksni::{Icon, MenuItem, Tray, TrayService};

    struct HomeDriveLinuxTray {
        engine: Arc<HomeDriveEngine>,
        ui_url: String,
        snapshot: SyncProgressSnapshot,
        quit_notify: Arc<tokio::sync::Notify>,
    }

    impl Tray for HomeDriveLinuxTray {
        fn id(&self) -> String {
            "homedrive-peer".into()
        }

        fn title(&self) -> String {
            format_tooltip(&self.snapshot)
        }

        fn icon_pixmap(&self) -> Vec<Icon> {
            let rgba = render_tray_rgba(TrayVisualState::from_snapshot(&self.snapshot));
            // ksni expects ARGB32 big-endian bytes
            let mut argb = Vec::with_capacity(rgba.len());
            for px in rgba.chunks_exact(4) {
                argb.push(px[3]);
                argb.push(px[0]);
                argb.push(px[1]);
                argb.push(px[2]);
            }
            vec![Icon {
                width: ICON_SIZE as i32,
                height: ICON_SIZE as i32,
                data: argb,
            }]
        }

        fn menu(&self) -> Vec<MenuItem<Self>> {
            let mut items: Vec<MenuItem<Self>> = vec![
                StandardItem {
                    label: format_tooltip(&self.snapshot),
                    enabled: false,
                    ..Default::default()
                }
                .into(),
                MenuItem::Separator,
                StandardItem {
                    label: "Open Web UI".into(),
                    activate: Box::new(|tray: &mut Self| {
                        let _ = open::that(&tray.ui_url);
                    }),
                    ..Default::default()
                }
                .into(),
            ];

            if !self.snapshot.network_trusted {
                items.push(
                    StandardItem {
                        label: "Trust Current Network".into(),
                        activate: Box::new(|tray: &mut Self| {
                            let _ = tray.engine.trust_current_network(None);
                        }),
                        ..Default::default()
                    }
                    .into(),
                );
            }

            let paused = self.snapshot.paused_by_user;
            items.push(
                StandardItem {
                    label: if paused {
                        "Resume Sync".into()
                    } else {
                        "Pause Sync".into()
                    },
                    activate: Box::new(move |tray: &mut Self| {
                        tray.engine.set_paused_by_user(!paused);
                    }),
                    ..Default::default()
                }
                .into(),
            );

            items.push(MenuItem::Separator);
            items.push(
                StandardItem {
                    label: "Quit HomeDrive".into(),
                    activate: Box::new(|tray: &mut Self| {
                        tray.quit_notify.notify_one();
                    }),
                    ..Default::default()
                }
                .into(),
            );
            items
        }
    }

    pub fn spawn(
        engine: Arc<HomeDriveEngine>,
        ui_url: String,
        quit_notify: Arc<tokio::sync::Notify>,
    ) {
        if std::env::var_os("DBUS_SESSION_BUS_ADDRESS").is_none() {
            tracing::info!("no D-Bus session detected; running without Linux desktop tray");
            return;
        }

        let initial = engine.current_progress();
        let tray = HomeDriveLinuxTray {
            engine: engine.clone(),
            ui_url,
            snapshot: initial,
            quit_notify,
        };
        let service = TrayService::new(tray);
        let handle = service.handle();
        service.spawn();

        let mut progress_rx = engine.progress_rx();
        tokio::spawn(async move {
            while progress_rx.changed().await.is_ok() {
                let snap = progress_rx.borrow().clone();
                handle.update(move |t| {
                    t.snapshot = snap;
                });
            }
        });
    }
}

#[cfg(target_os = "windows")]
mod windows_tray {
    use super::*;
    use muda::{Menu, MenuEvent, MenuItem as MudaItem, PredefinedMenuItem};
    use tray_icon::{Icon as TrayIconImg, TrayIconBuilder};
    use windows_sys::Win32::UI::WindowsAndMessaging::{
        DispatchMessageW, PeekMessageW, TranslateMessage, MSG, PM_REMOVE,
    };

    pub fn spawn(
        engine: Arc<HomeDriveEngine>,
        ui_url: String,
        quit_notify: Arc<tokio::sync::Notify>,
    ) {
        std::thread::spawn(move || {
            let menu = Menu::new();
            let item_open = MudaItem::new("Open Web UI", true, None);
            let item_trust = MudaItem::new("Trust Current Network", true, None);
            let item_pause = MudaItem::new("Pause / Resume Sync", true, None);
            let item_quit = MudaItem::new("Quit HomeDrive", true, None);
            let _ = menu.append(&item_open);
            let _ = menu.append(&item_trust);
            let _ = menu.append(&item_pause);
            let _ = menu.append(&PredefinedMenuItem::separator());
            let _ = menu.append(&item_quit);

            let initial = engine.current_progress();
            let rgba = render_tray_rgba(TrayVisualState::from_snapshot(&initial));
            let Ok(icon) = TrayIconImg::from_rgba(rgba, ICON_SIZE as u32, ICON_SIZE as u32) else {
                return;
            };

            let Ok(tray) = TrayIconBuilder::new()
                .with_menu(Box::new(menu))
                .with_tooltip(format_tooltip(&initial))
                .with_icon(icon)
                .build()
            else {
                return;
            };

            let mut last_state = TrayVisualState::from_snapshot(&initial);
            let mut last_tooltip = format_tooltip(&initial);

            loop {
                unsafe {
                    let mut msg: MSG = std::mem::zeroed();
                    while PeekMessageW(&mut msg, std::ptr::null_mut(), 0, 0, PM_REMOVE) != 0 {
                        TranslateMessage(&msg);
                        DispatchMessageW(&msg);
                    }
                }

                if let Ok(ev) = MenuEvent::receiver().try_recv() {
                    if ev.id == item_open.id() {
                        let _ = open::that(&ui_url);
                    } else if ev.id == item_trust.id() {
                        let _ = engine.trust_current_network(None);
                    } else if ev.id == item_pause.id() {
                        engine.set_paused_by_user(!engine.is_paused_by_user());
                    } else if ev.id == item_quit.id() {
                        quit_notify.notify_one();
                        break;
                    }
                }

                let snap = engine.current_progress();
                let visual = TrayVisualState::from_snapshot(&snap);
                if visual != last_state {
                    let rgba = render_tray_rgba(visual);
                    if let Ok(ic) =
                        TrayIconImg::from_rgba(rgba, ICON_SIZE as u32, ICON_SIZE as u32)
                    {
                        let _ = tray.set_icon(Some(ic));
                    }
                    last_state = visual;
                }
                let tip = format_tooltip(&snap);
                if tip != last_tooltip {
                    let _ = tray.set_tooltip(Some(&tip));
                    last_tooltip = tip;
                }

                std::thread::sleep(std::time::Duration::from_millis(120));
            }
        });
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn renders_tray_icons_and_tooltips() {
        let mut snap = SyncProgressSnapshot {
            network_trusted: false,
            current_network_name: Some("CafeWiFi".into()),
            ..Default::default()
        };
        assert_eq!(TrayVisualState::from_snapshot(&snap), TrayVisualState::PausedUntrusted);
        assert!(format_tooltip(&snap).contains("Untrusted: CafeWiFi"));

        snap.network_trusted = true;
        snap.active_transfers = 2;
        snap.progress_pct = 65;
        snap.speed_bps = 10 * 1024 * 1024;
        assert_eq!(TrayVisualState::from_snapshot(&snap), TrayVisualState::Syncing(65));
        assert!(format_tooltip(&snap).contains("65%"));

        let rgba = render_tray_rgba(TrayVisualState::Syncing(65));
        assert_eq!(rgba.len(), ICON_SIZE * ICON_SIZE * 4);
    }
}
