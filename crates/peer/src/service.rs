#[cfg(target_os = "linux")]
use std::path::PathBuf;

/// Install background autostart service (Linux `systemd --user` unit or Windows HKCU Run entry).
pub fn install_service(ui_port: u16, headless: bool) -> Result<String, String> {
    #[cfg(target_os = "linux")]
    {
        install_systemd_user_service(ui_port, headless)
    }
    #[cfg(target_os = "windows")]
    {
        let _ = (ui_port, headless);
        install_windows_autostart()
    }
    #[cfg(not(any(target_os = "linux", target_os = "windows")))]
    {
        let _ = (ui_port, headless);
        Err("service installation is supported on Linux and Windows".to_string())
    }
}

/// Remove background autostart service.
pub fn uninstall_service() -> Result<String, String> {
    #[cfg(target_os = "linux")]
    {
        uninstall_systemd_user_service()
    }
    #[cfg(target_os = "windows")]
    {
        uninstall_windows_autostart()
    }
    #[cfg(not(any(target_os = "linux", target_os = "windows")))]
    {
        Err("service uninstallation is supported on Linux and Windows".to_string())
    }
}

pub fn is_autostart_enabled() -> bool {
    #[cfg(target_os = "linux")]
    {
        systemd_unit_path().map(|p| p.is_file()).unwrap_or(false)
    }
    #[cfg(target_os = "windows")]
    {
        is_windows_autostart_enabled()
    }
    #[cfg(not(any(target_os = "linux", target_os = "windows")))]
    {
        false
    }
}

#[cfg(target_os = "linux")]
fn systemd_unit_path() -> Option<PathBuf> {
    let dirs = directories::BaseDirs::new()?;
    Some(
        dirs.config_dir()
            .join("systemd")
            .join("user")
            .join("homedrive-peer.service"),
    )
}

#[cfg(target_os = "linux")]
fn install_systemd_user_service(ui_port: u16, headless: bool) -> Result<String, String> {
    let exe = std::env::current_exe().map_err(|e| format!("resolve current exe: {e}"))?;
    let unit_path = systemd_unit_path().ok_or("could not determine ~/.config/systemd/user")?;
    if let Some(parent) = unit_path.parent() {
        std::fs::create_dir_all(parent).map_err(|e| format!("mkdir systemd user dir: {e}"))?;
    }

    let extra_flag = if headless { " --headless" } else { "" };
    let unit = format!(
        "[Unit]\n\
         Description=HomeDrive P2P Backup & Sync Peer\n\
         After=network-online.target\n\
         Wants=network-online.target\n\
         \n\
         [Service]\n\
         Type=simple\n\
         ExecStart=\"{exe}\" --ui-port {ui_port}{extra_flag}\n\
         Restart=on-failure\n\
         RestartSec=5\n\
         \n\
         [Install]\n\
         WantedBy=default.target\n",
        exe = exe.display(),
    );

    std::fs::write(&unit_path, unit).map_err(|e| format!("write unit file: {e}"))?;

    // Best-effort enable via systemctl --user (may not have user bus in containers)
    let _ = std::process::Command::new("systemctl")
        .args(["--user", "daemon-reload"])
        .status();
    let _ = std::process::Command::new("systemctl")
        .args(["--user", "enable", "--now", "homedrive-peer.service"])
        .status();

    Ok(format!(
        "Installed systemd user service at {}",
        unit_path.display()
    ))
}

#[cfg(target_os = "linux")]
fn uninstall_systemd_user_service() -> Result<String, String> {
    let unit_path = systemd_unit_path().ok_or("could not determine ~/.config/systemd/user")?;
    let _ = std::process::Command::new("systemctl")
        .args(["--user", "disable", "--now", "homedrive-peer.service"])
        .status();
    if unit_path.is_file() {
        std::fs::remove_file(&unit_path).map_err(|e| format!("remove unit file: {e}"))?;
    }
    let _ = std::process::Command::new("systemctl")
        .args(["--user", "daemon-reload"])
        .status();
    Ok(format!(
        "Removed systemd user service {}",
        unit_path.display()
    ))
}

#[cfg(target_os = "windows")]
fn install_windows_autostart() -> Result<String, String> {
    use std::ffi::OsStr;
    use std::os::windows::ffi::OsStrExt;
    use windows_sys::Win32::System::Registry::{
        RegCloseKey, RegOpenKeyExW, RegSetValueExW, HKEY, HKEY_CURRENT_USER, KEY_SET_VALUE, REG_SZ,
    };

    let exe = std::env::current_exe().map_err(|e| format!("resolve current exe: {e}"))?;
    let cmd = format!("\"{}\"", exe.display());

    let subkey: Vec<u16> = OsStr::new("Software\\Microsoft\\Windows\\CurrentVersion\\Run")
        .encode_wide()
        .chain(std::iter::once(0))
        .collect();
    let val_name: Vec<u16> = OsStr::new("HomeDrivePeer")
        .encode_wide()
        .chain(std::iter::once(0))
        .collect();
    let val_data: Vec<u16> = OsStr::new(&cmd)
        .encode_wide()
        .chain(std::iter::once(0))
        .collect();

    unsafe {
        let mut hkey: HKEY = std::ptr::null_mut();
        if RegOpenKeyExW(HKEY_CURRENT_USER, subkey.as_ptr(), 0, KEY_SET_VALUE, &mut hkey) != 0 {
            return Err("failed to open HKCU Run registry key".into());
        }
        let rc = RegSetValueExW(
            hkey,
            val_name.as_ptr(),
            0,
            REG_SZ,
            val_data.as_ptr() as *const u8,
            (val_data.len() * 2) as u32,
        );
        RegCloseKey(hkey);
        if rc != 0 {
            return Err(format!("RegSetValueExW failed with code {rc}"));
        }
    }
    Ok("Registered HomeDrivePeer in Windows startup".into())
}

#[cfg(target_os = "windows")]
fn uninstall_windows_autostart() -> Result<String, String> {
    use std::ffi::OsStr;
    use std::os::windows::ffi::OsStrExt;
    use windows_sys::Win32::System::Registry::{
        RegCloseKey, RegDeleteValueW, RegOpenKeyExW, HKEY, HKEY_CURRENT_USER, KEY_SET_VALUE,
    };

    let subkey: Vec<u16> = OsStr::new("Software\\Microsoft\\Windows\\CurrentVersion\\Run")
        .encode_wide()
        .chain(std::iter::once(0))
        .collect();
    let val_name: Vec<u16> = OsStr::new("HomeDrivePeer")
        .encode_wide()
        .chain(std::iter::once(0))
        .collect();

    unsafe {
        let mut hkey: HKEY = std::ptr::null_mut();
        if RegOpenKeyExW(HKEY_CURRENT_USER, subkey.as_ptr(), 0, KEY_SET_VALUE, &mut hkey) == 0 {
            let _ = RegDeleteValueW(hkey, val_name.as_ptr());
            RegCloseKey(hkey);
        }
    }
    Ok("Removed HomeDrivePeer from Windows startup".into())
}

#[cfg(target_os = "windows")]
fn is_windows_autostart_enabled() -> bool {
    use std::ffi::OsStr;
    use std::os::windows::ffi::OsStrExt;
    use windows_sys::Win32::System::Registry::{
        RegCloseKey, RegOpenKeyExW, RegQueryValueExW, HKEY, HKEY_CURRENT_USER, KEY_READ,
    };

    let subkey: Vec<u16> = OsStr::new("Software\\Microsoft\\Windows\\CurrentVersion\\Run")
        .encode_wide()
        .chain(std::iter::once(0))
        .collect();
    let val_name: Vec<u16> = OsStr::new("HomeDrivePeer")
        .encode_wide()
        .chain(std::iter::once(0))
        .collect();

    unsafe {
        let mut hkey: HKEY = std::ptr::null_mut();
        if RegOpenKeyExW(HKEY_CURRENT_USER, subkey.as_ptr(), 0, KEY_READ, &mut hkey) != 0 {
            return false;
        }
        let mut size: u32 = 0;
        let exists = RegQueryValueExW(
            hkey,
            val_name.as_ptr(),
            std::ptr::null_mut(),
            std::ptr::null_mut(),
            std::ptr::null_mut(),
            &mut size,
        ) == 0;
        RegCloseKey(hkey);
        exists
    }
}
