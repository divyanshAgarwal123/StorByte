use anyhow::{anyhow, Context, Result};
use serde::{Deserialize, Serialize};
use std::fs;
use std::path::{Path, PathBuf};

use crate::config::load_settings;
use crate::metadata::{normalize_virtual_path, MetadataDb, NodeRow};

#[cfg(test)]
mod tests;

pub(crate) const MOUNT_VOLUME_LABEL: &str = "Storbyte";
pub(crate) const MOUNT_VOLUME_SERIAL: u32 = 0x53545258;

#[derive(Debug, Default, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum LinkKind {
    #[default]
    File,
    Folder,
}

impl LinkKind {
    fn is_file(&self) -> bool {
        *self == Self::File
    }

    fn matches_node(self, node: &NodeRow) -> bool {
        node.is_directory == (self == Self::Folder)
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct StorbyteLink {
    pub v: u32,
    pub app: String,
    pub account_id: String,
    pub remote_id: String,
    pub name: String,
    pub size: u64,
    pub mime: Option<String>,
    pub virtual_path: String,
    #[serde(default, skip_serializing_if = "LinkKind::is_file")]
    pub kind: LinkKind,
}

impl StorbyteLink {
    pub fn to_pretty_json(&self) -> Result<String> {
        Ok(serde_json::to_string_pretty(self)?)
    }
}

pub fn link_from_node(node: &NodeRow) -> StorbyteLink {
    StorbyteLink {
        v: 1,
        app: "Storbyte".into(),
        account_id: node.account_id.clone(),
        remote_id: node.remote_id.clone(),
        name: node.name.clone(),
        size: node.size as u64,
        mime: node.mime_type.clone(),
        virtual_path: normalize_virtual_path(&node.virtual_path),
        kind: if node.is_directory {
            LinkKind::Folder
        } else {
            LinkKind::File
        },
    }
}

pub fn write_storbyte_link(dest_dir: &Path, link: &StorbyteLink) -> Result<PathBuf> {
    fs::create_dir_all(dest_dir)?;
    let file_name = format!("{}.storbytelink", sanitize_filename(&link.name));
    let path = dest_dir.join(file_name);
    fs::write(&path, link.to_pretty_json()?)?;
    Ok(path)
}

pub fn read_storbyte_link(path: &Path) -> Result<StorbyteLink> {
    let raw = fs::read_to_string(path).with_context(|| format!("read {}", path.display()))?;
    Ok(serde_json::from_str(&raw)?)
}

pub fn create_link_for_virtual_path(
    db: &MetadataDb,
    virtual_path: &str,
    dest_dir: &Path,
) -> Result<PathBuf> {
    let node = db
        .get_node_by_path(virtual_path)?
        .ok_or_else(|| anyhow!("path not found in index: {virtual_path}"))?;
    if node.virtual_path == r"\" {
        return Err(anyhow!(
            "Select a folder inside the StorByte drive to create a link."
        ));
    }
    write_storbyte_link(dest_dir, &link_from_node(&node))
}

/// Resolve a .storbytelink to a mounted drive path and open it.
pub fn open_link(db: &MetadataDb, path: &Path) -> Result<()> {
    open_link_target(db, &read_storbyte_link(path)?)
}

pub fn open_link_cli(db: &MetadataDb, path: &Path) -> Result<()> {
    let link = read_storbyte_link(path)?;
    let result = open_link_target(db, &link);
    #[cfg(windows)]
    if let (LinkKind::Folder, Err(error)) = (link.kind, &result) {
        show_folder_link_error(error);
    }
    result
}

#[cfg(windows)]
fn show_folder_link_error(error: &anyhow::Error) {
    use windows::core::{w, PCWSTR};
    use windows::Win32::UI::WindowsAndMessaging::{MessageBoxW, MB_ICONERROR, MB_OK};

    let message: Vec<u16> = error.to_string().encode_utf16().chain([0]).collect();
    // The Explorer association runs without a console in release builds.
    unsafe {
        MessageBoxW(
            None,
            PCWSTR(message.as_ptr()),
            w!("StorByte folder link"),
            MB_OK | MB_ICONERROR,
        )
    };
}

fn open_link_target(db: &MetadataDb, link: &StorbyteLink) -> Result<()> {
    let settings = load_settings();
    let drive = settings.drive_letter.chars().next().unwrap_or('V');
    let vpath = resolve_link_virtual_path(db, link)?;
    let windows_path = format!("{drive}:{}", vpath.replace('/', "\\"));
    if link.kind == LinkKind::Folder {
        verify_mounted_drive(drive)?;
        if !Path::new(&windows_path).is_dir() {
            return Err(anyhow!(
                "The folder for this StorByte link is unavailable on the mounted drive."
            ));
        }
    }
    open::that(&windows_path).with_context(|| format!("open {windows_path}"))?;
    Ok(())
}

#[cfg(windows)]
fn verify_mounted_drive(drive: char) -> Result<()> {
    use windows::core::PCWSTR;
    use windows::Win32::Storage::FileSystem::GetVolumeInformationW;

    let drive_root: Vec<u16> = format!("{drive}:\\").encode_utf16().chain([0]).collect();
    let mut label = [0; 261];
    let mut serial = 0;
    // Check the actual volume because Windows can reuse the configured drive letter.
    let volume = unsafe {
        GetVolumeInformationW(
            PCWSTR(drive_root.as_ptr()),
            Some(&mut label),
            Some(&mut serial),
            None,
            None,
            None,
        )
    };
    let label_len = label
        .iter()
        .position(|&unit| unit == 0)
        .unwrap_or(label.len());
    let label = String::from_utf16_lossy(&label[..label_len]);
    if volume.is_err() || serial != MOUNT_VOLUME_SERIAL || label != MOUNT_VOLUME_LABEL {
        return Err(anyhow!(
            "Mount the StorByte drive at {drive}: before opening this folder link."
        ));
    }
    Ok(())
}

#[cfg(not(windows))]
fn verify_mounted_drive(_drive: char) -> Result<()> {
    Err(anyhow!(
        "StorByte folder links require a mounted StorByte drive on Windows."
    ))
}

fn resolve_link_virtual_path(db: &MetadataDb, link: &StorbyteLink) -> Result<String> {
    let account = db.get_account(&link.account_id)?;
    if !account.is_some_and(|account| account.status != "disconnected") {
        return Err(anyhow!(
            "the StorByte account for this link is missing or disconnected"
        ));
    }

    // A different file or folder may now occupy the original path.
    let saved_node = db.get_node_by_path(&link.virtual_path)?.filter(|node| {
        link.kind.matches_node(node)
            && node.account_id == link.account_id
            && node.remote_id == link.remote_id
    });
    if let Some(node) = saved_node {
        return Ok(node.virtual_path);
    }

    db.get_node_by_remote(&link.account_id, &link.remote_id)?
        .filter(|node| link.kind.matches_node(node))
        .map(|node| node.virtual_path)
        .ok_or_else(|| match link.kind {
            LinkKind::File => anyhow!("the file for this StorByte link is no longer indexed"),
            LinkKind::Folder => anyhow!("the folder for this StorByte link is no longer indexed"),
        })
}

fn sanitize_filename(name: &str) -> String {
    name.chars()
        .map(|c| match c {
            '<' | '>' | ':' | '"' | '/' | '\\' | '|' | '?' | '*' => '_',
            _ => c,
        })
        .collect()
}

/// Register HKCU file association for .storbytelink and a shell verb for "Copy as Storbyte link".
pub fn register_shell_integration(exe: &Path) -> Result<()> {
    #[cfg(windows)]
    {
        use std::process::Command;
        let exe_str = exe.display().to_string();
        let pairs = [
            (r"HKCU\Software\Classes\.storbytelink", "", "Storbyte.Link"),
            (
                r"HKCU\Software\Classes\Storbyte.Link",
                "",
                "Storbyte Zero-bit Link",
            ),
            (
                r"HKCU\Software\Classes\Storbyte.Link\shell\open\command",
                "",
                &format!("\"{exe_str}\" --open-link \"%1\""),
            ),
            (
                r"HKCU\Software\Classes\*\shell\StorbyteCopyLink",
                "",
                "Copy as Storbyte link...",
            ),
            (
                r"HKCU\Software\Classes\*\shell\StorbyteCopyLink\command",
                "",
                &format!("\"{exe_str}\" --export-link \"%1\""),
            ),
            (
                r"HKCU\Software\Classes\Directory\shell\StorbyteCopyLink",
                "",
                "Copy as Storbyte link...",
            ),
            (
                r"HKCU\Software\Classes\Directory\shell\StorbyteCopyLink\command",
                "",
                &format!("\"{exe_str}\" --export-link \"%1\""),
            ),
        ];
        for (key, name, data) in pairs {
            let mut cmd = Command::new("reg");
            cmd.args(["add", key, "/ve", "/d", data, "/f"]);
            if !name.is_empty() {
                cmd = Command::new("reg");
                cmd.args(["add", key, "/v", name, "/d", data, "/f"]);
            }
            let status = cmd.status()?;
            if !status.success() {
                tracing::warn!(%key, "reg add failed");
            }
        }
    }
    #[cfg(not(windows))]
    {
        let _ = exe;
    }
    Ok(())
}

pub fn export_link_cli(source_path: &str) -> Result<()> {
    let result = export_link_to_desktop(source_path);
    #[cfg(windows)]
    if let Err(error) = &result {
        if Path::new(source_path).is_dir() {
            show_folder_link_error(error);
        }
    }
    result
}

fn export_link_to_desktop(source_path: &str) -> Result<()> {
    let settings = load_settings();
    if !settings.zero_bit_export {
        return Err(anyhow!(
            "Zero-bit export is OFF. Enable it in Settings, or copy the file normally."
        ));
    }
    let db = MetadataDb::open_default()?;
    let source = PathBuf::from(source_path);
    let drive = settings.drive_letter.chars().next().unwrap_or('V');
    let drive_prefix = format!("{drive}:");
    let source_str = source.to_string_lossy();
    let virtual_path = if source_str.starts_with(&drive_prefix)
        || source_str.starts_with(&drive_prefix.to_ascii_lowercase())
    {
        let rest = &source_str[drive_prefix.len()..];
        normalize_virtual_path(rest)
    } else {
        return Err(anyhow!(
            "Select an item on the mounted StorByte drive ({drive_prefix}) to create a link."
        ));
    };
    if source.is_dir() {
        verify_mounted_drive(drive)?;
    }
    let dest = directories::UserDirs::new()
        .and_then(|u| u.desktop_dir().map(|p| p.to_path_buf()))
        .unwrap_or_else(|| PathBuf::from("."));
    let out = create_link_for_virtual_path(&db, &virtual_path, &dest)?;
    tracing::info!(path = %out.display(), "wrote Storbyte link");
    Ok(())
}
