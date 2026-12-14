use anyhow::Result;

use super::{
    create_link_for_virtual_path, read_storbyte_link, resolve_link_virtual_path, LinkKind,
    StorbyteLink,
};
use crate::metadata::{AccountRow, MetadataDb};

const ACCOUNT_ID: &str = "account-a";
const REMOTE_ID: &str = "remote-report";
const SAVED_PATH: &str = r"\Docs\report.txt";
const MOVED_PATH: &str = r"\Archive\renamed.txt";

fn add_account(db: &MetadataDb, id: &str) -> Result<()> {
    db.upsert_account(&AccountRow {
        id: id.into(),
        email: format!("{id}@example.test"),
        provider: "google".into(),
        status: "connected".into(),
        priority: 1,
        quota_bytes: None,
        usage_bytes: None,
        last_indexed_at: None,
        change_page_token: None,
        drive_root_id: None,
    })
}

fn add_file(db: &MetadataDb, account_id: &str, name: &str, path: &str) -> Result<i64> {
    let (id, _) = db.insert_node(
        None,
        name,
        path,
        false,
        32,
        Some("text/plain"),
        REMOTE_ID,
        account_id,
        None,
        None,
    )?;
    Ok(id)
}

fn fixture() -> Result<(tempfile::TempDir, MetadataDb, i64)> {
    let dir = tempfile::tempdir()?;
    let db = MetadataDb::open(&dir.path().join("metadata.sqlite"))?;
    add_account(&db, ACCOUNT_ID)?;
    let node_id = add_file(&db, ACCOUNT_ID, "report.txt", SAVED_PATH)?;
    Ok((dir, db, node_id))
}

#[test]
fn opens_a_link_when_its_saved_path_is_current() -> Result<()> {
    let (dir, db, _) = fixture()?;
    let path = create_link_for_virtual_path(&db, SAVED_PATH, dir.path())?;
    let link = read_storbyte_link(&path)?;
    assert_eq!(resolve_link_virtual_path(&db, &link)?, SAVED_PATH);
    Ok(())
}

#[test]
fn opens_the_current_path_after_a_move_and_rename() -> Result<()> {
    let (dir, db, node_id) = fixture()?;
    let path = create_link_for_virtual_path(&db, SAVED_PATH, dir.path())?;
    db.rename_node(node_id, "renamed.txt", MOVED_PATH)?;
    let link = read_storbyte_link(&path)?;
    assert_eq!(resolve_link_virtual_path(&db, &link)?, MOVED_PATH);
    Ok(())
}

#[test]
fn does_not_open_another_accounts_file_at_the_saved_path() -> Result<()> {
    let (dir, db, node_id) = fixture()?;
    let path = create_link_for_virtual_path(&db, SAVED_PATH, dir.path())?;
    db.rename_node(node_id, "renamed.txt", MOVED_PATH)?;
    add_account(&db, "account-b")?;
    add_file(&db, "account-b", "report.txt", SAVED_PATH)?;
    let link = read_storbyte_link(&path)?;
    assert_eq!(resolve_link_virtual_path(&db, &link)?, MOVED_PATH);
    Ok(())
}

#[test]
fn reports_when_the_file_is_missing_from_the_index() -> Result<()> {
    let (dir, db, _) = fixture()?;
    let path = create_link_for_virtual_path(&db, SAVED_PATH, dir.path())?;
    db.delete_node_by_path(SAVED_PATH)?;
    let link = read_storbyte_link(&path)?;
    let error = resolve_link_virtual_path(&db, &link).unwrap_err();
    assert!(error.to_string().contains("no longer indexed"), "{error}");
    Ok(())
}

#[test]
fn reports_when_the_indexed_account_is_disconnected() -> Result<()> {
    let (dir, db, _) = fixture()?;
    let path = create_link_for_virtual_path(&db, SAVED_PATH, dir.path())?;
    db.set_account_status(ACCOUNT_ID, "disconnected")?;
    let link = read_storbyte_link(&path)?;
    let error = resolve_link_virtual_path(&db, &link).unwrap_err();
    assert!(error.to_string().contains("disconnected"), "{error}");
    Ok(())
}

const FOLDER_ID: &str = "remote-folder";
const FOLDER: &str = r"\Docs\Projects";
const MOVED_FOLDER: &str = r"\Archive\Old Projects";

fn add_folder(db: &MetadataDb, account: &str, name: &str, path: &str) -> Result<i64> {
    let (id, _) = db.insert_node(
        None,
        name,
        path,
        true,
        0,
        Some("application/vnd.google-apps.folder"),
        FOLDER_ID,
        account,
        None,
        None,
    )?;
    Ok(id)
}

#[test]
fn writes_a_folder_shortcut_with_its_account_and_drive_id() -> Result<()> {
    let (dir, db, _) = fixture()?;
    add_folder(&db, ACCOUNT_ID, "Projects", FOLDER)?;

    let path = create_link_for_virtual_path(&db, FOLDER, dir.path())?;
    let link = read_storbyte_link(&path)?;
    assert_eq!(path, dir.path().join("Projects.storbytelink"));
    assert_eq!(link.kind, LinkKind::Folder);
    assert_eq!(link.size, 0);
    assert_eq!(link.account_id, ACCOUNT_ID);
    assert_eq!(link.remote_id, FOLDER_ID);
    assert_eq!(resolve_link_virtual_path(&db, &link)?, FOLDER);
    assert_eq!(serde_json::to_value(link)?["kind"], "folder");
    Ok(())
}

#[test]
fn follows_the_original_folder_when_another_account_reuses_its_path() -> Result<()> {
    let (dir, db, _) = fixture()?;
    let node = add_folder(&db, ACCOUNT_ID, "Projects", FOLDER)?;
    let link = read_storbyte_link(&create_link_for_virtual_path(&db, FOLDER, dir.path())?)?;

    db.rename_node(node, "Old Projects", MOVED_FOLDER)?;
    add_account(&db, "account-b")?;
    add_folder(&db, "account-b", "Projects", FOLDER)?;
    assert_eq!(resolve_link_virtual_path(&db, &link)?, MOVED_FOLDER);
    Ok(())
}

#[test]
fn reports_a_missing_folder_even_if_a_file_has_the_same_drive_identity() -> Result<()> {
    let (dir, db, _) = fixture()?;
    add_folder(&db, ACCOUNT_ID, "Projects", FOLDER)?;
    let link = read_storbyte_link(&create_link_for_virtual_path(&db, FOLDER, dir.path())?)?;
    db.delete_node_by_path(FOLDER)?;
    db.insert_node(
        None, "Projects", FOLDER, false, 1, None, FOLDER_ID, ACCOUNT_ID, None, None,
    )?;

    let error = resolve_link_virtual_path(&db, &link).unwrap_err();
    assert!(
        error.to_string().contains("folder") && error.to_string().contains("no longer indexed")
    );
    Ok(())
}

#[test]
fn reports_a_disconnected_folder_account() -> Result<()> {
    let (dir, db, _) = fixture()?;
    add_folder(&db, ACCOUNT_ID, "Projects", FOLDER)?;
    let link = read_storbyte_link(&create_link_for_virtual_path(&db, FOLDER, dir.path())?)?;
    db.set_account_status(ACCOUNT_ID, "disconnected")?;

    let error = resolve_link_virtual_path(&db, &link).unwrap_err();
    assert!(error.to_string().contains("disconnected"));
    Ok(())
}

#[test]
fn keeps_existing_file_shortcut_json_compatible() -> Result<()> {
    let (dir, db, _) = fixture()?;
    let legacy = serde_json::json!({
        "v": 1,
        "app": "Storbyte",
        "account_id": ACCOUNT_ID,
        "remote_id": REMOTE_ID,
        "name": "report.txt",
        "size": 32,
        "mime": "text/plain",
        "virtual_path": SAVED_PATH
    });
    let original: StorbyteLink = serde_json::from_value(legacy.clone())?;
    let reexport = read_storbyte_link(&create_link_for_virtual_path(&db, SAVED_PATH, dir.path())?)?;
    assert_eq!(original.kind, LinkKind::File);
    assert_eq!(resolve_link_virtual_path(&db, &original)?, SAVED_PATH);
    assert_eq!(serde_json::to_value(reexport)?, legacy);
    Ok(())
}

#[test]
fn does_not_export_the_synthetic_drive_root() -> Result<()> {
    let (dir, db, _) = fixture()?;
    db.ensure_root(ACCOUNT_ID)?;
    let error = create_link_for_virtual_path(&db, r"\", dir.path()).unwrap_err();
    assert!(error
        .to_string()
        .contains("folder inside the StorByte drive"));
    Ok(())
}
