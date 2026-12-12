use anyhow::Result;

use super::{create_link_for_virtual_path, read_storbyte_link, resolve_link_virtual_path};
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
