# Zero-bit export

When **Zero-bit export** is ON (default):

- Files on `V:\` are **streamed** on open (Drive HTTP range reads into a RAM block cache). Closing the file drops those blocks — StorByte does not keep a downloaded file body on the virtual drive.
- Explorer **Properties → Size on disk** may still look ≈ Size. That is a WinFsp/Windows limitation (allocation is clamped to file size for the cache manager), not a local download of the file.
- Copy or drag from `V:\` to a local folder writes a tiny `.storbytelink` JSON stub instead of downloading content.
- Opening a `.storbytelink` resolves to the virtual path (or streams via StorByte if mounted).

When OFF:

- Explorer copy/drag performs a normal read/write and downloads bytes to local disk.

## Folder shortcuts

With zero-bit export enabled, right-click a folder inside the mounted StorByte drive in Windows Explorer and choose **Copy as Storbyte link...**. Windows 11 may show the command under **Show more options**. StorByte saves a `.storbytelink` on the Desktop. The shortcut contains the folder's account and Drive ID, so creating it does not copy the folder's contents.

Double-click the shortcut to open the folder in Explorer. If indexing has caught up with a rename or move, StorByte opens the folder at its updated path. It reports when the account is disconnected, the folder is missing, or the drive needs to be mounted.

Folder shortcuts add `"kind": "folder"` to the version 1 stub. File shortcuts keep their existing format and continue to open without a `kind` field.

## File stub format

```json
{
  "v": 1,
  "app": "Storbyte",
  "account_id": "...",
  "remote_id": "...",
  "name": "video.mp4",
  "size": 10737418240,
  "mime": "video/mp4",
  "virtual_path": "\\Videos\\video.mp4"
}
```
