//! The Host supplies a trusted, private directory per user, including its
//! inherited ACL on Windows. Only the opaque reference leaves this store.

use std::fs::{self, File, Metadata, OpenOptions};
use std::io::{ErrorKind, Read, Write};
#[cfg(unix)]
use std::os::unix::fs::{DirBuilderExt, MetadataExt, OpenOptionsExt};
#[cfg(windows)]
use std::os::windows::fs::{MetadataExt, OpenOptionsExt};
use std::path::{Component, Path, PathBuf};
use std::time::{SystemTime, UNIX_EPOCH};

use aws_lc_rs::aead::{AES_256_GCM, Aad, NONCE_LEN, Nonce, RandomizedNonceKey};
use aws_lc_rs::rand;
use runvil_plugin_sdk::{ToolError, ToolErrorKind};
use serde::{Deserialize, Serialize};

const KEY_FILE: &str = "mcp-receipts.key";
const KEY_HEADER: &[u8] = b"runvil-mcp-key-v1\0";
const SUFFIX: &str = ".receipt";
const MAX_RECEIPTS: usize = 256;
const MAX_JSON: usize = 16 * 1024;

#[derive(Serialize, Deserialize)]
pub(crate) struct Receipt {
    pub(crate) id: String,
    pub(crate) server: String,
    pub(crate) tool: String,
    pub(crate) binding: [u8; 32],
    pub(crate) expires_ms: u64,
    pub(crate) poll_ms: u64,
    pub(crate) completed: bool,
}

pub(crate) struct Lease {
    dir: PathBuf,
    reference: String,
    file: File,
    // Only a fresh reservation may write, or unlink on drop.
    reservation: Option<[u8; 32]>,
}

fn failed(message: &'static str) -> ToolError {
    ToolError::new(ToolErrorKind::Backend, message)
}

fn unavailable<T>(_: T) -> ToolError {
    failed("MCP task receipt unavailable")
}

pub(crate) fn now_ms() -> Result<u64, ToolError> {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_err(unavailable)?
        .as_millis()
        .try_into()
        .map_err(unavailable)
}

fn metadata(path: &Path) -> Result<Metadata, ToolError> {
    let meta = fs::symlink_metadata(path).map_err(unavailable)?;
    #[cfg(windows)]
    if meta.file_attributes() & 0x400 != 0 {
        // Reject all reparse points, including junctions.
        return Err(unavailable(()));
    }
    Ok(meta)
}

fn private(meta: &Metadata, mode: u32) -> bool {
    #[cfg(unix)]
    {
        meta.mode() & 0o7777 == mode && (meta.is_dir() || meta.nlink() == 1)
    }
    #[cfg(not(unix))]
    {
        let _ = (meta, mode);
        true // The Host supplies a private inherited ACL.
    }
}

fn sync_dir(_dir: &Path) -> Result<(), ToolError> {
    #[cfg(unix)]
    File::open(_dir)
        .and_then(|f| f.sync_all())
        .map_err(unavailable)?;
    Ok(())
}

fn directory(dir: &Path, create: bool) -> Result<PathBuf, ToolError> {
    if !dir.is_absolute() || dir.components().any(|c| c == Component::ParentDir) {
        return Err(failed("expected an absolute MCP receipt directory"));
    }
    // Strip trailing separators before checking the final component.
    let dir: PathBuf = dir.components().collect();
    let parent = dir.parent().ok_or_else(|| unavailable(()))?;
    for ancestor in parent.ancestors() {
        if !metadata(ancestor)?.is_dir() {
            return Err(unavailable(()));
        }
    }
    if create {
        #[cfg(unix)]
        let mut builder = fs::DirBuilder::new();
        #[cfg(not(unix))]
        let builder = fs::DirBuilder::new();
        #[cfg(unix)]
        builder.mode(0o700);
        match builder.create(&dir) {
            Ok(()) => sync_dir(parent)?,
            Err(e) if e.kind() == ErrorKind::AlreadyExists => {}
            Err(e) => return Err(unavailable(e)),
        }
    }
    let meta = metadata(&dir)?;
    if !meta.is_dir() || !private(&meta, 0o700) {
        return Err(failed("expected a private MCP receipt directory"));
    }
    Ok(dir)
}

fn file(path: &Path, create: bool) -> Result<File, ToolError> {
    if !create {
        let meta = metadata(path)?;
        if !meta.is_file() || !private(&meta, 0o600) {
            return Err(unavailable(()));
        }
    }
    let mut options = OpenOptions::new();
    options.read(true).write(true).create_new(create);
    #[cfg(unix)]
    options.mode(0o600);
    #[cfg(windows)]
    options.custom_flags(0x0020_0000); // FILE_FLAG_OPEN_REPARSE_POINT
    options.open(path).map_err(unavailable)
}

// Recheck after taking the lock: another process may have removed this
// name between our open and lock, especially on a terminal result.
fn check_name(path: &Path, file: &File) -> Result<(), ToolError> {
    let dir = metadata(path.parent().ok_or_else(|| unavailable(()))?)?;
    if !dir.is_dir() || !private(&dir, 0o700) {
        return Err(unavailable(()));
    }
    let named = metadata(path)?;
    let held = file.metadata().map_err(unavailable)?;
    #[cfg(unix)]
    let same = named.dev() == held.dev() && named.ino() == held.ino() && named.uid() == dir.uid();
    #[cfg(windows)]
    let same = named.creation_time() == held.creation_time();
    if !same || !named.is_file() || !private(&named, 0o600) {
        return Err(unavailable(()));
    }
    Ok(())
}

// The key lock serializes admission, never remote work. Initialize only
// in an empty directory. A missing or damaged key must not strand old jobs
// behind a replacement, even if another process is starting up too.
fn store_key(dir: &Path, reserve: bool) -> Result<(File, [u8; 32]), ToolError> {
    let path = dir.join(KEY_FILE);
    let create = reserve && fs::read_dir(dir).map_err(unavailable)?.next().is_none();
    let mut key = [0; 32];
    if create {
        rand::fill(&mut key).map_err(unavailable)?;
    }
    let mut f = file(&path, create)?;
    // Never park the Plugin's shutdown behind another process's key lock.
    let deadline = std::time::Instant::now() + std::time::Duration::from_millis(250);
    loop {
        let locked = if reserve {
            f.try_lock()
        } else {
            f.try_lock_shared()
        };
        match locked {
            Ok(()) => break,
            Err(fs::TryLockError::WouldBlock) if std::time::Instant::now() < deadline => {
                std::thread::sleep(std::time::Duration::from_millis(5));
            }
            Err(error) => return Err(unavailable(error)),
        }
    }
    check_name(&path, &f)?;
    if create {
        f.write_all(KEY_HEADER).map_err(unavailable)?;
        f.write_all(&key).map_err(unavailable)?;
        f.sync_all().map_err(unavailable)?;
        sync_dir(dir)?;
    } else {
        let mut header = [0; KEY_HEADER.len()];
        f.read_exact(&mut header).map_err(unavailable)?;
        f.read_exact(&mut key).map_err(unavailable)?;
        if header != KEY_HEADER
            || f.metadata().map_err(unavailable)?.len() != 32 + header.len() as u64
        {
            return Err(unavailable(()));
        }
    }
    Ok((f, key))
}

fn valid(reference: &str) -> bool {
    reference.len() == 32
        && reference
            .bytes()
            .all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f'))
}

fn aad(reference: &str) -> Aad<String> {
    Aad::from(format!("runvil:mcp-receipt:v1:{reference}"))
}

impl Lease {
    pub(crate) fn reserve(dir: &Path) -> Result<Lease, ToolError> {
        let dir = directory(dir, true)?;
        let (_guard, key) = store_key(&dir, true)?;
        let mut bytes = [0; 16];
        rand::fill(&mut bytes).map_err(unavailable)?;
        make_room(&dir, &key, usize::from(bytes[0]))?;
        let reference = format!("{:032x}", u128::from_be_bytes(bytes));
        let path = dir.join(format!("{reference}{SUFFIX}"));
        let lease = Self {
            dir,
            reference,
            file: file(&path, true)?,
            reservation: Some(key),
        };
        lease.file.try_lock().map_err(unavailable)?;
        check_name(&path, &lease.file)?;
        Ok(lease)
    }

    pub(crate) fn reference(&self) -> &str {
        &self.reference
    }

    fn path(&self) -> PathBuf {
        self.dir.join(format!("{}{SUFFIX}", self.reference))
    }

    pub(crate) fn save(&mut self, receipt: &Receipt) -> Result<(), ToolError> {
        let expected = self.reservation.as_ref().ok_or_else(|| unavailable(()))?;
        let (_guard, key) = store_key(&self.dir, false)?;
        check_name(&self.path(), &self.file)?;
        if expected != &key || self.file.metadata().map_err(unavailable)?.len() != 0 {
            return Err(unavailable(()));
        }

        // Bound serialization itself, including JSON escapes. The only bytes
        // written to the reserved file are nonce, ciphertext and tag.
        let mut body = vec![0; MAX_JSON];
        let mut out = body.as_mut_slice();
        serde_json::to_writer(&mut out, receipt).map_err(unavailable)?;
        let len = MAX_JSON - out.len();
        body.truncate(len);
        let nonce = RandomizedNonceKey::new(&AES_256_GCM, &key)
            .and_then(|key| key.seal_in_place_append_tag(aad(&self.reference), &mut body))
            .map_err(unavailable)?;
        self.file.write_all(nonce.as_ref()).map_err(unavailable)?;
        self.file.write_all(&body).map_err(unavailable)?;
        self.file.sync_all().map_err(unavailable)?;
        sync_dir(&self.dir)?;
        self.reservation = None;
        Ok(())
    }

    pub(crate) fn open(dir: &Path, reference: &str) -> Result<(Lease, Receipt), ToolError> {
        if !valid(reference) {
            return Err(failed("invalid MCP task reference"));
        }
        let dir = directory(dir, false)?;
        let (_guard, key) = store_key(&dir, false)?;
        let (mut lease, receipt) = Self::load(&dir, reference, &key)?;
        if receipt.expires_ms <= now_ms()? {
            lease.remove()?;
            return Err(failed("MCP task receipt expired"));
        }
        Ok((lease, receipt))
    }

    fn load(dir: &Path, reference: &str, key: &[u8; 32]) -> Result<(Lease, Receipt), ToolError> {
        let path = dir.join(format!("{reference}{SUFFIX}"));
        let mut file = file(&path, false)?;
        file.try_lock().map_err(|e| match e {
            fs::TryLockError::WouldBlock => failed("MCP task receipt already in use"),
            fs::TryLockError::Error(e) => unavailable(e),
        })?;
        check_name(&path, &file)?;
        let mut nonce = [0; NONCE_LEN];
        file.read_exact(&mut nonce).map_err(unavailable)?;
        let limit = MAX_JSON + AES_256_GCM.tag_len();
        let mut body = Vec::new();
        (&file)
            .take(limit as u64 + 1)
            .read_to_end(&mut body)
            .map_err(unavailable)?;
        if body.len() > limit {
            return Err(unavailable(()));
        }
        let key = RandomizedNonceKey::new(&AES_256_GCM, key).map_err(unavailable)?;
        let plain = key
            .open_in_place(
                Nonce::assume_unique_for_key(nonce),
                aad(reference),
                &mut body,
            )
            .map_err(unavailable)?;
        let receipt = serde_json::from_slice(plain).map_err(unavailable)?;
        let lease = Self {
            dir: dir.to_owned(),
            reference: reference.to_owned(),
            file,
            reservation: None,
        };
        Ok((lease, receipt))
    }

    pub(crate) fn remove(&mut self) -> Result<(), ToolError> {
        let path = self.path();
        check_name(&path, &self.file)?;
        // NTFS can reuse creation times. The named file must also be
        // locked against a second handle, even in this same process.
        #[cfg(windows)]
        if !matches!(
            file(&path, false)?.try_lock(),
            Err(fs::TryLockError::WouldBlock)
        ) {
            return Err(unavailable(()));
        }
        fs::remove_file(path).map_err(unavailable)?;
        self.reservation = None;
        sync_dir(&self.dir)
    }
}

impl Drop for Lease {
    fn drop(&mut self) {
        if self.reservation.is_some() {
            let _ = self.remove();
        }
        // A concurrent fork can keep the open file description alive until
        // exec. Release the lock when the lease ends, even in that gap.
        #[cfg(unix)]
        let _ = self.file.unlock();
    }
}

// Count every entry except the key against the dedicated directory's quota.
// Sample a rotating window, or check the entire bounded set when full.
// A filename alone never authorizes removal, even for an empty file.
fn make_room(dir: &Path, key: &[u8; 32], start: usize) -> Result<(), ToolError> {
    let mut entries = fs::read_dir(dir)
        .map_err(unavailable)?
        .take(MAX_RECEIPTS + 2)
        .collect::<Result<Vec<_>, _>>()
        .map_err(unavailable)?;
    let count = entries.len();
    if count > MAX_RECEIPTS + 1 || count == 0 {
        return Err(unavailable(()));
    }
    let full = count > MAX_RECEIPTS;
    entries.rotate_left(start % count);
    let now = now_ms()?;
    for entry in entries.into_iter().take(if full { count } else { 8 }) {
        let name = entry.file_name();
        if let Some(reference) = name.to_str().and_then(|s| s.strip_suffix(SUFFIX))
            && valid(reference)
            && let Ok((mut lease, receipt)) = Lease::load(dir, reference, key)
            && receipt.expires_ms <= now
            && lease.remove().is_ok()
        {
            return Ok(());
        }
    }
    if full {
        return Err(failed("MCP task receipt directory full"));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn store() -> (tempfile::TempDir, PathBuf) {
        let root = tempfile::tempdir().unwrap();
        let dir = root.path().canonicalize().unwrap().join("receipts");
        (root, dir)
    }

    fn pending() -> Receipt {
        Receipt {
            id: "private-bearer-id".into(),
            server: "server".into(),
            tool: "tool".into(),
            binding: [42; 32],
            expires_ms: u64::MAX,
            poll_ms: 1000,
            completed: false,
        }
    }

    #[test]
    fn saved_once_and_locked_until_drop() {
        let (_root, dir) = store();
        let mut lease = Lease::reserve(&dir).unwrap();
        let reference = lease.reference().to_owned();
        assert!(valid(&reference));
        let path = lease.path();
        lease.save(&pending()).unwrap();
        assert!(lease.save(&pending()).is_err());
        assert!(Lease::open(&dir, &reference).is_err());
        // Model the descriptor inherited by a child before exec.
        #[cfg(unix)]
        let _inherited = lease.file.try_clone().unwrap();
        drop(lease);

        let bytes = fs::read(&path).unwrap();
        let id = pending().id;
        assert!(!bytes.windows(id.len()).any(|w| w == id.as_bytes()));
        let (mut lease, receipt) = Lease::open(&dir, &reference).unwrap();
        assert!(receipt.id == id && receipt.binding == [42; 32]);
        assert!(Lease::open(&dir, &reference).is_err());
        lease.remove().unwrap();
        drop(lease);
        assert!(!path.exists());
    }

    #[test]
    fn rejects_modified_ciphertext_and_other_references_or_users() {
        let (_root, dir) = store();
        let (_other_root, other) = store();
        let mut lease = Lease::reserve(&dir).unwrap();
        lease.save(&pending()).unwrap();
        let path = lease.path();
        let reference = lease.reference().to_owned();
        drop(lease);
        drop(Lease::reserve(&other).unwrap());
        fs::copy(&path, other.join(path.file_name().unwrap())).unwrap();
        assert!(Lease::open(&other, &reference).is_err());

        let alias = "f".repeat(32);
        fs::copy(&path, dir.join(format!("{alias}{SUFFIX}"))).unwrap();
        assert!(Lease::open(&dir, &alias).is_err());
        let mut bytes = fs::read(&path).unwrap();
        bytes[NONCE_LEN] ^= 1;
        fs::write(&path, bytes).unwrap();
        assert!(Lease::open(&dir, &reference).is_err());
        drop(Lease::reserve(&dir).unwrap());
        assert!(path.exists());
    }

    #[test]
    fn cleanup_requires_ownership_and_expiry() {
        let (_root, dir) = store();
        let mut lease = Lease::reserve(&dir).unwrap();
        let path = lease.path();
        let mut receipt = pending();
        receipt.id = "x".repeat(MAX_JSON);
        assert!(lease.save(&receipt).is_err());
        drop(lease);
        assert!(!path.exists());

        for sweep in [false, true] {
            let mut lease = Lease::reserve(&dir).unwrap();
            let path = lease.path();
            let reference = lease.reference().to_owned();
            lease
                .save(&Receipt {
                    expires_ms: 0,
                    ..pending()
                })
                .unwrap();
            drop(lease);
            if sweep {
                drop(Lease::reserve(&dir).unwrap());
            } else {
                assert!(Lease::open(&dir, &reference).is_err());
            }
            assert!(!path.exists());
        }
    }

    #[test]
    fn fails_closed_if_key_disappears_or_changes() {
        let (_root, dir) = store();
        let mut lease = Lease::reserve(&dir).unwrap();
        let path = dir.join(KEY_FILE);
        let mut key = fs::read(&path).unwrap();
        key[KEY_HEADER.len()] ^= 1;
        fs::write(&path, key).unwrap();
        assert!(lease.save(&pending()).is_err());
        fs::remove_file(&path).unwrap();
        assert!(Lease::reserve(&dir).is_err());
        assert!(!path.exists());
    }

    #[cfg(unix)]
    #[test]
    fn rejects_links_and_exposed_permissions() {
        use std::os::unix::fs::{PermissionsExt, symlink};

        let (root, dir) = store();
        let lease = Lease::reserve(&dir).unwrap();
        let path = lease.path();
        let alias = root.path().join("alias");
        symlink(&dir, &alias).unwrap();
        assert!(Lease::reserve(&alias).is_err());
        fs::remove_file(&path).unwrap();
        symlink(dir.join(KEY_FILE), &path).unwrap();
        assert!(Lease::open(&dir, lease.reference()).is_err());
        drop(lease);
        assert!(path.is_symlink());
        fs::set_permissions(&dir, fs::Permissions::from_mode(0o755)).unwrap();
        assert!(Lease::reserve(&dir).is_err());
    }
}
