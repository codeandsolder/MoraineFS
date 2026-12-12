use std::ffi::OsString;
use std::fs::{self, File, OpenOptions};
use std::io::{self, Write};
use std::os::unix::ffi::{OsStrExt, OsStringExt};
use std::os::unix::fs::{MetadataExt, OpenOptionsExt};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};

use walkdir::WalkDir;

use crate::paths::Layout;

static TEMP_SERIAL: AtomicU64 = AtomicU64::new(0);

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Generation {
    pub size: u64,
    pub mtime_ns: i64,
    pub ctime_ns: i64,
}

impl Generation {
    /// Build a generation fingerprint from filesystem metadata.
    ///
    /// # Errors
    ///
    /// Returns an error if a timestamp cannot be represented as signed nanoseconds.
    pub fn from_metadata(metadata: &fs::Metadata) -> io::Result<Self> {
        Self::from_parts(
            metadata.len(),
            (metadata.mtime(), metadata.mtime_nsec()),
            (metadata.ctime(), metadata.ctime_nsec()),
        )
    }

    /// Build a generation fingerprint from the directory walk's metadata.
    ///
    /// # Errors
    ///
    /// Returns an error if a timestamp cannot be represented as signed nanoseconds.
    pub fn from_walk_metadata(metadata: &walkdir::Metadata) -> io::Result<Self> {
        use walkdir::os::unix::MetadataExt;
        Self::from_parts(
            metadata.len(),
            (metadata.mtime(), metadata.mtime_nsec()),
            (metadata.ctime(), metadata.ctime_nsec()),
        )
    }

    fn from_parts(size: u64, mtime: (i64, i64), ctime: (i64, i64)) -> io::Result<Self> {
        Ok(Self {
            size,
            mtime_ns: nanoseconds(mtime.0, mtime.1)?,
            ctime_ns: nanoseconds(ctime.0, ctime.1)?,
        })
    }
}

fn nanoseconds(seconds: i64, nanos: i64) -> io::Result<i64> {
    seconds
        .checked_mul(1_000_000_000)
        .and_then(|value| value.checked_add(nanos))
        .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidData, "timestamp overflows i64 ns"))
}

pub trait MetadataStore: Send + Sync {
    /// Read the persisted generation for `source`, if one exists and is valid.
    ///
    /// # Errors
    ///
    /// Returns an error if the source path cannot be mapped or state storage cannot be read.
    fn read_generation(&self, source: &Path) -> io::Result<Option<Generation>>;

    /// Atomically persist the generation for `source`.
    ///
    /// # Errors
    ///
    /// Returns an error if path mapping, state-file I/O, or durability synchronization fails.
    fn write_generation(&self, source: &Path, generation: Generation) -> io::Result<()>;

    /// Remove persisted generation state for `source`.
    ///
    /// # Errors
    ///
    /// Returns an error if path mapping or state removal fails.
    fn remove_generation(&self, source: &Path) -> io::Result<()>;

    /// Enumerate logical source paths with persisted generation state.
    ///
    /// # Errors
    ///
    /// Returns an error if state storage cannot be enumerated or decoded.
    fn sources(&self) -> io::Result<Vec<PathBuf>>;
}

#[derive(Debug, Clone)]
pub struct FileMetadataStore {
    layout: Layout,
    root: PathBuf,
}

impl FileMetadataStore {
    #[must_use = "the returned store is needed to access persistent metadata"]
    pub const fn new(layout: Layout, root: PathBuf) -> Self {
        Self { layout, root }
    }

    fn path_for(&self, source: &Path) -> io::Result<PathBuf> {
        self.layout.adapter_path(&self.root, source, b".state")
    }
}

impl MetadataStore for FileMetadataStore {
    fn read_generation(&self, source: &Path) -> io::Result<Option<Generation>> {
        let path = self.path_for(source)?;
        let Ok(raw) = fs::read_to_string(path) else {
            return Ok(None);
        };
        let mut fields = raw.split_ascii_whitespace();
        let Some(size) = fields.next() else {
            return Ok(None);
        };
        let Some(mtime_ns) = fields.next() else {
            return Ok(None);
        };
        let Some(ctime_ns) = fields.next() else {
            return Ok(None);
        };
        if fields.next().is_some() {
            return Ok(None);
        }
        let parsed = (|| {
            Some(Generation {
                size: size.parse().ok()?,
                mtime_ns: mtime_ns.parse().ok()?,
                ctime_ns: ctime_ns.parse().ok()?,
            })
        })();
        Ok(parsed)
    }

    fn write_generation(&self, source: &Path, generation: Generation) -> io::Result<()> {
        let path = self.path_for(source)?;
        let parent = path.parent().ok_or_else(|| {
            io::Error::new(io::ErrorKind::InvalidInput, "state path has no parent")
        })?;
        fs::create_dir_all(parent)?;

        let serial = TEMP_SERIAL.fetch_add(1, Ordering::Relaxed);
        let file_name = path.file_name().ok_or_else(|| {
            io::Error::new(io::ErrorKind::InvalidInput, "state path has no file name")
        })?;
        let mut temp_name = Vec::with_capacity(file_name.as_bytes().len() + 48);
        temp_name.push(b'.');
        temp_name.extend_from_slice(file_name.as_bytes());
        temp_name.extend_from_slice(format!(".tmp.{}.{serial}", std::process::id()).as_bytes());
        let temp = parent.join(OsString::from_vec(temp_name));
        let mut file = OpenOptions::new()
            .write(true)
            .create_new(true)
            .mode(0o600)
            .open(&temp)?;
        writeln!(
            file,
            "{} {} {}",
            generation.size, generation.mtime_ns, generation.ctime_ns
        )?;
        file.sync_all()?;
        drop(file);
        fs::rename(&temp, &path)?;
        sync_directory(parent)
    }

    fn remove_generation(&self, source: &Path) -> io::Result<()> {
        remove_if_exists(&self.path_for(source)?)
    }

    fn sources(&self) -> io::Result<Vec<PathBuf>> {
        if !self.root.exists() {
            return Ok(Vec::new());
        }
        let mut sources = Vec::new();
        for entry in WalkDir::new(&self.root).follow_links(false) {
            let entry = match entry {
                Ok(entry) => entry,
                Err(error) => {
                    if let Some(io_error) = error.io_error()
                        && io_error.kind() != io::ErrorKind::NotFound
                    {
                        return Err(io::Error::new(io_error.kind(), io_error.to_string()));
                    }
                    continue;
                }
            };
            if !entry.file_type().is_file() {
                continue;
            }
            let name = entry.file_name().as_bytes();
            let Some(base) = name.strip_suffix(b".state") else {
                continue;
            };
            let relative = entry.path().strip_prefix(&self.root).map_err(|_| {
                io::Error::new(
                    io::ErrorKind::InvalidData,
                    "state path outside metadata root",
                )
            })?;
            let key = relative.with_file_name(OsString::from_vec(base.to_vec()));
            if let Ok(source) = self.layout.source_from_storage_key(&key) {
                sources.push(source);
            }
        }
        sources.sort();
        sources.dedup();
        Ok(sources)
    }
}

pub fn sync_directory(path: &Path) -> io::Result<()> {
    File::open(path)?.sync_all()
}

pub fn remove_if_exists(path: &Path) -> io::Result<()> {
    match fs::remove_file(path) {
        Ok(()) => Ok(()),
        Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(()),
        Err(error) => Err(error),
    }
}

#[cfg(test)]
mod metadata_tests {
    use super::*;

    #[test]
    fn walk_metadata_preserves_generation_fingerprint() -> io::Result<()> {
        let directory = tempfile::tempdir()?;
        let path = directory.path().join("object");
        fs::write(&path, b"generation")?;
        let direct = Generation::from_metadata(&fs::symlink_metadata(&path)?)?;
        let walk = WalkDir::new(directory.path())
            .min_depth(1)
            .into_iter()
            .next()
            .ok_or_else(|| io::Error::other("missing fixture object"))?
            .map_err(io::Error::other)?;
        let cached = Generation::from_walk_metadata(&walk.metadata().map_err(io::Error::other)?)?;
        assert_eq!(cached, direct);
        assert_eq!(cached.size, 10);
        Ok(())
    }
}
