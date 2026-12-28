// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

use std::{
    collections::BTreeSet,
    fs::{self, File, Metadata, OpenOptions},
    io::{self, IoSlice, Read, Seek, SeekFrom, Write},
    path::{Path, PathBuf},
    sync::{
        atomic::{AtomicBool, AtomicU64, Ordering},
        Arc, RwLock,
    },
    time::{SystemTime, UNIX_EPOCH},
};

const MAGIC: &[u8; 8] = b"MRSEG001";
const MAX_SEGMENTS: usize = 65536;
const MAX_BYTES: u64 = 512 * 1024 * 1024;
const LOG_LIMIT: u64 = 32 * 1024 * 1024 * 1024 * 1024;

fn damaged(message: &str) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, message)
}
fn sync_directory(path: &Path) -> io::Result<()> {
    #[cfg(unix)]
    File::open(path)?.sync_all()?;
    #[cfg(not(unix))]
    let _ = path;
    Ok(())
}
fn parent(path: &Path) -> &Path {
    path.parent()
        .filter(|p| !p.as_os_str().is_empty())
        .unwrap_or(Path::new("."))
}
fn directory(path: &Path) -> PathBuf {
    let mut name = path.as_os_str().to_os_string();
    name.push(".segments");
    name.into()
}
fn regular(path: &Path) -> io::Result<Metadata> {
    let metadata = fs::symlink_metadata(path)?;
    if !metadata.is_file() {
        return Err(damaged("journal segment must be a regular file"));
    }
    Ok(metadata)
}
fn real_directory(path: &Path) -> io::Result<()> {
    if !fs::symlink_metadata(path)?.is_dir() {
        return Err(damaged("journal segment directory is not a directory"));
    }
    Ok(())
}
fn owner(path: &Path) -> io::Result<Vec<u8>> {
    let mut bytes = b"MRSEGDIR1".to_vec();
    bytes.extend_from_slice(
        path.file_name()
            .ok_or_else(|| damaged("journal has no file name"))?
            .as_encoded_bytes(),
    );
    bytes.extend_from_slice(&super::digest(&bytes).to_be_bytes());
    Ok(bytes)
}
fn read_small(path: &Path, limit: usize) -> io::Result<Vec<u8>> {
    if regular(path)?.len() > limit as u64 {
        return Err(damaged("journal layout exceeds its bound"));
    }
    let mut bytes = Vec::new();
    File::open(path)?
        .take(limit as u64 + 1)
        .read_to_end(&mut bytes)?;
    if bytes.len() > limit {
        return Err(damaged("journal layout exceeds its bound"));
    }
    Ok(bytes)
}
fn check_root(path: &Path, create: bool) -> io::Result<PathBuf> {
    let root = directory(path);
    let expected = owner(path)?;
    if create {
        match fs::create_dir(&root) {
            Ok(()) => {
                let mut file = OpenOptions::new()
                    .write(true)
                    .create_new(true)
                    .open(root.join("owner"))?;
                file.write_all(&expected)?;
                file.sync_all()?;
                sync_directory(&root)?;
                sync_directory(parent(&root))?;
            }
            Err(error) if error.kind() == io::ErrorKind::AlreadyExists => {}
            Err(error) => return Err(error),
        }
    }
    real_directory(&root)?;
    if read_small(&root.join("owner"), 4096)? != expected {
        return Err(damaged("journal segment directory owner mismatch"));
    }
    Ok(root)
}

#[derive(Clone, Copy, PartialEq, Eq)]
struct Layout {
    bytes: u64,
    generation: u128,
}
impl Layout {
    fn encode(self) -> [u8; 40] {
        let mut bytes = [0; 40];
        bytes[..8].copy_from_slice(MAGIC);
        bytes[8..16].copy_from_slice(&self.bytes.to_be_bytes());
        bytes[16..32].copy_from_slice(&self.generation.to_be_bytes());
        let checksum = super::digest(&bytes[..32]);
        bytes[32..].copy_from_slice(&checksum.to_be_bytes());
        bytes
    }
    fn decode(bytes: &[u8]) -> io::Result<Self> {
        if bytes.len() != 40
            || &bytes[..8] != MAGIC
            || super::digest(&bytes[..32]) != u64::from_be_bytes(bytes[32..40].try_into().unwrap())
        {
            return Err(damaged("invalid segmented journal layout"));
        }
        let layout = Self {
            bytes: u64::from_be_bytes(bytes[8..16].try_into().unwrap()),
            generation: u128::from_be_bytes(bytes[16..32].try_into().unwrap()),
        };
        if !(4096..=MAX_BYTES).contains(&layout.bytes) {
            return Err(damaged("invalid journal segment target"));
        }
        Ok(layout)
    }
    fn name(self) -> String {
        format!("g-{:032x}", self.generation)
    }
}
fn segment_name(start: u64) -> String {
    format!("{start:016x}.wal")
}
fn parse_segment(name: &str) -> Option<u64> {
    let start = u64::from_str_radix(name.strip_suffix(".wal")?, 16).ok()?;
    (segment_name(start) == name).then_some(start)
}

struct Generation {
    root: PathBuf,
    path: PathBuf,
    layout: Layout,
    starts: RwLock<Vec<u64>>,
    lease: File,
    retired: AtomicBool,
}
impl Generation {
    fn load(root: PathBuf, layout: Layout) -> io::Result<(Arc<Self>, u64)> {
        let path = root.join(layout.name());
        real_directory(&path)?;
        if read_small(&path.join("layout"), 40)? != layout.encode() {
            return Err(damaged("journal generation layout mismatch"));
        }
        regular(&path.join("lease"))?;
        let lease = File::open(path.join("lease"))?;
        fs2::FileExt::try_lock_shared(&lease)?;
        let mut segments = Vec::new();
        for item in fs::read_dir(&path)? {
            let item = item?;
            let name = item.file_name();
            let name = name
                .to_str()
                .ok_or_else(|| damaged("invalid segment name"))?;
            if name == "layout" || name == "lease" {
                continue;
            }
            let start = parse_segment(name)
                .ok_or_else(|| damaged("unrecognized journal generation entry"))?;
            let length = regular(&item.path())?.len();
            if segments.len() == MAX_SEGMENTS || length > MAX_BYTES + 32 * 1024 * 1024 {
                return Err(damaged("journal generation exceeds storage bounds"));
            }
            segments.push((start, length));
        }
        segments.sort_unstable();
        if segments.first().is_none_or(|(start, _)| *start != 0) {
            return Err(damaged("journal generation has no initial segment"));
        }
        let mut length = 0u64;
        for (number, &(start, bytes)) in segments.iter().enumerate() {
            if start != length || (bytes == 0 && number + 1 != segments.len()) {
                return Err(damaged(
                    "journal generation has a missing or incomplete sealed segment",
                ));
            }
            length = length
                .checked_add(bytes)
                .filter(|end| *end <= LOG_LIMIT)
                .ok_or_else(|| damaged("segmented journal exceeds size limit"))?;
        }
        let generation = Self {
            root,
            path,
            layout,
            starts: RwLock::new(segments.into_iter().map(|(start, _)| start).collect()),
            lease,
            retired: AtomicBool::new(false),
        };
        Ok((Arc::new(generation), length))
    }
    fn create(path: &Path, bytes: u64) -> io::Result<Arc<Self>> {
        if !(4096..=MAX_BYTES).contains(&bytes) {
            return Err(damaged("invalid journal segment target"));
        }
        let root = check_root(path, true)?;
        static SEQUENCE: AtomicU64 = AtomicU64::new(0);
        for _ in 0..64 {
            let generation = SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .map_err(io::Error::other)?
                .as_nanos()
                ^ (u128::from(std::process::id()) << 64)
                ^ u128::from(SEQUENCE.fetch_add(1, Ordering::Relaxed));
            let layout = Layout { bytes, generation };
            let target = root.join(layout.name());
            match fs::create_dir(&target) {
                Ok(()) => {}
                Err(error) if error.kind() == io::ErrorKind::AlreadyExists => continue,
                Err(error) => return Err(error),
            }
            let mut metadata = OpenOptions::new()
                .write(true)
                .create_new(true)
                .open(target.join("layout"))?;
            metadata.write_all(&layout.encode())?;
            metadata.sync_all()?;
            let lease = OpenOptions::new()
                .read(true)
                .write(true)
                .create_new(true)
                .open(target.join("lease"))?;
            fs2::FileExt::try_lock_shared(&lease)?;
            lease.sync_all()?;
            OpenOptions::new()
                .write(true)
                .create_new(true)
                .open(target.join(segment_name(0)))?
                .sync_all()?;
            sync_directory(&target)?;
            sync_directory(&root)?;
            return Ok(Arc::new(Self {
                root,
                path: target,
                layout,
                starts: RwLock::new(vec![0]),
                lease,
                retired: AtomicBool::new(false),
            }));
        }
        Err(io::Error::new(
            io::ErrorKind::AlreadyExists,
            "journal generation names exhausted",
        ))
    }
    fn clean(path: &Path, layout: Layout) -> io::Result<bool> {
        real_directory(path)?;
        if read_small(&path.join("layout"), 40)? != layout.encode() {
            return Ok(false);
        }
        regular(&path.join("lease"))?;
        let lease = File::open(path.join("lease"))?;
        if fs2::FileExt::try_lock_exclusive(&lease).is_err() {
            return Ok(false);
        }
        let mut files = Vec::new();
        for item in fs::read_dir(path)? {
            let item = item?;
            let name = item.file_name();
            let Some(name) = name.to_str() else {
                return Ok(false);
            };
            if name != "layout" && name != "lease" && parse_segment(name).is_none() {
                return Ok(false);
            }
            regular(&item.path())?;
            files.push(item.path());
        }
        // Remove only validated direct files. An unexpected concurrent entry
        // makes remove_dir fail; it is never recursively traversed or removed.
        let mut metadata = Vec::new();
        for file in files {
            if file
                .file_name()
                .is_some_and(|name| name == "layout" || name == "lease")
            {
                metadata.push(file);
            } else {
                fs::remove_file(file)?;
            }
        }
        // Keep the identifying layout durable until every data unlink is
        // durable, so interrupted reclamation remains discoverable on reopen.
        sync_directory(path)?;
        #[cfg(test)]
        super::checkpoint_crash_point("after_segment_unlink");
        metadata.sort_by_key(|file| file.file_name().is_some_and(|name| name == "lease"));
        for file in metadata {
            fs::remove_file(file)?;
        }
        fs::remove_dir(path)?;
        sync_directory(parent(path))?;
        Ok(true)
    }
}
impl Drop for Generation {
    fn drop(&mut self) {
        if self.retired.load(Ordering::Acquire) && fs2::FileExt::unlock(&self.lease).is_ok() {
            let _ = Self::clean(&self.path, self.layout);
        }
    }
}

struct Cached {
    start: u64,
    file: File,
    position: u64,
}
pub(super) struct Segmented {
    root_file: File,
    generation: Arc<Generation>,
    cached: Option<Cached>,
    length: u64,
    position: u64,
    active_limit: u64,
    writable: bool,
    dirty: BTreeSet<u64>,
    directory_dirty: bool,
}
impl Segmented {
    fn new(root_file: File, generation: Arc<Generation>, length: u64, writable: bool) -> Self {
        let start = *generation.starts.read().unwrap().last().unwrap();
        let active_limit = length.max(start.saturating_add(generation.layout.bytes));
        Self {
            root_file,
            generation,
            cached: None,
            length,
            position: 0,
            active_limit,
            writable,
            dirty: BTreeSet::new(),
            directory_dirty: false,
        }
    }
    fn at(&mut self, start: u64, position: u64) -> io::Result<&mut Cached> {
        if self
            .cached
            .as_ref()
            .is_none_or(|cached| cached.start != start)
        {
            let path = self.generation.path.join(segment_name(start));
            regular(&path)?;
            let file = OpenOptions::new()
                .read(true)
                .write(self.writable)
                .open(path)?;
            self.cached = Some(Cached {
                start,
                file,
                position: 0,
            });
        }
        let cached = self.cached.as_mut().unwrap();
        let offset = position
            .checked_sub(start)
            .ok_or_else(|| damaged("invalid segment offset"))?;
        if cached.position != offset {
            cached.file.seek(SeekFrom::Start(offset))?;
            cached.position = offset;
        }
        Ok(cached)
    }
    fn bounds(&self, position: u64) -> io::Result<(u64, u64)> {
        let starts = self
            .generation
            .starts
            .read()
            .map_err(|_| damaged("journal segment table poisoned"))?;
        let index = starts
            .partition_point(|start| *start <= position)
            .checked_sub(1)
            .ok_or_else(|| damaged("journal position precedes segment table"))?;
        Ok((
            starts[index],
            starts.get(index + 1).copied().unwrap_or(self.length),
        ))
    }
    fn start_record(&mut self, position: u64, bytes: u64) -> io::Result<bool> {
        if !self.writable {
            return Err(io::Error::new(
                io::ErrorKind::PermissionDenied,
                "journal is read-only",
            ));
        }
        let start = *self.generation.starts.read().unwrap().last().unwrap();
        let end = position
            .checked_add(bytes)
            .filter(|end| *end <= LOG_LIMIT)
            .ok_or_else(|| damaged("segmented journal exceeds size limit"))?;
        if position < start || position > self.length {
            return Err(damaged("journal append outside active segment"));
        }
        self.active_limit = end.max(start.saturating_add(self.generation.layout.bytes));
        self.position = position;
        if position == start || end - start <= self.generation.layout.bytes {
            return Ok(false);
        }
        if self.generation.starts.read().unwrap().len() == MAX_SEGMENTS {
            return Err(damaged("journal segment count limit reached"));
        }
        self.at(start, position)?.file.set_len(position - start)?;
        self.at(start, position)?.file.sync_all()?;
        // Sealed segment length must reach stable storage before a later name
        // can survive a crash. Otherwise a torn old append looks like a hole.
        sync_directory(&self.generation.path)?;
        self.dirty.remove(&start);
        let file = OpenOptions::new()
            .read(true)
            .write(true)
            .create_new(true)
            .open(self.generation.path.join(segment_name(position)))?;
        self.generation.starts.write().unwrap().push(position);
        self.cached = Some(Cached {
            start: position,
            file,
            position: 0,
        });
        self.length = position;
        self.active_limit = end.max(position.saturating_add(self.generation.layout.bytes));
        self.directory_dirty = true;
        self.dirty.insert(position);
        Ok(true)
    }
    fn set_len(&mut self, length: u64) -> io::Result<()> {
        if !self.writable || length > self.length {
            return Err(damaged("invalid segmented journal truncation"));
        }
        self.cached = None;
        let mut starts = self.generation.starts.write().unwrap();
        while starts.len() > 1 && *starts.last().unwrap() >= length {
            let start = starts.pop().unwrap();
            fs::remove_file(self.generation.path.join(segment_name(start)))?;
            self.dirty.remove(&start);
            self.directory_dirty = true;
        }
        let start = *starts.last().unwrap();
        OpenOptions::new()
            .write(true)
            .open(self.generation.path.join(segment_name(start)))?
            .set_len(length - start)?;
        self.dirty.insert(start);
        self.length = length;
        self.position = self.position.min(length);
        self.active_limit = length.max(start.saturating_add(self.generation.layout.bytes));
        Ok(())
    }
    fn sync_all(&mut self) -> io::Result<()> {
        for start in &self.dirty {
            OpenOptions::new()
                .write(true)
                .open(self.generation.path.join(segment_name(*start)))?
                .sync_all()?;
        }
        if self.directory_dirty {
            sync_directory(&self.generation.path)?;
        }
        sync_directory(&self.generation.root)?;
        self.root_file.sync_all()?;
        self.dirty.clear();
        self.directory_dirty = false;
        Ok(())
    }
}

pub(super) enum JournalFile {
    Single(File),
    Segmented(Segmented),
}
impl From<File> for JournalFile {
    fn from(file: File) -> Self {
        Self::Single(file)
    }
}
#[derive(Clone, Default)]
pub(super) struct ReaderSource(Option<Arc<Generation>>);
impl ReaderSource {
    pub(super) fn open(&self, path: &Path, length: u64) -> io::Result<JournalFile> {
        match &self.0 {
            None => JournalFile::reader(path),
            Some(generation) => Ok(JournalFile::Segmented(Segmented::new(
                File::open(path)?,
                Arc::clone(generation),
                length,
                false,
            ))),
        }
    }
}
impl JournalFile {
    pub(super) fn open(
        mut file: File,
        path: &Path,
        segment_bytes: Option<u64>,
        writable: bool,
    ) -> io::Result<Self> {
        let length = file.metadata()?.len();
        if length == 0 {
            if let Some(bytes) = segment_bytes {
                let generation = Generation::create(path, bytes)?;
                #[cfg(target_os = "linux")]
                {
                    use std::os::unix::fs::MetadataExt;
                    if fs::metadata(&generation.path)?.dev() != file.metadata()?.dev() {
                        return Err(damaged("journal segments are on a different filesystem"));
                    }
                }
                file.write_all(&generation.layout.encode())?;
                return Ok(Self::Segmented(Segmented::new(
                    file, generation, 0, writable,
                )));
            }
        }
        let mut magic = [0; 8];
        if length >= 8 {
            file.read_exact(&mut magic)?;
            file.seek(SeekFrom::Start(0))?;
        }
        if &magic != MAGIC {
            return Ok(Self::Single(file));
        }
        if length != 40 {
            return Err(damaged("invalid segmented journal manifest size"));
        }
        let mut bytes = [0; 40];
        file.read_exact(&mut bytes)?;
        let layout = Layout::decode(&bytes)?;
        let root = check_root(path, false)?;
        let (generation, length) = Generation::load(root, layout)?;
        #[cfg(target_os = "linux")]
        {
            use std::os::unix::fs::MetadataExt;
            if fs::metadata(&generation.path)?.dev() != file.metadata()?.dev() {
                return Err(damaged("journal segments are on a different filesystem"));
            }
        }
        Ok(Self::Segmented(Segmented::new(
            file, generation, length, writable,
        )))
    }
    pub(super) fn reader(path: &Path) -> io::Result<Self> {
        Self::open(File::open(path)?, path, None, false)
    }
    pub(super) fn reader_source(&self) -> ReaderSource {
        match self {
            Self::Single(_) => ReaderSource(None),
            Self::Segmented(file) => ReaderSource(Some(Arc::clone(&file.generation))),
        }
    }
    pub(super) fn set_read_length(&mut self, length: u64) {
        if let Self::Segmented(file) = self {
            file.length = length;
        }
    }
    pub(super) fn capture(&self, path: &Path) -> io::Result<Self> {
        match self {
            Self::Single(_) => Ok(Self::Single(File::open(path)?)),
            Self::Segmented(file) => Ok(Self::Segmented(Segmented::new(
                File::open(path)?,
                Arc::clone(&file.generation),
                file.length,
                false,
            ))),
        }
    }
    pub(super) fn metadata(&self) -> io::Result<Metadata> {
        match self {
            Self::Single(file) => file.metadata(),
            Self::Segmented(file) => file.root_file.metadata(),
        }
    }
    pub(super) fn len(&self) -> io::Result<u64> {
        match self {
            Self::Single(file) => Ok(file.metadata()?.len()),
            Self::Segmented(file) => Ok(file.length),
        }
    }
    pub(super) fn segment_bytes(&self) -> Option<u64> {
        match self {
            Self::Single(_) => None,
            Self::Segmented(file) => Some(file.generation.layout.bytes),
        }
    }
    pub(super) fn limit(&self) -> u64 {
        if self.segment_bytes().is_some() {
            LOG_LIMIT
        } else {
            MAX_BYTES
        }
    }
    pub(super) fn allocation_limit(&self) -> u64 {
        match self {
            Self::Single(_) => u64::MAX,
            Self::Segmented(file) => file.active_limit,
        }
    }
    pub(super) fn single_file(&self) -> Option<&File> {
        match self {
            Self::Single(file) => Some(file),
            _ => None,
        }
    }
    pub(super) fn start_record(&mut self, position: u64, bytes: u64) -> io::Result<bool> {
        match self {
            Self::Single(_) => Ok(false),
            Self::Segmented(file) => file.start_record(position, bytes),
        }
    }
    pub(super) fn set_len(&mut self, length: u64) -> io::Result<()> {
        match self {
            Self::Single(file) => file.set_len(length),
            Self::Segmented(file) => file.set_len(length),
        }
    }
    pub(super) fn sync_all(&mut self) -> io::Result<()> {
        match self {
            Self::Single(file) => file.sync_all(),
            Self::Segmented(file) => file.sync_all(),
        }
    }
    pub(super) fn sync_data(&mut self) -> io::Result<()> {
        match self {
            Self::Single(file) => file.sync_data(),
            Self::Segmented(file) => file.sync_all(),
        }
    }
    pub(super) fn mark_synced(&mut self) {
        if let Self::Segmented(file) = self {
            file.dirty.clear();
            file.directory_dirty = false;
        }
    }
    #[cfg(target_os = "linux")]
    pub(super) fn reserve_blocks(&mut self, start: u64, bytes: u64) -> u64 {
        match self {
            Self::Single(file) => {
                let _ = rustix::fs::fallocate(
                    file,
                    rustix::fs::FallocateFlags::KEEP_SIZE,
                    start,
                    bytes,
                );
                start.saturating_add(bytes)
            }
            Self::Segmented(file) => {
                let first = *file.generation.starts.read().unwrap().last().unwrap();
                let end = start.saturating_add(bytes).min(file.active_limit);
                if let Some(size) = end.checked_sub(start).filter(|size| *size != 0) {
                    if let Ok(cached) = file.at(first, file.position) {
                        let _ = rustix::fs::fallocate(
                            &cached.file,
                            rustix::fs::FallocateFlags::KEEP_SIZE,
                            start - first,
                            size,
                        );
                    }
                }
                end
            }
        }
    }
    pub(super) fn retirement(&self) -> Option<Retirement> {
        match self {
            Self::Single(_) => None,
            Self::Segmented(file) => Some(Retirement(Arc::clone(&file.generation))),
        }
    }
    pub(super) fn cleanup(&self, path: &Path) -> io::Result<()> {
        let (root, current) = match self {
            Self::Segmented(file) => (
                file.generation.root.clone(),
                Some(file.generation.layout.generation),
            ),
            Self::Single(_) => {
                let Ok(root) = check_root(path, false) else {
                    return Ok(());
                };
                (root, None)
            }
        };
        for item in fs::read_dir(&root)? {
            let item = item?;
            let name = item.file_name();
            let Some(name) = name.to_str().and_then(|name| name.strip_prefix("g-")) else {
                continue;
            };
            let Ok(generation) = u128::from_str_radix(name, 16) else {
                continue;
            };
            if format!("{generation:032x}") != name || Some(generation) == current {
                continue;
            }
            real_directory(&item.path())?;
            let Ok(layout) = read_small(&item.path().join("layout"), 40)
                .and_then(|bytes| Layout::decode(&bytes))
            else {
                continue;
            };
            if layout.generation == generation {
                Generation::clean(&item.path(), layout)?;
            }
        }
        Ok(())
    }
}
pub(super) struct Retirement(Arc<Generation>);
impl Retirement {
    pub(super) fn retire(self) {
        self.0.retired.store(true, Ordering::Release);
    }
}
impl Read for JournalFile {
    fn read(&mut self, output: &mut [u8]) -> io::Result<usize> {
        match self {
            Self::Single(file) => file.read(output),
            Self::Segmented(file) => {
                if output.is_empty() || file.position >= file.length {
                    return Ok(0);
                }
                let (start, end) = file.bounds(file.position)?;
                let want = output
                    .len()
                    .min((end.min(file.length) - file.position) as usize);
                let cached = file.at(start, file.position)?;
                let bytes = cached.file.read(&mut output[..want])?;
                if bytes == 0 {
                    return Err(damaged("journal segment ended before its boundary"));
                }
                cached.position += bytes as u64;
                file.position += bytes as u64;
                Ok(bytes)
            }
        }
    }
}
impl Write for JournalFile {
    fn write(&mut self, input: &[u8]) -> io::Result<usize> {
        self.write_vectored(&[IoSlice::new(input)])
    }
    fn write_vectored(&mut self, input: &[IoSlice<'_>]) -> io::Result<usize> {
        match self {
            Self::Single(file) => file.write_vectored(input),
            Self::Segmented(file) => {
                if !file.writable {
                    return Err(io::Error::new(
                        io::ErrorKind::PermissionDenied,
                        "journal is read-only",
                    ));
                }
                let start = *file.generation.starts.read().unwrap().last().unwrap();
                if file.position < start || file.position > file.active_limit {
                    return Err(damaged("write outside active journal segment"));
                }
                let mut remaining = file.active_limit - file.position;
                let mut slices: [IoSlice<'_>; 64] = std::array::from_fn(|_| IoSlice::new(&[]));
                let mut count = 0;
                for part in input.iter().filter(|part| !part.is_empty()).take(64) {
                    if remaining == 0 {
                        break;
                    }
                    let bytes = part.len().min(remaining as usize);
                    slices[count] = IoSlice::new(&part[..bytes]);
                    remaining -= bytes as u64;
                    count += 1;
                }
                if count == 0 {
                    return Ok(0);
                }
                let cached = file.at(start, file.position)?;
                let bytes = cached.file.write_vectored(&slices[..count])?;
                cached.position += bytes as u64;
                file.position += bytes as u64;
                file.length = file.length.max(file.position);
                file.dirty.insert(start);
                Ok(bytes)
            }
        }
    }
    fn flush(&mut self) -> io::Result<()> {
        match self {
            Self::Single(file) => file.flush(),
            Self::Segmented(_) => Ok(()),
        }
    }
}
impl Seek for JournalFile {
    fn seek(&mut self, position: SeekFrom) -> io::Result<u64> {
        match self {
            Self::Single(file) => file.seek(position),
            Self::Segmented(file) => {
                let next = match position {
                    SeekFrom::Start(position) => i128::from(position),
                    SeekFrom::End(offset) => i128::from(file.length) + i128::from(offset),
                    SeekFrom::Current(offset) => i128::from(file.position) + i128::from(offset),
                };
                if next < 0 || next > i128::from(LOG_LIMIT) {
                    return Err(damaged("invalid journal seek"));
                }
                file.position = next as u64;
                Ok(file.position)
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn create(path: &Path) -> JournalFile {
        JournalFile::open(
            OpenOptions::new()
                .read(true)
                .write(true)
                .create_new(true)
                .open(path)
                .unwrap(),
            path,
            Some(4096),
            true,
        )
        .unwrap()
    }
    fn append(file: &mut JournalFile, position: &mut u64, bytes: &[u8]) {
        file.start_record(*position, bytes.len() as u64).unwrap();
        file.write_all(bytes).unwrap();
        *position += bytes.len() as u64;
    }
    fn generation(file: &JournalFile) -> PathBuf {
        match file {
            JournalFile::Segmented(file) => file.generation.path.clone(),
            _ => panic!("expected segmented storage"),
        }
    }
    fn read(mut file: JournalFile, length: u64) -> Vec<u8> {
        file.seek(SeekFrom::Start(0)).unwrap();
        let mut bytes = Vec::new();
        file.take(length).read_to_end(&mut bytes).unwrap();
        bytes
    }

    #[test]
    fn record_rotation_preserves_offsets_and_captured_lengths() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("peer.wal");
        let mut file = create(&path);
        let mut length = 0;
        let mut expected = Vec::new();
        for n in 0..3 {
            let bytes = vec![n; 1024];
            append(&mut file, &mut length, &bytes);
            expected.extend(bytes);
        }
        file.sync_all().unwrap();
        let captured = file.capture(&path).unwrap();
        let prefix = expected.clone();
        for n in 3..20 {
            let bytes = vec![n; 1024];
            append(&mut file, &mut length, &bytes);
            expected.extend(bytes);
        }
        file.sync_all().unwrap();
        assert_eq!(fs::metadata(&path).unwrap().len(), 40);
        let data_files = fs::read_dir(generation(&file))
            .unwrap()
            .filter_map(Result::ok)
            .filter(|entry| {
                entry
                    .path()
                    .extension()
                    .is_some_and(|extension| extension == "wal")
            })
            .count();
        assert_eq!(data_files, 5);
        assert_eq!(read(captured, prefix.len() as u64), prefix);
        assert_eq!(read(JournalFile::reader(&path).unwrap(), length), expected);
    }

    #[test]
    fn live_cache_sources_share_rotation_without_directory_rescans() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("peer.wal");
        let mut file = create(&path);
        let mut length = 0;
        append(&mut file, &mut length, &[1; 1024]);
        file.sync_all().unwrap();
        let mut reader = file.reader_source().open(&path, length).unwrap();
        for _ in 0..10 {
            append(&mut file, &mut length, &[2; 1024]);
        }
        file.sync_all().unwrap();
        reader.set_read_length(length);
        let bytes = read(reader, length);
        assert_eq!(&bytes[..1024], &[1; 1024]);
        assert_eq!(&bytes[1024..], &[2; 10 * 1024]);
    }

    #[test]
    fn oversized_records_remain_whole_and_next_records_rotate() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("peer.wal");
        let mut file = create(&path);
        let mut length = 0;
        append(&mut file, &mut length, &[1; 16384]);
        append(&mut file, &mut length, &[2; 1024]);
        file.sync_all().unwrap();
        let root = generation(&file);
        assert_eq!(
            fs::metadata(root.join(segment_name(0))).unwrap().len(),
            16384
        );
        assert_eq!(
            fs::metadata(root.join(segment_name(16384))).unwrap().len(),
            1024
        );
        assert_eq!(
            read(JournalFile::reader(&path).unwrap(), length).len(),
            17408
        );
    }

    #[test]
    fn sealing_truncates_only_spare_capacity_and_keeps_captured_data() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("peer.wal");
        let mut file = create(&path);
        file.start_record(0, 3072).unwrap();
        file.write_all(&[0; 4096]).unwrap();
        file.seek(SeekFrom::Start(0)).unwrap();
        file.write_all(&[7; 3072]).unwrap();
        file.sync_all().unwrap();
        let captured = file.capture(&path).unwrap();
        assert!(file.start_record(3072, 2048).unwrap());
        file.write_all(&[8; 2048]).unwrap();
        file.sync_all().unwrap();
        assert_eq!(
            fs::metadata(generation(&file).join(segment_name(0)))
                .unwrap()
                .len(),
            3072
        );
        assert_eq!(read(captured, 3072), vec![7; 3072]);
        assert_eq!(
            read(JournalFile::reader(&path).unwrap(), 5120),
            [vec![7; 3072], vec![8; 2048]].concat()
        );
    }

    #[test]
    fn missing_and_shortened_sealed_segments_refuse_to_open() {
        for remove in [false, true] {
            let dir = tempfile::tempdir().unwrap();
            let path = dir.path().join("peer.wal");
            let mut file = create(&path);
            let mut length = 0;
            for _ in 0..3 {
                append(&mut file, &mut length, &[1; 4096]);
            }
            file.sync_all().unwrap();
            let victim = generation(&file).join(segment_name(4096));
            drop(file);
            if remove {
                fs::remove_file(victim).unwrap();
            } else {
                OpenOptions::new()
                    .write(true)
                    .open(victim)
                    .unwrap()
                    .set_len(4095)
                    .unwrap();
            }
            assert!(JournalFile::reader(&path).is_err());
        }
    }

    #[test]
    fn generation_retirement_waits_for_captured_and_independent_readers() {
        for independent in [false, true] {
            let dir = tempfile::tempdir().unwrap();
            let path = dir.path().join("peer.wal");
            let mut old = create(&path);
            let mut length = 0;
            append(&mut old, &mut length, &[9; 4096]);
            old.sync_all().unwrap();
            let old_path = generation(&old);
            let reader = if independent {
                JournalFile::reader(&path).unwrap()
            } else {
                old.capture(&path).unwrap()
            };
            let temporary = dir.path().join("replacement");
            let raw = OpenOptions::new()
                .read(true)
                .write(true)
                .create_new(true)
                .open(&temporary)
                .unwrap();
            let mut new = JournalFile::open(raw, &path, Some(4096), true).unwrap();
            let mut new_length = 0;
            append(&mut new, &mut new_length, &[4; 1024]);
            new.sync_all().unwrap();
            fs::rename(&temporary, &path).unwrap();
            sync_directory(dir.path()).unwrap();
            let retirement = old.retirement().unwrap();
            drop(old);
            retirement.retire();
            assert!(old_path.exists());
            new.cleanup(&path).unwrap();
            assert!(
                old_path.exists(),
                "an independent generation lease protects old files"
            );
            assert_eq!(read(reader, length), vec![9; 4096]);
            new.cleanup(&path).unwrap();
            assert!(!old_path.exists());
            assert_eq!(
                read(JournalFile::reader(&path).unwrap(), new_length),
                vec![4; 1024]
            );
        }
    }

    #[test]
    fn root_layout_damage_and_foreign_directories_are_not_reinterpreted() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("peer.wal");
        let mut file = create(&path);
        let mut length = 0;
        append(&mut file, &mut length, &[1; 4096]);
        file.sync_all().unwrap();
        drop(file);
        let mut root = OpenOptions::new()
            .read(true)
            .write(true)
            .open(&path)
            .unwrap();
        root.seek(SeekFrom::Start(32)).unwrap();
        root.write_all(&[0; 8]).unwrap();
        root.sync_all().unwrap();
        assert!(JournalFile::reader(&path).is_err());
        let other = dir.path().join("foreign.wal");
        fs::create_dir(directory(&other)).unwrap();
        assert!(JournalFile::open(
            OpenOptions::new()
                .read(true)
                .write(true)
                .create_new(true)
                .open(&other)
                .unwrap(),
            &other,
            Some(4096),
            true
        )
        .is_err());
        assert!(directory(&other).exists());
    }

    #[test]
    fn legacy_files_keep_their_original_layout_and_positioning() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("legacy.wal");
        fs::write(&path, b"ordinary journal").unwrap();
        let mut file = JournalFile::open(
            OpenOptions::new()
                .read(true)
                .write(true)
                .open(&path)
                .unwrap(),
            &path,
            Some(4096),
            true,
        )
        .unwrap();
        assert!(file.single_file().is_some());
        file.seek(SeekFrom::End(0)).unwrap();
        file.write_all(b" tail").unwrap();
        file.sync_data().unwrap();
        assert_eq!(fs::read(path).unwrap(), b"ordinary journal tail");
    }
}
