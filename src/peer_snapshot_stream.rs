// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI
//! Bounded checkpoint framing for the independent peer runtime.
use super::*;
use crate::RateLimiter;

pub(super) struct WalAssembly {
    pending: Option<WalFragments>,
    wal_length: u64,
}
pub(super) struct RecoveredBatch {
    pub(super) record: WalBatch,
    pub(super) snapshot: Option<Arc<Snapshot>>,
}
struct WalFragments {
    record: WalBatch,
    snapshot: prost::bytes::BytesMut,
}
impl WalAssembly {
    pub(super) fn new(wal_length: u64) -> Self {
        Self {
            pending: None,
            wal_length,
        }
    }

    pub(super) fn accept(
        &mut self,
        mut record: WalBatch,
        position: u64,
        validation: &mut Vec<u8>,
    ) -> Result<Option<RecoveredBatch>, RaftError> {
        if record.version != 3 {
            if self.pending.is_some()
                || record.snapshot_offset != 0
                || record.snapshot_total != 0
                || record.snapshot_digest != 0
            {
                return Err(storage_error("interrupted or invalid checkpoint records"));
            }
            let snapshot = if record.version == 2 {
                let encoded = std::mem::take(&mut record.snapshot);
                match encoded.try_into_mut() {
                    Ok(encoded) => Some(decode_owned_snapshot(encoded, validation)?),
                    Err(encoded) => {
                        record.snapshot = encoded;
                        None
                    }
                }
            } else {
                None
            };
            return Ok(Some(RecoveredBatch { record, snapshot }));
        }
        if record.snapshot_total == 0
            || record.snapshot_total > SNAPSHOT_ENCODED_LIMIT as u64
            || record.snapshot_total > self.wal_length
            || record.snapshot.is_empty()
            || record.snapshot.len() > SNAPSHOT_FRAGMENT_BYTES
            || !record.entries.is_empty()
        {
            return Err(storage_error("invalid checkpoint record bounds"));
        }
        if let Some(pending) = &mut self.pending {
            if record.snapshot_offset != pending.snapshot.len() as u64
                || record.snapshot_total != pending.record.snapshot_total
                || record.snapshot_digest != pending.record.snapshot_digest
                || !record.hard_state.is_empty()
                || record.promotion_policy != pending.record.promotion_policy
            {
                return Err(storage_error("noncontiguous checkpoint records"));
            }
            if pending.snapshot.len() + record.snapshot.len()
                > pending.record.snapshot_total as usize
            {
                return Err(storage_error("checkpoint records exceed declared length"));
            }
            pending.snapshot.extend_from_slice(&record.snapshot);
        } else {
            if position != 0
                || record.snapshot_offset != 0
                || record.hard_state.is_empty()
                || record.snapshot.len() > record.snapshot_total as usize
            {
                return Err(storage_error("checkpoint records must begin the WAL"));
            }
            record.snapshot_offset = 0;
            let first = std::mem::take(&mut record.snapshot);
            let mut snapshot =
                prost::bytes::BytesMut::with_capacity(record.snapshot_total as usize);
            snapshot.extend_from_slice(&first);
            self.pending = Some(WalFragments { record, snapshot });
        }
        let pending = self.pending.as_ref().unwrap();
        if pending.snapshot.len() != pending.record.snapshot_total as usize {
            return Ok(None);
        }
        let pending = self.pending.take().unwrap();
        let snapshot = pending.snapshot;
        if digest(&snapshot) != pending.record.snapshot_digest {
            return Err(storage_error("checkpoint record stream checksum mismatch"));
        }
        let recovered = decode_owned_snapshot(snapshot, validation)?;
        let mut record = pending.record;
        record.version = 2;
        record.snapshot_total = 0;
        record.snapshot_digest = 0;
        Ok(Some(RecoveredBatch {
            record,
            snapshot: Some(recovered),
        }))
    }
    pub(super) fn finish(&self) -> Result<(), RaftError> {
        if self.pending.is_some() {
            return Err(storage_error("incomplete checkpoint record stream"));
        }
        Ok(())
    }
}

#[derive(Clone, PartialEq, prost::Message)]
pub(super) struct Fragment {
    #[prost(uint64, tag = "1")]
    pub from: u64,
    #[prost(uint64, tag = "2")]
    pub to: u64,
    #[prost(uint64, tag = "3")]
    pub term: u64,
    #[prost(uint64, tag = "4")]
    index: u64,
    #[prost(uint64, tag = "5")]
    total: u64,
    #[prost(fixed64, tag = "6")]
    checksum: u64,
    #[prost(uint64, tag = "7")]
    offset: u64,
    #[prost(bytes = "bytes", tag = "8")]
    data: prost::bytes::Bytes,
    #[prost(bool, tag = "9")]
    pub ack: bool,
    #[prost(bool, tag = "10")]
    pub file_backed: bool,
    #[prost(bool, tag = "11")]
    pub promotion_policy: bool,
}
impl Fragment {
    #[cfg(test)]
    fn corrupt_byte(&mut self, index: usize) {
        let mut data = self.data.to_vec();
        data[index] ^= 1;
        self.data = data.into();
    }

    pub(super) fn matches_canonical_encoding(&self, bytes: &[u8]) -> bool {
        let mut metadata = self.clone();
        metadata.data = Default::default();
        let metadata_len = metadata.encoded_len();
        let suffix_len = 2
            * (usize::from(self.ack)
                + usize::from(self.file_backed)
                + usize::from(self.promotion_policy));
        let prefix_len = metadata_len - suffix_len;
        let mut encoded = [0; 128];
        metadata.encode(&mut encoded.as_mut_slice()).unwrap();

        let mut input = bytes;
        let Some(rest) = input.strip_prefix(&encoded[..prefix_len]) else {
            return false;
        };
        input = rest;
        if !self.data.is_empty() {
            let Some(rest) = input.strip_prefix(&[0x42]) else {
                return false;
            };
            input = rest;
            if take_canonical_varint(&mut input) != Some(self.data.len() as u64) {
                return false;
            }
            let Some(rest) = input.strip_prefix(self.data.as_ref()) else {
                return false;
            };
            input = rest;
        }
        input == &encoded[prefix_len..metadata_len]
    }

    pub(super) fn validate(&self, options: &PeerOptions, term: u64) -> Result<(), RaftError> {
        if self.to != options.node_id
            || self.from == self.to
            || !options.voters.contains(&self.from)
            || self.term < term
            || self.term == 0
            || self.term == u64::MAX
            || self.index == 0
            || self.index == u64::MAX
            || self.total == 0
            || self.total
                > if self.file_backed {
                    checkpoint_file::MAX_FILE_BYTES + 8192
                } else {
                    SNAPSHOT_ENCODED_LIMIT as u64
                }
            || self.offset > self.total
        {
            return Err(invalid("invalid checkpoint fragment identity or bounds"));
        }
        if self.ack {
            if !self.data.is_empty() {
                return Err(invalid("checkpoint acknowledgment contains data"));
            }
        } else if self.offset == self.total
            || !self.offset.is_multiple_of(SNAPSHOT_FRAGMENT_BYTES as u64)
            || self.data.len()
                != (self.total - self.offset).min(SNAPSHOT_FRAGMENT_BYTES as u64) as usize
        {
            return Err(invalid("invalid checkpoint fragment extent"));
        }
        Ok(())
    }
    fn same_stream(&self, other: &Self) -> bool {
        self.from == other.from
            && self.to == other.to
            && self.term == other.term
            && self.index == other.index
            && self.total == other.total
            && self.checksum == other.checksum
            && self.file_backed == other.file_backed
            && self.promotion_policy == other.promotion_policy
    }
    fn acknowledgment(&self, offset: u64) -> Self {
        Self {
            from: self.to,
            to: self.from,
            offset,
            ack: true,
            ..self.identity()
        }
    }
    fn identity(&self) -> Self {
        Self {
            from: self.from,
            to: self.to,
            term: self.term,
            index: self.index,
            total: self.total,
            checksum: self.checksum,
            ack: self.ack,
            file_backed: self.file_backed,
            promotion_policy: self.promotion_policy,
            data: Default::default(),
            offset: 0,
        }
    }
}
enum Source {
    Memory(prost::bytes::Bytes),
    File {
        prefix: Vec<u8>,
        reader: File,
        payload: Arc<checkpoint_file::Blob>,
    },
}
impl Source {
    fn len(&self) -> usize {
        match self {
            Self::Memory(bytes) => bytes.len(),
            Self::File {
                prefix, payload, ..
            } => prefix.len() + payload.manifest.length as usize,
        }
    }
    fn fragment(&self, offset: usize, size: usize) -> Result<prost::bytes::Bytes, RaftError> {
        match self {
            Self::Memory(bytes) => Ok(bytes.slice(offset..offset + size)),
            Self::File { prefix, reader, .. } => {
                let mut output = vec![0; size];
                Self::read_file_fragment(prefix, reader, offset, &mut output)?;
                Ok(output.into())
            }
        }
    }
    fn read_file_fragment(
        prefix: &[u8],
        file: &File,
        offset: usize,
        output: &mut [u8],
    ) -> Result<(), RaftError> {
        let head = prefix.len().saturating_sub(offset).min(output.len());
        if head > 0 {
            output[..head].copy_from_slice(&prefix[offset..offset + head]);
        }
        if head < output.len() {
            let position = (offset + head - prefix.len()) as u64;
            #[cfg(unix)]
            std::os::unix::fs::FileExt::read_exact_at(file, &mut output[head..], position)
                .map_err(storage_error)?;
            #[cfg(not(unix))]
            {
                let mut file = file;
                file.seek(SeekFrom::Start(position))
                    .map_err(storage_error)?;
                file.read_exact(&mut output[head..])
                    .map_err(storage_error)?;
            }
        }
        Ok(())
    }

    fn encode_file_fragment(
        &self,
        part: &Fragment,
        group: u64,
        offset: usize,
        size: usize,
        reserve: usize,
    ) -> Result<Vec<u8>, RaftError> {
        let Self::File { prefix, reader, .. } = self else {
            unreachable!("expected file checkpoint source");
        };
        let version = if part.promotion_policy { 6 } else { 3 };
        let data_header_len = 1 + prost::encoding::encoded_len_varint(size as u64);
        let mut bytes = encode_envelope_prefix(
            version,
            group,
            part.encoded_len() + data_header_len + size,
            reserve,
        )?;
        let mut metadata = part.clone();
        metadata.file_backed = false;
        metadata.promotion_policy = false;
        metadata.encode(&mut bytes).map_err(invalid)?;
        prost::encoding::encode_key(8, prost::encoding::WireType::LengthDelimited, &mut bytes);
        prost::encoding::encode_varint(size as u64, &mut bytes);
        let start = bytes.len();
        bytes.resize(start + size, 0);
        Self::read_file_fragment(prefix, reader, offset, &mut bytes[start..])?;
        prost::encoding::bool::encode(10, &true, &mut bytes);
        if part.promotion_policy {
            prost::encoding::bool::encode(11, &true, &mut bytes);
        }
        Ok(bytes)
    }
}
struct Sending {
    identity: Fragment,
    bytes: Source,
    offset: usize,
    sent_until: usize,
    ticks: u8,
    idle: usize,
    ready: bool,
    locally_deferred: bool,
    probe_ready: bool,
}
impl Sending {
    fn file_send_limit(&self, pipeline: bool) -> usize {
        let window = if pipeline { 2 } else { 1 };
        (self.offset + window * SNAPSHOT_FRAGMENT_BYTES).min(self.bytes.len())
    }
}
struct Receiving {
    identity: Fragment,
    file: File,
    staged: Option<(tempfile::TempPath, Vec<u8>)>,
    length: u64,
    idle: usize,
}
impl Receiving {
    fn append(&mut self, bytes: &[u8]) -> std::io::Result<()> {
        let prefix_len = self.staged.as_ref().map_or(0, |(_, prefix)| prefix.len());
        let skip = (prefix_len as u64).saturating_sub(self.length) as usize;
        self.file.seek(SeekFrom::Start(
            self.length.saturating_sub(prefix_len as u64),
        ))?;
        self.file.write_all(&bytes[skip..])?;
        self.length += bytes.len() as u64;
        Ok(())
    }
    fn matches(
        &mut self,
        offset: u64,
        bytes: &[u8],
        scratch: &mut Vec<u8>,
    ) -> std::io::Result<bool> {
        let prefix = self
            .staged
            .as_ref()
            .map_or(&[][..], |(_, bytes)| bytes.as_slice());
        let prefix_len = prefix.len() as u64;
        let head = prefix_len.saturating_sub(offset).min(bytes.len() as u64) as usize;
        if head != 0 && bytes[..head] != prefix[offset as usize..offset as usize + head] {
            return Ok(false);
        }
        self.file
            .seek(SeekFrom::Start(offset.saturating_sub(prefix_len)))?;
        let bytes = &bytes[head..];
        scratch.resize(bytes.len(), 0);
        self.file.read_exact(scratch)?;
        Ok(scratch.as_slice() == bytes)
    }
    fn finish_file(
        mut self,
        directory: &Path,
    ) -> Result<(Message, Arc<checkpoint_file::Blob>), RaftError> {
        if let Some((path, prefix)) = self.staged.take() {
            let length = self.length - prefix.len() as u64;
            if self.length != self.identity.total
                || self.file.metadata().map_err(storage_error)?.len() != length
            {
                return Err(storage_error("file transfer length mismatch"));
            }
            let message = Self::decode_file_metadata(&prefix[..12], &prefix[12..])?;
            self.file.seek(SeekFrom::Start(0)).map_err(storage_error)?;
            let checksum = checkpoint_file::scan(&mut self.file, length, None)?;
            if checksum != self.identity.checksum {
                return Err(invalid("file checkpoint payload checksum mismatch"));
            }
            let temporary = tempfile::NamedTempFile::from_parts(self.file, path);
            let payload =
                checkpoint_file::Blob::publish_staged(directory, temporary, length, checksum)?;
            return Ok((message, payload));
        }
        if self.length != self.identity.total
            || self.file.metadata().map_err(storage_error)?.len() != self.length
        {
            return Err(storage_error("file transfer length mismatch"));
        }
        self.file.seek(SeekFrom::Start(0)).map_err(storage_error)?;
        let mut header = [0; 12];
        self.file.read_exact(&mut header).map_err(storage_error)?;
        let len = u32::from_be_bytes(header[..4].try_into().unwrap()) as usize;
        if len == 0 || len > 4096 || len as u64 + 12 > self.length {
            return Err(invalid("invalid file checkpoint envelope"));
        }
        let mut bytes = vec![0; len];
        self.file.read_exact(&mut bytes).map_err(storage_error)?;
        let message = Self::decode_file_metadata(&header, &bytes)?;
        let payload = checkpoint_file::Blob::capture(
            directory,
            &mut self.file,
            self.length - len as u64 - 12,
        )?;
        if payload.manifest.checksum != self.identity.checksum {
            return Err(invalid("file checkpoint payload checksum mismatch"));
        }
        Ok((message, payload))
    }
    fn decode_file_metadata(header: &[u8], bytes: &[u8]) -> Result<Message, RaftError> {
        if digest(bytes) != u64::from_be_bytes(header[4..].try_into().unwrap()) {
            return Err(invalid("file checkpoint envelope checksum mismatch"));
        }
        let message = Message::decode(bytes).map_err(invalid)?;
        if message.encode_to_vec() != bytes || !message.get_snapshot().data.is_empty() {
            return Err(invalid("invalid file checkpoint metadata encoding"));
        }
        Ok(message)
    }
    fn finish(mut self) -> Result<Vec<u8>, RaftError> {
        if self.length != self.identity.total
            || self.file.metadata().map_err(storage_error)?.len() != self.length
        {
            return Err(storage_error("checkpoint staging file length mismatch"));
        }
        self.file.seek(SeekFrom::Start(0)).map_err(storage_error)?;
        // The current protobuf decoder still needs one complete buffer. Retain
        // no growing payload buffer while fragments are arriving.
        let mut bytes = Vec::new();
        bytes
            .try_reserve_exact(self.length as usize)
            .map_err(storage_error)?;
        (&mut self.file)
            .take(self.length + 1)
            .read_to_end(&mut bytes)
            .map_err(storage_error)?;
        if bytes.len() as u64 != self.length {
            return Err(storage_error("checkpoint staging file changed during read"));
        }
        Ok(bytes)
    }
}
/// Incoming bytes are staged beside the WAL in an automatically removed file.
struct Finishing {
    identity: Fragment,
    worker: std::thread::JoinHandle<Result<(Message, Arc<checkpoint_file::Blob>), RaftError>>,
}
struct InlineCredit {
    identity: (u64, u64, u64, u64),
    reserved: u64,
}

/// Outgoing transfers have a configured bound; one incoming transfer is retained.
/// File completion runs on one owned worker while Raft continues processing.
pub(super) struct Stream {
    pub(super) witness_identity: Option<Arc<witness_identity::Identity>>,
    pub(super) permitted: Vec<u64>,
    spool_directory: PathBuf,
    pub(super) payload_directory: PathBuf,
    pub(super) received_payload: Option<Arc<checkpoint_file::Blob>>,
    sending: BTreeMap<u64, Sending>,
    pub(super) send_capacity: usize,
    pub(super) inactivity_tick: usize,
    pub(super) pipeline_file_fragments: bool,
    pub(super) frame_all_sends: bool,
    pub(super) packet_reserve: usize,
    last_data_to: u64,
    receiving: Option<Receiving>,
    finishing: Option<Finishing>,
    #[cfg(test)]
    finalization_gate: Option<std::sync::mpsc::Receiver<()>>,
    completed: Option<Fragment>,
    ack: Option<Fragment>,
    send_quota: Option<Arc<Mutex<crate::ByteQuotaLimiter>>>,
    receive_quota: Option<Arc<Mutex<crate::ByteQuotaLimiter>>>,
    inline_credit: Option<InlineCredit>,
}
#[cfg(test)]
impl Default for Stream {
    fn default() -> Self {
        Self::new(std::env::temp_dir())
    }
}
impl Stream {
    pub(super) fn new(spool_directory: PathBuf) -> Self {
        Self {
            permitted: Vec::new(),
            witness_identity: None,
            payload_directory: spool_directory.join("file-payloads"),
            received_payload: None,
            spool_directory,
            sending: BTreeMap::new(),
            send_capacity: 1,
            inactivity_tick: 100,
            pipeline_file_fragments: false,
            frame_all_sends: false,
            packet_reserve: 0,
            last_data_to: 0,
            receiving: None,
            finishing: None,
            #[cfg(test)]
            finalization_gate: None,
            completed: None,
            ack: None,
            send_quota: None,
            receive_quota: None,
            inline_credit: None,
        }
    }
    pub(super) fn set_limiters(
        &mut self,
        send: Option<Arc<Mutex<crate::ByteQuotaLimiter>>>,
        receive: Option<Arc<Mutex<crate::ByteQuotaLimiter>>>,
    ) -> Result<(), RaftError> {
        for quota in [&send, &receive].into_iter().flatten() {
            if quota.lock().map_err(storage_error)?.capacity_bytes()
                < SNAPSHOT_FRAGMENT_BYTES as u64
            {
                return Err(invalid("checkpoint quota capacity must be at least 1 MiB"));
            }
        }
        self.send_quota = send;
        self.receive_quota = receive;
        self.inline_credit = None;
        Ok(())
    }
    pub(super) fn send_limited(&self) -> bool {
        self.send_quota.is_some()
    }
    fn reserve(
        quota: &Option<Arc<Mutex<crate::ByteQuotaLimiter>>>,
        bytes: usize,
    ) -> Result<bool, RaftError> {
        match quota {
            Some(quota) => Ok(quota
                .lock()
                .map_err(storage_error)?
                .reserve_bytes(bytes as u64)
                .allowed),
            None => Ok(true),
        }
    }
    pub(super) fn admit_inline(&mut self, message: &Message) -> Result<bool, RaftError> {
        let Some(quota) = &self.receive_quota else {
            return Ok(true);
        };
        let total = message.encoded_len() as u64;
        let identity = (
            message.from,
            message.term,
            message.get_snapshot().get_metadata().index,
            total,
        );
        if !self
            .inline_credit
            .as_ref()
            .is_some_and(|credit| credit.identity == identity)
        {
            self.inline_credit = Some(InlineCredit {
                identity,
                reserved: 0,
            });
        }
        let credit = self.inline_credit.as_mut().unwrap();
        // A direct snapshot may exceed the bucket capacity. Retain only quota
        // credits across retries, never its payload or an application position.
        credit.reserved += quota
            .lock()
            .map_err(storage_error)?
            .reserve_limited_bytes(total - credit.reserved)
            .granted_bytes;
        if credit.reserved == total {
            self.inline_credit = None;
            Ok(true)
        } else {
            Ok(false)
        }
    }
    pub(super) fn receive_probe(&mut self, part: &Fragment) {
        let offset = if let Some(receiving) = self
            .receiving
            .as_mut()
            .filter(|receiving| receiving.identity.same_stream(part))
        {
            receiving.idle = 0;
            receiving.length
        } else if self.completed.as_ref().is_some_and(|s| s.same_stream(part)) {
            part.total
        } else if self
            .finishing
            .as_ref()
            .is_some_and(|s| s.identity.same_stream(part))
        {
            return;
        } else {
            0
        };
        self.ack = Some(part.acknowledgment(offset));
    }
    pub(super) fn finish_shutdown(&mut self) {
        if let Some(finishing) = self.finishing.take() {
            let _ = finishing.worker.join();
        }
    }
    pub(super) fn cancel_transfers(&mut self) {
        self.sending.clear();
        self.receiving = None;
        self.received_payload = None;
        self.completed = None;
        self.ack = None;
        self.inline_credit = None;
        if self
            .finishing
            .as_ref()
            .is_some_and(|f| f.worker.is_finished())
        {
            self.finish_shutdown();
        }
        // The owned finalization worker is joined by Drop while storage remains
        // exclusively locked. Its uncommitted result is never installed.
    }
    pub(super) fn finalizing(&self) -> bool {
        self.finishing.is_some()
    }
    pub(super) fn sending_to(&self, to: u64) -> bool {
        self.sending.contains_key(&to)
    }
    pub(super) fn acknowledges_active_transfer(&self, part: &Fragment) -> bool {
        part.ack
            && part.data.is_empty()
            && self.sending.get(&part.from).is_some_and(|sending| {
                sending.identity.acknowledgment(0).same_stream(part)
                    && part.offset <= sending.bytes.len() as u64
                    && (part.offset == sending.bytes.len() as u64
                        || part.offset.is_multiple_of(SNAPSHOT_FRAGMENT_BYTES as u64))
            })
    }
    pub(super) fn discard_obsolete_send(&mut self, term: u64, leader: bool) {
        self.sending
            .retain(|_, s| leader && s.identity.term == term);
    }
    pub(super) fn completed_send(&mut self, to: u64) {
        self.sending.remove(&to);
    }
    pub(super) fn retain_send_targets(&mut self, mut retain: impl FnMut(u64) -> bool) {
        self.sending.retain(|to, _| retain(*to));
    }
    pub(super) fn start(&mut self, message: Message) -> Result<bool, RaftError> {
        if let Some(sending) = self.sending.get(&message.to) {
            return Ok(sending.identity.term == message.term
                && sending.identity.index == message.get_snapshot().get_metadata().index);
        }
        if self.sending.len() >= self.send_capacity {
            return Ok(false);
        }
        let bytes = message.encode_to_vec();
        if bytes.len() > SNAPSHOT_ENCODED_LIMIT {
            return Err(invalid("encoded checkpoint exceeds transfer bound"));
        }
        self.sending.insert(
            message.to,
            Sending {
                identity: Fragment {
                    from: message.from,
                    to: message.to,
                    term: message.term,
                    index: message.get_snapshot().get_metadata().index,
                    total: bytes.len() as u64,
                    checksum: digest(&bytes),
                    offset: 0,
                    data: Default::default(),
                    ack: false,
                    file_backed: false,
                    promotion_policy: !message.context.is_empty(),
                },
                bytes: Source::Memory(bytes.into()),
                offset: 0,
                sent_until: 0,
                ticks: 0,
                idle: 0,
                ready: true,
                locally_deferred: false,
                probe_ready: true,
            },
        );
        Ok(true)
    }
    pub(super) fn start_file(
        &mut self,
        message: Message,
        payload: Arc<checkpoint_file::Blob>,
    ) -> Result<bool, RaftError> {
        if let Some(sending) = self.sending.get(&message.to) {
            return Ok(sending.identity.term == message.term
                && sending.identity.index == message.get_snapshot().get_metadata().index
                && sending.identity.file_backed);
        }
        if self.sending.len() >= self.send_capacity {
            return Ok(false);
        }
        if !message.get_snapshot().data.is_empty() {
            return Err(invalid("file transfer includes inline payload"));
        }
        let bytes = message.encode_to_vec();
        if bytes.len() > 4096 {
            return Err(invalid("file transfer metadata exceeds bound"));
        }
        let mut prefix = (bytes.len() as u32).to_be_bytes().to_vec();
        prefix.extend_from_slice(&digest(&bytes).to_be_bytes());
        prefix.extend(bytes);
        let source = Source::File {
            prefix,
            reader: payload.reader()?,
            payload: Arc::clone(&payload),
        };
        self.sending.insert(
            message.to,
            Sending {
                identity: Fragment {
                    from: message.from,
                    to: message.to,
                    term: message.term,
                    index: message.get_snapshot().get_metadata().index,
                    total: source.len() as u64,
                    checksum: payload.manifest.checksum,
                    offset: 0,
                    data: Default::default(),
                    ack: false,
                    file_backed: true,
                    promotion_policy: !message.context.is_empty(),
                },
                bytes: source,
                offset: 0,
                sent_until: 0,
                ticks: 0,
                idle: 0,
                ready: true,
                locally_deferred: false,
                probe_ready: true,
            },
        );
        Ok(true)
    }
    pub(super) fn tick(&mut self, term: u64, leader: bool) -> Vec<u64> {
        let mut expired = Vec::new();
        let retry_tick = (self.inactivity_tick / 2).clamp(1, 10) as u8;
        if self
            .inline_credit
            .as_ref()
            .is_some_and(|credit| credit.identity.1 < term)
        {
            self.inline_credit = None;
        }
        self.sending.retain(|to, sending| {
            sending.ticks += 1;
            if !sending.locally_deferred {
                sending.idle += 1;
            }
            if !leader || sending.identity.term != term {
                return false;
            } else if sending.idle >= self.inactivity_tick {
                expired.push(*to);
                return false;
            } else if sending.ticks >= retry_tick {
                sending.sent_until = sending.offset;
                sending.ready = true;
                sending.probe_ready = true;
                sending.ticks = 0;
            }
            true
        });
        if let Some(receiving) = &mut self.receiving {
            receiving.idle += 1;
            if receiving.identity.term < term || receiving.idle >= self.inactivity_tick {
                self.receiving = None;
            }
        }
        if self.completed.as_ref().is_some_and(|s| s.term < term) {
            self.completed = None;
        }
        if self.ack.as_ref().is_some_and(|s| s.term < term) {
            self.ack = None;
        }
        expired
    }
    pub(super) fn has_send_ready(&self) -> bool {
        self.sending
            .values()
            .any(|sending| sending.ready && !sending.locally_deferred)
    }

    pub(super) fn retry_failed_delivery(&mut self, target: u64) {
        if let Some(sending) = self
            .sending
            .get_mut(&target)
            .filter(|sending| !sending.ready)
        {
            // Keep the acknowledged prefix and the idle expiry. A local
            // delivery failure is not evidence of receiver progress.
            sending.sent_until = sending.offset;
            sending.ready = true;
            sending.probe_ready = true;
            sending.ticks = 0;
        }
    }

    pub(super) fn acknowledge(&mut self, part: &Fragment) -> bool {
        if !part.ack || !part.data.is_empty() {
            return false;
        }
        let Some(sending) = self.sending.get_mut(&part.from) else {
            return false;
        };
        if !sending.identity.acknowledgment(0).same_stream(part) {
            return false;
        }
        if part.offset == sending.bytes.len() as u64 {
            self.sending.remove(&part.from);
            return true;
        }
        if part.offset > sending.offset as u64
            && part.offset < sending.bytes.len() as u64
            && part.offset.is_multiple_of(SNAPSHOT_FRAGMENT_BYTES as u64)
        {
            // A retried sender can reuse an aligned prefix retained by the
            // receiver from an earlier attempt with this exact identity.
            sending.offset = part.offset as usize;
            sending.sent_until = sending.sent_until.max(sending.offset);
            sending.idle = 0;
            sending.ticks = 0;
            let pipeline = self.pipeline_file_fragments && self.send_quota.is_none();
            sending.ready = !sending.identity.file_backed
                || sending.sent_until < sending.file_send_limit(pipeline);
            sending.locally_deferred = false;
            sending.probe_ready = true;
        } else if part.offset == 0 && sending.offset != 0 {
            // The receiver restarted or discarded an expired partial transfer.
            sending.offset = 0;
            sending.sent_until = 0;
            sending.idle = 0;
            sending.ready = true;
            sending.ticks = 0;
            sending.locally_deferred = false;
            sending.probe_ready = true;
        } else if part.offset == sending.offset as u64 {
            // A valid receiver may still be waiting for its local write quota.
            // This is transport backpressure, not acknowledgment of new bytes.
            sending.idle = 0;
        }
        false
    }
    pub(super) fn receive(
        &mut self,
        part: Fragment,
        voters: &[u64],
    ) -> Result<Option<Message>, RaftError> {
        self.receive_with_scratch(part, voters, &mut Vec::new())
    }
    fn receive_with_scratch(
        &mut self,
        part: Fragment,
        voters: &[u64],
        scratch: &mut Vec<u8>,
    ) -> Result<Option<Message>, RaftError> {
        // Keep one finalization worker, even when another sender or term arrives.
        // No completion acknowledgment is sent until validation and sync finish.
        if self.finishing.is_some() {
            return Ok(None);
        }
        if self
            .completed
            .as_ref()
            .is_some_and(|s| s.same_stream(&part))
        {
            self.ack = Some(part.acknowledgment(part.total));
            return Ok(None);
        }
        let matches = self
            .receiving
            .as_ref()
            .is_some_and(|s| s.identity.same_stream(&part));
        if !matches {
            if self.receiving.as_ref().is_some_and(|s| {
                part.term < s.identity.term
                    || (part.term == s.identity.term
                        && (part.from != s.identity.from || part.index <= s.identity.index))
            }) {
                return Err(invalid("conflicting checkpoint transfer"));
            }
            if part.offset != 0 {
                self.ack = Some(part.acknowledgment(0));
                return Ok(None);
            }
        }
        let accepted = if matches {
            let receiving = self.receiving.as_mut().unwrap();
            receiving.idle = 0;
            receiving.length
        } else {
            0
        };
        if part.offset <= accepted && !Self::reserve(&self.receive_quota, part.data.len())? {
            self.ack = Some(part.acknowledgment(accepted));
            return Ok(None);
        }
        if !matches {
            // A partial file is expendable transport state, never a checkpoint
            // commit. Its lifetime ends on completion, expiry, error or drop.
            self.ack = None;
            self.receiving = None;
            let prefix = if part.file_backed && part.data.len() >= 12 {
                let length = u32::from_be_bytes(part.data[..4].try_into().unwrap()) as usize;
                (1..=4096)
                    .contains(&length)
                    .then(|| part.data.get(..12 + length))
                    .flatten()
            } else {
                None
            };
            let (file, staged) = if let Some(prefix) = prefix {
                std::fs::create_dir_all(&self.payload_directory).map_err(storage_error)?;
                let temporary = tempfile::Builder::new()
                    .prefix("blob-")
                    .tempfile_in(&self.payload_directory)
                    .map_err(storage_error)?;
                let (file, path) = temporary.into_parts();
                (file, Some((path, prefix.to_vec())))
            } else {
                (
                    tempfile::tempfile_in(&self.spool_directory).map_err(storage_error)?,
                    None,
                )
            };
            self.receiving = Some(Receiving {
                identity: part.identity(),
                file,
                staged,
                length: 0,
                idle: 0,
            });
        }
        self.ack = None;
        let receiving = self.receiving.as_mut().unwrap();
        receiving.idle = 0;
        let io_result = if part.offset == receiving.length {
            receiving.append(&part.data).map(|()| true)
        } else if part.offset < receiving.length {
            receiving.matches(part.offset, &part.data, scratch)
        } else {
            Ok(true)
        };
        match io_result {
            Ok(true) => {}
            Ok(false) => return Err(invalid("conflicting duplicate checkpoint fragment")),
            Err(error) => {
                self.receiving = None;
                return Err(storage_error(error));
            }
        }
        let accepted = self.receiving.as_ref().unwrap().length;
        if accepted != part.total {
            self.ack = Some(part.acknowledgment(accepted));
            return Ok(None);
        }
        let receiving = self.receiving.take().unwrap();
        let (message, payload) = if part.file_backed {
            let directory = self.payload_directory.clone();
            #[cfg(test)]
            let gate = self.finalization_gate.take();
            let worker = std::thread::Builder::new()
                .name("raft-checkpoint-receive".into())
                .spawn(move || {
                    #[cfg(test)]
                    if let Some(gate) = gate {
                        gate.recv().map_err(storage_error)?;
                    }
                    receiving.finish_file(&directory)
                })
                .map_err(storage_error)?;
            self.finishing = Some(Finishing {
                identity: part.identity(),
                worker,
            });
            return Ok(None);
        } else {
            let bytes = receiving.finish()?;
            if digest(&bytes) != part.checksum {
                return Err(invalid("checkpoint transfer checksum mismatch"));
            }
            let message = Message::decode(bytes.as_slice()).map_err(invalid)?;
            if message.encode_to_vec() != bytes {
                return Err(invalid("noncanonical checkpoint message"));
            }
            (message, None)
        };
        self.complete(part, message, payload, voters)
    }
    pub(super) fn poll_finished(
        &mut self,
        term: u64,
        voters: &[u64],
    ) -> Result<Option<Message>, RaftError> {
        if !self
            .finishing
            .as_ref()
            .is_some_and(|f| f.worker.is_finished())
        {
            return Ok(None);
        }
        let finishing = self.finishing.take().unwrap();
        let result = finishing
            .worker
            .join()
            .map_err(|_| storage_error("checkpoint receive worker panicked"))?;
        if finishing.identity.term < term {
            // Dropping a superseded result also removes its uncommitted payload.
            return Ok(None);
        }
        let (message, payload) = result?;
        self.complete(finishing.identity, message, Some(payload), voters)
    }
    fn complete(
        &mut self,
        part: Fragment,
        message: Message,
        payload: Option<Arc<checkpoint_file::Blob>>,
        voters: &[u64],
    ) -> Result<Option<Message>, RaftError> {
        if message.get_msg_type() != MessageType::MsgSnapshot
            || message.from != part.from
            || message.to != part.to
            || message.term != part.term
            || message.get_snapshot().get_metadata().index != part.index
            || message.get_snapshot().get_metadata().term > message.term
            || !message.entries.is_empty()
        {
            return Err(invalid("checkpoint transfer message mismatch"));
        }
        validate_snapshot_for(message.get_snapshot(), voters, &self.permitted)?;
        if part.promotion_policy != !message.context.is_empty() {
            return Err(invalid("checkpoint policy transport mismatch"));
        }
        membership_roles::decode(
            &message.context,
            message.get_snapshot().get_metadata().get_conf_state(),
            &self.permitted,
            &self.witness_identity,
        )?;
        self.received_payload = payload;
        self.completed = Some(part.identity());
        self.ack = Some(part.acknowledgment(part.total));
        Ok(Some(message))
    }
    pub(super) fn packets(&mut self, group: u64) -> Result<Vec<PeerPacket>, RaftError> {
        let packet_reserve = self.packet_reserve;
        let encode = |part: Fragment| {
            Ok::<_, RaftError>(PeerPacket {
                to: part.to,
                bytes: encode_envelope_reserved(
                    match (part.promotion_policy, part.file_backed) {
                        (false, false) => 2,
                        (false, true) => 3,
                        (true, false) => 5,
                        (true, true) => 6,
                    },
                    group,
                    &part,
                    packet_reserve,
                )?,
            })
        };
        let mut packets = Vec::new();
        if let Some(ack) = self.ack.take() {
            packets.push(encode(ack)?);
        }
        use std::ops::Bound::{Excluded, Included, Unbounded};

        // Rotate data priority even when a shared quota refills between polls.
        // Deferred recipients retain their own windows and control traffic.
        let last = self.last_data_to;
        let ranges = [(Excluded(last), Unbounded), (Unbounded, Included(last))];
        let mut data_sent = false;
        for range in ranges {
            for (&to, sending) in self.sending.range_mut(range) {
                if sending.ready {
                    let (start, limit) = if sending.identity.file_backed {
                        let pipeline = self.pipeline_file_fragments && self.send_quota.is_none();
                        (sending.sent_until, sending.file_send_limit(pipeline))
                    } else {
                        (
                            sending.offset,
                            (sending.offset + SNAPSHOT_FRAGMENT_BYTES).min(sending.bytes.len()),
                        )
                    };
                    if start >= limit {
                        sending.ready = false;
                        continue;
                    }
                    let size = SNAPSHOT_FRAGMENT_BYTES.min(limit - start);
                    if !data_sent && Self::reserve(&self.send_quota, size)? {
                        if sending.identity.file_backed {
                            for offset in (start..limit).step_by(SNAPSHOT_FRAGMENT_BYTES) {
                                let size = SNAPSHOT_FRAGMENT_BYTES.min(limit - offset);
                                let part = Fragment {
                                    offset: offset as u64,
                                    ..sending.identity.clone()
                                };
                                packets.push(PeerPacket {
                                    to,
                                    bytes: sending.bytes.encode_file_fragment(
                                        &part,
                                        group,
                                        offset,
                                        size,
                                        packet_reserve,
                                    )?,
                                });
                            }
                            sending.sent_until = limit;
                        } else {
                            packets.push(encode(Fragment {
                                offset: start as u64,
                                data: sending.bytes.fragment(start, size)?,
                                ..sending.identity.clone()
                            })?);
                        }
                        sending.ready = false;
                        sending.locally_deferred = false;
                        sending.probe_ready = false;
                        self.last_data_to = to;
                        data_sent = true;
                    } else {
                        sending.locally_deferred = true;
                        if sending.probe_ready {
                            packets.push(encode(Fragment {
                                offset: sending.offset as u64,
                                ack: true,
                                ..sending.identity.clone()
                            })?);
                            sending.probe_ready = false;
                        }
                    }
                }
            }
        }
        Ok(packets)
    }
}

impl Drop for Stream {
    fn drop(&mut self) {
        self.finish_shutdown();
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    fn message() -> Message {
        Message {
            from: 1,
            to: 2,
            term: 4,
            msg_type: MessageType::MsgSnapshot as i32,
            snapshot: Some(Snapshot {
                data: vec![13; 5 * 1024 * 1024],
                metadata: Some(SnapshotMetadata {
                    index: 9,
                    term: 3,
                    conf_state: Some(ConfState {
                        voters: vec![1, 2, 3],
                        ..Default::default()
                    }),
                }),
            }),
            ..Default::default()
        }
    }
    fn fragment(stream: &mut Stream) -> Fragment {
        let packets = stream.packets(1).unwrap();
        assert_eq!(packets.len(), 1);
        let packet = Packet::decode(packets[0].bytes.as_slice()).unwrap();
        assert_eq!(packet.version, 2);
        Fragment::decode(packet.message.as_ref()).unwrap()
    }
    fn quota(available: u64) -> Arc<Mutex<crate::ByteQuotaLimiter>> {
        Arc::new(Mutex::new(crate::ByteQuotaLimiter::with_available(
            SNAPSHOT_FRAGMENT_BYTES as u64,
            available,
        )))
    }

    #[test]
    fn canceled_file_finalization_remains_owned_and_never_publishes_completion() {
        let root = tempfile::tempdir().unwrap();
        let bytes = vec![19; 2 * SNAPSHOT_FRAGMENT_BYTES + 17];
        let payload = checkpoint_file::Blob::capture(
            &root.path().join("source"),
            &mut std::io::Cursor::new(&bytes),
            bytes.len() as u64,
        )
        .unwrap();
        let mut image = message();
        image.snapshot.as_mut().unwrap().data.clear();
        let mut sender = Stream::default();
        sender.start_file(image, payload).unwrap();
        let mut receiver = Stream::new(root.path().to_path_buf());
        let (release, gate) = std::sync::mpsc::channel();
        receiver.finalization_gate = Some(gate);
        loop {
            let packet = sender.packets(1).unwrap().pop().unwrap();
            let envelope = Packet::decode(packet.bytes.as_slice()).unwrap();
            let part = Fragment::decode(envelope.message).unwrap();
            let last = part.offset + part.data.len() as u64 == part.total;
            receiver.receive(part, &[1, 2, 3]).unwrap();
            if last {
                break;
            }
            let packet = receiver.packets(1).unwrap().pop().unwrap();
            let envelope = Packet::decode(packet.bytes.as_slice()).unwrap();
            sender.acknowledge(&Fragment::decode(envelope.message).unwrap());
        }
        assert!(receiver.finishing.is_some());
        receiver.cancel_transfers();
        assert!(receiver.finishing.is_some());
        assert!(receiver.packets(1).unwrap().is_empty());
        release.send(()).unwrap();
        receiver.finish_shutdown();
        assert!(receiver.finishing.is_none());
        assert!(receiver.received_payload.is_none());
        assert!(receiver.completed.is_none());
        assert!(receiver.packets(1).unwrap().is_empty());
        assert_eq!(
            std::fs::read_dir(&receiver.payload_directory)
                .unwrap()
                .count(),
            0
        );
    }
    fn fanout_message(to: u64) -> Message {
        let mut image = message();
        image.to = to;
        image
            .snapshot
            .as_mut()
            .unwrap()
            .data
            .resize(2 * SNAPSHOT_FRAGMENT_BYTES + 17, 13);
        image
            .snapshot
            .as_mut()
            .unwrap()
            .metadata
            .as_mut()
            .unwrap()
            .conf_state
            .as_mut()
            .unwrap()
            .voters = vec![1, 2, 3, 4, 5];
        image
    }

    #[test]
    fn checkpoint_inactivity_expires_each_silent_sender_at_its_own_boundary() {
        let mut sender = Stream::default();
        sender.inactivity_tick = 3;
        sender.send_capacity = 2;
        sender.start(fanout_message(2)).unwrap();
        sender.start(fanout_message(3)).unwrap();
        for _ in 0..2 {
            assert!(sender.tick(4, true).is_empty());
        }
        let ack = sender.sending[&2].identity.acknowledgment(0);
        assert!(!sender.acknowledge(&ack));
        assert_eq!(sender.tick(4, true), vec![3]);
        assert!(sender.sending_to(2));
        assert!(sender.tick(4, true).is_empty());
        assert_eq!(sender.tick(4, true), vec![2]);
        assert!(sender.sending.is_empty());
    }

    #[test]
    fn checkpoint_inactivity_supports_windows_above_a_byte_counter() {
        let mut sender = Stream::default();
        sender.inactivity_tick = 300;
        sender.start(message()).unwrap();
        for _ in 0..299 {
            assert!(sender.tick(4, true).is_empty());
            assert!(sender.sending_to(2));
        }
        assert_eq!(sender.tick(4, true), vec![2]);
        sender.start(message()).unwrap();
        assert!(sender.tick(5, false).is_empty());
        assert!(sender.sending.is_empty());
    }

    #[test]
    fn checkpoint_inactivity_discards_only_uncommitted_receive_staging() {
        let root = tempfile::tempdir().unwrap();
        let mut sender = Stream::default();
        let mut receiver = Stream::new(root.path().to_path_buf());
        receiver.inactivity_tick = 3;
        sender.start(message()).unwrap();
        let first = fragment(&mut sender);
        assert!(receiver
            .receive(first.clone(), &[1, 2, 3])
            .unwrap()
            .is_none());
        for _ in 0..2 {
            assert!(receiver.tick(4, false).is_empty());
            assert!(receiver.receiving.is_some());
        }
        receiver.receive_probe(&first);
        for _ in 0..2 {
            assert!(receiver.tick(4, false).is_empty());
            assert!(receiver.receiving.is_some());
        }
        assert!(receiver.tick(4, false).is_empty());
        assert!(receiver.receiving.is_none());
        assert!(receiver.completed.is_none());
        assert!(receiver.received_payload.is_none());
        assert!(receiver.receive(first, &[1, 2, 3]).unwrap().is_none());
        assert_eq!(
            receiver.receiving.as_ref().unwrap().length,
            SNAPSHOT_FRAGMENT_BYTES as u64
        );
    }

    #[test]
    fn checkpoint_inactivity_keeps_quota_pauses_alive_with_short_probe_windows() {
        let mut sender = Stream::default();
        let mut receiver = Stream::default();
        sender.inactivity_tick = 3;
        receiver.inactivity_tick = 3;
        let send = quota(SNAPSHOT_FRAGMENT_BYTES as u64);
        sender.set_limiters(Some(Arc::clone(&send)), None).unwrap();
        sender.start(message()).unwrap();
        receiver.receive(fragment(&mut sender), &[1, 2, 3]).unwrap();
        sender.acknowledge(&fragment(&mut receiver));
        let mut probes = 0;
        for _ in 0..30 {
            assert!(sender.tick(4, true).is_empty());
            assert!(receiver.tick(4, false).is_empty());
            for packet in sender.packets(1).unwrap() {
                let envelope = Packet::decode(packet.bytes.as_slice()).unwrap();
                let probe = Fragment::decode(envelope.message).unwrap();
                assert!(probe.ack && probe.data.is_empty());
                receiver.receive_probe(&probe);
                assert!(!sender.acknowledge(&fragment(&mut receiver)));
                probes += 1;
            }
        }
        assert!(probes >= 15);
        assert_eq!(sender.sending[&2].offset, SNAPSHOT_FRAGMENT_BYTES);
        assert_eq!(
            receiver.receiving.as_ref().unwrap().length,
            SNAPSHOT_FRAGMENT_BYTES as u64
        );
        send.lock()
            .unwrap()
            .refill_bytes(SNAPSHOT_FRAGMENT_BYTES as u64);
        receiver.receive(fragment(&mut sender), &[1, 2, 3]).unwrap();
        assert!(!sender.acknowledge(&fragment(&mut receiver)));
        assert_eq!(sender.sending[&2].offset, 2 * SNAPSHOT_FRAGMENT_BYTES);
    }

    #[test]
    fn concurrent_sends_bound_slots_packets_and_acknowledgment_windows() {
        let mut sender = Stream::new(std::env::temp_dir());
        sender.send_capacity = 3;
        for to in [2, 3, 4] {
            assert!(sender.start(fanout_message(to)).unwrap());
        }
        assert!(!sender.start(fanout_message(5)).unwrap());
        assert!(sender.start(fanout_message(2)).unwrap());
        assert_eq!(sender.sending.len(), 3);
        let mut data_to = Vec::new();
        for _ in 0..3 {
            let packets = sender.packets(17).unwrap();
            let mut data = 0;
            for packet in packets {
                let envelope = Packet::decode(packet.bytes.as_slice()).unwrap();
                let part = Fragment::decode(envelope.message).unwrap();
                if !part.ack {
                    assert_eq!(part.offset, 0);
                    assert_eq!(part.data.len(), SNAPSHOT_FRAGMENT_BYTES);
                    data_to.push(part.to);
                    data += 1;
                } else {
                    assert!(part.data.is_empty());
                }
            }
            assert_eq!(data, 1);
        }
        assert_eq!(data_to, vec![2, 3, 4]);
        assert!(sender.packets(17).unwrap().is_empty());
        let ack = sender.sending[&2]
            .identity
            .acknowledgment(SNAPSHOT_FRAGMENT_BYTES as u64);
        assert!(!sender.acknowledge(&ack));
        assert_eq!(sender.sending[&2].offset, SNAPSHOT_FRAGMENT_BYTES);
        assert_eq!(sender.sending[&3].offset, 0);
        assert_eq!(sender.sending[&4].offset, 0);
        let mut wrong = ack.clone();
        wrong.from = 3;
        assert!(!sender.acknowledge(&wrong));
        assert_eq!(sender.sending[&3].offset, 0);
        let complete = sender.sending[&2]
            .identity
            .acknowledgment(sender.sending[&2].identity.total);
        assert!(sender.acknowledge(&complete));
        assert!(sender.sending_to(3) && sender.sending_to(4));
        assert!(sender.start(fanout_message(5)).unwrap());
        sender.discard_obsolete_send(5, true);
        assert!(sender.sending.is_empty());
    }

    #[test]
    fn shared_send_quota_rotates_data_priority_across_active_recipients() {
        let shared = quota(SNAPSHOT_FRAGMENT_BYTES as u64);
        let mut sender = Stream::new(std::env::temp_dir());
        sender.send_capacity = 3;
        sender
            .set_limiters(Some(Arc::clone(&shared)), None)
            .unwrap();
        let mut receivers = BTreeMap::new();
        for to in [2, 3, 4] {
            sender.start(fanout_message(to)).unwrap();
            receivers.insert(to, Stream::default());
        }
        let mut order = Vec::new();
        for _ in 0..6 {
            shared
                .lock()
                .unwrap()
                .refill_bytes(SNAPSHOT_FRAGMENT_BYTES as u64);
            let mut data_bytes = 0;
            for packet in sender.packets(17).unwrap() {
                let envelope = Packet::decode(packet.bytes.as_slice()).unwrap();
                let part = Fragment::decode(envelope.message).unwrap();
                let receiver = receivers.get_mut(&part.to).unwrap();
                if part.ack {
                    receiver.receive_probe(&part);
                } else {
                    data_bytes += part.data.len();
                    order.push(part.to);
                    assert!(receiver.receive(part, &[1, 2, 3, 4, 5]).unwrap().is_none());
                }
                assert!(!sender.acknowledge(&fragment(receiver)));
            }
            assert_eq!(data_bytes, SNAPSHOT_FRAGMENT_BYTES);
            assert_eq!(shared.lock().unwrap().available_bytes(), 0);
        }
        assert_eq!(order, vec![2, 3, 4, 2, 3, 4]);
    }

    #[test]
    fn reported_delivery_failure_retries_the_current_fragment_before_the_next_tick() {
        let mut sender = Stream::default();
        let mut receiver = Stream::default();
        sender.start(message()).unwrap();
        receiver.receive(fragment(&mut sender), &[1, 2, 3]).unwrap();
        sender.acknowledge(&fragment(&mut receiver));

        let lost = fragment(&mut sender);
        assert_eq!(lost.offset, SNAPSHOT_FRAGMENT_BYTES as u64);
        assert!(!sender.has_send_ready());
        sender.retry_failed_delivery(3);
        assert!(!sender.has_send_ready());
        sender.retry_failed_delivery(2);
        assert!(sender.has_send_ready());
        let retry = fragment(&mut sender);
        assert_eq!(retry, lost);
        assert!(!sender.has_send_ready());

        sender.sending.get_mut(&2).unwrap().idle = 99;
        sender.retry_failed_delivery(2);
        sender.tick(4, true);
        assert!(
            sender.sending.is_empty(),
            "delivery failure must not refresh idle expiry"
        );
    }

    #[test]
    fn retried_senders_resume_from_a_retained_cumulative_prefix() {
        let image = message();
        let mut sender = Stream::default();
        let mut receiver = Stream::default();
        sender.start(image.clone()).unwrap();
        receiver.receive(fragment(&mut sender), &[1, 2, 3]).unwrap();
        sender.acknowledge(&fragment(&mut receiver));
        receiver.receive(fragment(&mut sender), &[1, 2, 3]).unwrap();
        let _lost_ack = fragment(&mut receiver);
        for _ in 0..100 {
            sender.tick(4, true);
            receiver.tick(4, false);
            for packet in sender.packets(1).unwrap() {
                let envelope = Packet::decode(packet.bytes.as_slice()).unwrap();
                receiver
                    .receive(Fragment::decode(envelope.message).unwrap(), &[1, 2, 3])
                    .unwrap();
                let _lost_ack = fragment(&mut receiver);
            }
        }
        assert!(sender.sending.is_empty());
        assert_eq!(
            receiver.receiving.as_ref().unwrap().length,
            2 * SNAPSHOT_FRAGMENT_BYTES as u64
        );
        sender.start(image.clone()).unwrap();
        receiver.receive(fragment(&mut sender), &[1, 2, 3]).unwrap();
        let prefix = fragment(&mut receiver);
        assert_eq!(prefix.offset, 2 * SNAPSHOT_FRAGMENT_BYTES as u64);
        let mut unaligned = prefix.clone();
        unaligned.offset += 1;
        assert!(!sender.acknowledge(&unaligned));
        assert_eq!(sender.sending[&2].offset, 0);
        assert!(!sender.acknowledge(&prefix));
        assert_eq!(sender.sending[&2].offset, 2 * SNAPSHOT_FRAGMENT_BYTES);
        let mut restored = None;
        for _ in 0..10 {
            let next = fragment(&mut sender);
            assert!(next.offset >= 2 * SNAPSHOT_FRAGMENT_BYTES as u64);
            restored = receiver.receive(next, &[1, 2, 3]).unwrap();
            if sender.acknowledge(&fragment(&mut receiver)) {
                break;
            }
        }
        assert!(sender.sending.is_empty());
        assert_eq!(restored.unwrap(), image);
    }
    #[test]
    fn checkpoint_quotas_are_shared_and_configuration_is_atomic() {
        let shared = quota(SNAPSHOT_FRAGMENT_BYTES as u64);
        let mut first = Stream::default();
        let mut second = Stream::default();
        first.set_limiters(Some(Arc::clone(&shared)), None).unwrap();
        second
            .set_limiters(Some(Arc::clone(&shared)), None)
            .unwrap();
        first.start(message()).unwrap();
        second.start(message()).unwrap();
        assert_eq!(fragment(&mut first).data.len(), SNAPSHOT_FRAGMENT_BYTES);
        let probe = fragment(&mut second);
        assert!(probe.ack && probe.data.is_empty());
        assert_eq!(shared.lock().unwrap().available_bytes(), 0);
        assert!(second.packets(1).unwrap().is_empty());
        let invalid = Arc::new(Mutex::new(crate::ByteQuotaLimiter::new(1024)));
        assert!(second.set_limiters(None, Some(invalid)).is_err());
        assert!(Arc::ptr_eq(second.send_quota.as_ref().unwrap(), &shared));
        assert!(second.receive_quota.is_none());
        shared
            .lock()
            .unwrap()
            .refill_bytes(SNAPSHOT_FRAGMENT_BYTES as u64);
        assert_eq!(fragment(&mut second).data.len(), SNAPSHOT_FRAGMENT_BYTES);
        assert_eq!(shared.lock().unwrap().available_bytes(), 0);
        second.set_limiters(None, None).unwrap();
        assert!(!second.send_limited());
    }

    #[test]
    fn denied_receive_quota_precedes_spool_creation_and_duplicate_io() {
        let root = tempfile::tempdir().unwrap();
        let mut sender = Stream::default();
        sender.start(message()).unwrap();
        let original = fragment(&mut sender);
        let shared = quota(0);
        let mut receiver = Stream::new(root.path().join("missing"));
        receiver
            .set_limiters(None, Some(Arc::clone(&shared)))
            .unwrap();
        receiver.receive(original.clone(), &[1, 2, 3]).unwrap();
        assert!(receiver.receiving.is_none());
        assert_eq!(fragment(&mut receiver).offset, 0);
        receiver.spool_directory = root.path().to_path_buf();
        shared
            .lock()
            .unwrap()
            .refill_bytes(SNAPSHOT_FRAGMENT_BYTES as u64);
        receiver.receive(original.clone(), &[1, 2, 3]).unwrap();
        assert_eq!(
            receiver.receiving.as_ref().unwrap().length,
            SNAPSHOT_FRAGMENT_BYTES as u64
        );
        let mut conflicting = original;
        conflicting.corrupt_byte(17);
        receiver.receive(conflicting.clone(), &[1, 2, 3]).unwrap();
        assert_eq!(
            fragment(&mut receiver).offset,
            SNAPSHOT_FRAGMENT_BYTES as u64
        );
        shared
            .lock()
            .unwrap()
            .refill_bytes(SNAPSHOT_FRAGMENT_BYTES as u64);
        assert!(receiver.receive(conflicting, &[1, 2, 3]).is_err());
        assert_eq!(
            receiver.receiving.as_ref().unwrap().length,
            SNAPSHOT_FRAGMENT_BYTES as u64
        );
    }

    #[test]
    fn inline_snapshot_credits_are_bounded_and_reset_by_identity_or_policy_changes() {
        let shared = quota(SNAPSHOT_FRAGMENT_BYTES as u64);
        let mut receiver = Stream::default();
        receiver
            .set_limiters(None, Some(Arc::clone(&shared)))
            .unwrap();
        let mut image = message();
        image
            .snapshot
            .as_mut()
            .unwrap()
            .data
            .resize(2 * SNAPSHOT_FRAGMENT_BYTES + 17, 13);
        assert!(!receiver.admit_inline(&image).unwrap());
        assert_eq!(
            receiver.inline_credit.as_ref().unwrap().reserved,
            SNAPSHOT_FRAGMENT_BYTES as u64
        );
        image
            .snapshot
            .as_mut()
            .unwrap()
            .metadata
            .as_mut()
            .unwrap()
            .index += 1;
        assert!(!receiver.admit_inline(&image).unwrap());
        assert_eq!(receiver.inline_credit.as_ref().unwrap().reserved, 0);
        for _ in 0..2 {
            shared
                .lock()
                .unwrap()
                .refill_bytes(SNAPSHOT_FRAGMENT_BYTES as u64);
            assert!(!receiver.admit_inline(&image).unwrap());
        }
        shared
            .lock()
            .unwrap()
            .refill_bytes(SNAPSHOT_FRAGMENT_BYTES as u64);
        assert!(receiver.admit_inline(&image).unwrap());
        assert!(receiver.inline_credit.is_none());
        assert!(!receiver.admit_inline(&image).unwrap());
        receiver.tick(5, false);
        assert!(receiver.inline_credit.is_none());
        receiver.admit_inline(&image).unwrap();
        receiver.set_limiters(None, None).unwrap();
        assert!(receiver.inline_credit.is_none());
        assert!(receiver.admit_inline(&image).unwrap());
    }

    #[test]
    fn exhausted_send_quota_does_not_read_file_payloads() {
        let root = tempfile::tempdir().unwrap();
        let bytes = vec![31; 2 * SNAPSHOT_FRAGMENT_BYTES];
        let payload = checkpoint_file::Blob::capture(
            root.path(),
            &mut std::io::Cursor::new(&bytes),
            bytes.len() as u64,
        )
        .unwrap();
        let path = root.path().join(&payload.manifest.name);
        let mut image = message();
        image.snapshot.as_mut().unwrap().data.clear();
        let shared = quota(0);
        let mut sender = Stream::default();
        sender
            .set_limiters(Some(Arc::clone(&shared)), None)
            .unwrap();
        sender.start_file(image, payload).unwrap();
        OpenOptions::new()
            .write(true)
            .open(path)
            .unwrap()
            .set_len(0)
            .unwrap();
        let packets = sender.packets(1).unwrap();
        assert_eq!(packets.len(), 1);
        assert!(packets[0].bytes.len() < 256);
        shared
            .lock()
            .unwrap()
            .refill_bytes(SNAPSHOT_FRAGMENT_BYTES as u64);
        assert!(sender.packets(1).is_err());
    }

    #[test]
    fn quota_pauses_keep_partial_transfers_alive_without_advancing_unwritten_bytes() {
        let mut image = message();
        image
            .snapshot
            .as_mut()
            .unwrap()
            .data
            .resize(2 * SNAPSHOT_FRAGMENT_BYTES + 17, 13);
        let send = quota(SNAPSHOT_FRAGMENT_BYTES as u64);
        let receive = quota(SNAPSHOT_FRAGMENT_BYTES as u64);
        let mut sender = Stream::default();
        let mut receiver = Stream::default();
        sender.set_limiters(Some(Arc::clone(&send)), None).unwrap();
        receiver
            .set_limiters(None, Some(Arc::clone(&receive)))
            .unwrap();
        sender.start(image.clone()).unwrap();
        assert!(receiver
            .receive(fragment(&mut sender), &[1, 2, 3])
            .unwrap()
            .is_none());
        assert!(!sender.acknowledge(&fragment(&mut receiver)));
        let mut probes = 0;
        for _ in 0..250 {
            sender.tick(4, true);
            receiver.tick(4, false);
            for packet in sender.packets(1).unwrap() {
                let envelope = Packet::decode(packet.bytes.as_slice()).unwrap();
                let part = Fragment::decode(envelope.message).unwrap();
                assert!(part.ack && part.data.is_empty());
                probes += 1;
                receiver.receive_probe(&part);
                assert!(!sender.acknowledge(&fragment(&mut receiver)));
            }
        }
        assert!((20..=26).contains(&probes));
        assert_eq!(
            sender.sending.get(&2).unwrap().offset,
            SNAPSHOT_FRAGMENT_BYTES
        );
        assert_eq!(
            receiver.receiving.as_ref().unwrap().length,
            SNAPSHOT_FRAGMENT_BYTES as u64
        );
        send.lock()
            .unwrap()
            .refill_bytes(SNAPSHOT_FRAGMENT_BYTES as u64);
        let denied = fragment(&mut sender);
        receiver.receive(denied, &[1, 2, 3]).unwrap();
        assert!(!sender.acknowledge(&fragment(&mut receiver)));
        assert_eq!(
            sender.sending.get(&2).unwrap().offset,
            SNAPSHOT_FRAGMENT_BYTES
        );
        for _ in 0..2 {
            send.lock()
                .unwrap()
                .refill_bytes(SNAPSHOT_FRAGMENT_BYTES as u64);
            receive
                .lock()
                .unwrap()
                .refill_bytes(SNAPSHOT_FRAGMENT_BYTES as u64);
            for _ in 0..10 {
                sender.tick(4, true);
            }
            let result = receiver.receive(fragment(&mut sender), &[1, 2, 3]).unwrap();
            let complete = sender.acknowledge(&fragment(&mut receiver));
            if let Some(restored) = result {
                assert_eq!(restored, image);
                assert!(complete);
            } else {
                assert!(!complete);
            }
        }
        assert!(sender.sending.is_empty());
        assert!(receiver.receiving.is_none());
    }

    #[test]
    fn quota_waits_do_not_survive_obsolete_leadership() {
        for (term, leader) in [(5, true), (4, false)] {
            let shared = quota(0);
            let mut sender = Stream::default();
            sender.set_limiters(Some(shared), None).unwrap();
            sender.start(message()).unwrap();
            assert!(fragment(&mut sender).ack);
            sender.discard_obsolete_send(term, leader);
            assert!(sender.packets(1).unwrap().is_empty());
            assert!(sender.sending.is_empty());
        }
    }
    #[test]
    fn fragment_metadata_and_direct_envelopes_preserve_wire_bytes() {
        for file_backed in [false, true] {
            for group in [0, 17, u64::MAX] {
                for length in [0, 1, 127, 128, SNAPSHOT_FRAGMENT_BYTES] {
                    let part = Fragment {
                        from: 1,
                        to: 2,
                        term: 4,
                        index: 9,
                        total: 2 * SNAPSHOT_FRAGMENT_BYTES as u64,
                        checksum: u64::MAX,
                        offset: SNAPSHOT_FRAGMENT_BYTES as u64,
                        data: vec![13; length].into(),
                        ack: false,
                        file_backed,
                        promotion_policy: false,
                    };
                    let mut expected_identity = part.clone();
                    expected_identity.data.clear();
                    expected_identity.offset = 0;
                    assert_eq!(part.identity(), expected_identity);
                    let mut expected_ack = expected_identity;
                    expected_ack.from = part.to;
                    expected_ack.to = part.from;
                    expected_ack.offset = part.total;
                    expected_ack.ack = true;
                    assert_eq!(part.acknowledgment(part.total), expected_ack);
                    for payload in [part, expected_ack] {
                        let encoded = payload.encode_to_vec();
                        assert!(payload.matches_canonical_encoding(&encoded));
                        let mut noncanonical = encoded;
                        noncanonical.extend_from_slice(&[0x48, 0]);
                        assert!(!payload.matches_canonical_encoding(&noncanonical));
                        let version = if file_backed { 3 } else { 2 };
                        let expected = Packet {
                            version,
                            group,
                            message: payload.encode_to_vec().into(),
                        }
                        .encode_to_vec();
                        assert_eq!(encode_envelope(version, group, &payload).unwrap(), expected);
                    }
                }
            }
        }
    }

    #[test]
    fn promotion_policies_survive_fragmented_journal_assembly() {
        let snapshot = Snapshot {
            data: vec![17; SNAPSHOT_FRAGMENT_BYTES + 64],
            metadata: Some(SnapshotMetadata {
                index: 9,
                term: 4,
                conf_state: Some(ConfState {
                    voters: vec![1, 2, 3],
                    learners: vec![4],
                    ..Default::default()
                }),
            }),
        };
        let encoded: prost::bytes::Bytes = snapshot.encode_to_vec().into();
        let options = PeerOptions {
            group_id: 71,
            node_id: 1,
            voters: vec![1, 2, 3],
            wal_path: PathBuf::from("unused.wal"),
        };
        let policy = membership::encode_promotions(&BTreeSet::from([4]));
        let mut records = Vec::new();
        for start in (0..encoded.len()).step_by(SNAPSHOT_FRAGMENT_BYTES) {
            let mut record = batch(&options, None, &[]);
            record.version = 3;
            record.snapshot =
                encoded.slice(start..(start + SNAPSHOT_FRAGMENT_BYTES).min(encoded.len()));
            record.snapshot_offset = start as u64;
            record.snapshot_total = encoded.len() as u64;
            record.snapshot_digest = digest(&encoded);
            record.promotion_policy = policy.clone();
            if start == 0 {
                record.hard_state = HardState {
                    term: 4,
                    vote: 1,
                    commit: 9,
                }
                .encode_to_vec();
            }
            records.push(record);
        }
        assert_eq!(records.len(), 2);
        let mut assembly = WalAssembly::new(encoded.len() as u64 + 4096);
        let mut scratch = Vec::new();
        assert!(assembly
            .accept(records[0].clone(), 0, &mut scratch)
            .unwrap()
            .is_none());
        let recovered = assembly
            .accept(records[1].clone(), 1, &mut scratch)
            .unwrap()
            .unwrap();
        assert_eq!(recovered.record.promotion_policy, policy);
        assert_eq!(recovered.snapshot.as_deref(), Some(&snapshot));
        assembly.finish().unwrap();
        let mut assembly = WalAssembly::new(encoded.len() as u64 + 4096);
        assembly
            .accept(records[0].clone(), 0, &mut scratch)
            .unwrap();
        records[1].promotion_policy.clear();
        assert!(assembly
            .accept(records[1].clone(), 1, &mut scratch)
            .is_err());
    }

    #[test]
    fn promotion_checkpoint_acknowledgments_keep_their_transport_format() {
        for file_backed in [false, true] {
            let part = Fragment {
                from: 1,
                to: 2,
                term: 4,
                index: 9,
                total: 128,
                checksum: 17,
                ack: true,
                file_backed,
                promotion_policy: true,
                ..Default::default()
            };
            let mut other = part.clone();
            other.promotion_policy = false;
            assert!(!part.same_stream(&other));
            assert!(part.acknowledgment(128).promotion_policy);
            let mut stream = Stream::default();
            stream.ack = Some(part.clone());
            let packets = stream.packets(71).unwrap();
            assert_eq!(packets.len(), 1);
            let (version, group, message) = decode_canonical_packet(&packets[0].bytes).unwrap();
            assert_eq!(group, 71);
            assert_eq!(version, if file_backed { 6 } else { 5 });
            assert_eq!(Fragment::decode(message).unwrap(), part);
        }
    }

    #[test]
    fn fragment_validation_rejects_invalid_routes_extents_and_stale_terms() {
        let mut sender = Stream::default();
        sender.start(message()).unwrap();
        let valid = fragment(&mut sender);
        let options = PeerOptions {
            group_id: 1,
            node_id: 2,
            voters: vec![1, 2, 3],
            wal_path: PathBuf::new(),
        };
        valid.validate(&options, 4).unwrap();
        for change in 0..9 {
            let mut bad = valid.clone();
            match change {
                0 => bad.to = 3,
                1 => bad.from = 5,
                2 => bad.term = 3,
                3 => bad.term = u64::MAX,
                4 => bad.total = SNAPSHOT_ENCODED_LIMIT as u64 + 1,
                5 => bad.offset = 1,
                6 => {
                    bad.data.truncate(bad.data.len() - 1);
                }
                7 => bad.index = 0,
                8 => bad.ack = true,
                _ => unreachable!(),
            }
            assert!(bad.validate(&options, 4).is_err(), "case {change}");
        }
    }
    #[test]
    fn reordered_duplicate_corrupt_and_conflicting_fragments_never_restore_partial_state() {
        let mut sender = Stream::default();
        sender.start(message()).unwrap();
        let first = fragment(&mut sender);
        let mut receiver = Stream::default();
        assert!(receiver
            .receive(first.clone(), &[1, 2, 3])
            .unwrap()
            .is_none());
        let mut later = first.clone();
        later.offset = 2 * SNAPSHOT_FRAGMENT_BYTES as u64;
        assert!(receiver.receive(later, &[1, 2, 3]).unwrap().is_none());
        assert_eq!(
            receiver.receiving.as_ref().unwrap().length,
            SNAPSHOT_FRAGMENT_BYTES as u64
        );
        let mut corrupt = first.clone();
        corrupt.corrupt_byte(0);
        assert!(receiver.receive(corrupt, &[1, 2, 3]).is_err());
        let mut conflicting = first.clone();
        conflicting.from = 3;
        assert!(receiver.receive(conflicting, &[1, 2, 3]).is_err());
        let mut offset = SNAPSHOT_FRAGMENT_BYTES;
        while offset < sender.sending.get(&2).unwrap().bytes.len() {
            let sending = sender.sending.get(&2).unwrap();
            let end = (offset + SNAPSHOT_FRAGMENT_BYTES).min(sending.bytes.len());
            let mut part = Fragment {
                offset: offset as u64,
                data: sending.bytes.fragment(offset, end - offset).unwrap(),
                ..first.identity()
            };
            let last = end == sending.bytes.len();
            if last {
                part.corrupt_byte(0);
            }
            let result = receiver.receive(part, &[1, 2, 3]);
            if last {
                assert!(result.is_err());
            } else {
                assert!(result.unwrap().is_none());
            }
            offset = end;
        }
        assert!(receiver.receiving.is_none());
        assert!(receiver.completed.is_none());
    }
    #[test]
    fn transfer_slots_expire_and_leadership_changes_discard_old_work() {
        let mut stream = Stream::default();
        stream.start(message()).unwrap();
        let first = fragment(&mut stream);
        let mut other = message();
        other.to = 3;
        assert!(!stream.start(other.clone()).unwrap());
        for _ in 0..10 {
            stream.tick(4, true);
        }
        assert_eq!(fragment(&mut stream), first);
        for _ in 0..90 {
            stream.tick(4, true);
        }
        assert!(!stream.sending_to(2));
        assert!(stream.start(other).unwrap());
        stream.tick(5, false);
        assert!(stream.sending.is_empty());
        stream.receive(first, &[1, 2, 3]).unwrap();
        assert!(stream.receiving.is_some());
        stream.tick(5, false);
        assert!(stream.receiving.is_none());
        assert!(stream.packets(1).unwrap().is_empty());
    }
    #[test]
    fn wal_stream_rejects_reordered_repeated_or_mixed_records() {
        let options = PeerOptions {
            group_id: 1,
            node_id: 2,
            voters: vec![1, 2, 3],
            wal_path: PathBuf::new(),
        };
        let mut first = batch(
            &options,
            Some(&HardState {
                term: 4,
                commit: 9,
                ..Default::default()
            }),
            &[],
        );
        first.version = 3;
        first.snapshot = vec![1; 16].into();
        first.snapshot_total = 32;
        first.snapshot_digest = 42;
        let mut short_wal = WalAssembly::new(31);
        let mut validation = Vec::new();
        assert!(short_wal.accept(first.clone(), 0, &mut validation).is_err());
        assert!(short_wal.pending.is_none());
        for kind in 0..5 {
            let mut assembly = WalAssembly::new(32);
            validation.clear();
            assert!(assembly
                .accept(first.clone(), 0, &mut validation)
                .unwrap()
                .is_none());
            let mut next = first.clone();
            next.hard_state.clear();
            next.snapshot_offset = 16;
            match kind {
                0 => next.snapshot_offset = 0,
                1 => next.snapshot_total = 33,
                2 => next.version = 2,
                3 => next.hard_state = vec![1],
                4 => {}
                _ => unreachable!(),
            }
            assert!(
                assembly.accept(next, 100, &mut validation).is_err(),
                "case {kind}"
            );
        }
    }
    #[test]
    fn wal_assembly_moves_inline_snapshot_storage_when_unique() {
        let options = PeerOptions {
            group_id: 1,
            node_id: 2,
            voters: vec![1, 2, 3],
            wal_path: PathBuf::new(),
        };
        let snapshot = Snapshot {
            data: vec![42; 4096],
            metadata: Some(SnapshotMetadata {
                index: 9,
                term: 4,
                conf_state: Some(ConfState {
                    voters: vec![1, 2, 3],
                    ..Default::default()
                }),
            }),
        };
        let mut record = batch(
            &options,
            Some(&HardState {
                term: 4,
                commit: 9,
                ..Default::default()
            }),
            &[],
        );
        record.version = 2;
        record.snapshot = snapshot.encode_to_vec().into();
        let allocation = record.snapshot.as_ptr();
        let mut validation = Vec::new();
        let recovered = WalAssembly::new(0)
            .accept(record, 0, &mut validation)
            .unwrap()
            .unwrap();
        assert!(recovered.record.snapshot.is_empty());
        let recovered = recovered.snapshot.unwrap();
        assert_eq!(recovered.as_ref(), &snapshot);
        assert_eq!(recovered.data.as_ptr(), allocation);

        let mut shared_record = batch(&options, None, &[]);
        shared_record.version = 2;
        shared_record.snapshot = snapshot.encode_to_vec().into();
        let shared = shared_record.snapshot.clone();
        let recovered = WalAssembly::new(0)
            .accept(shared_record, 0, &mut validation)
            .unwrap()
            .unwrap();
        assert!(recovered.snapshot.is_none());
        assert_eq!(recovered.record.snapshot.as_ptr(), shared.as_ptr());
    }
    #[test]
    fn wal_assembly_reuses_one_exact_buffer_and_moves_the_completed_snapshot() {
        let options = PeerOptions {
            group_id: 1,
            node_id: 2,
            voters: vec![1, 2, 3],
            wal_path: PathBuf::new(),
        };
        let snapshot = Snapshot {
            data: (0..48).collect(),
            metadata: Some(SnapshotMetadata {
                index: 9,
                term: 4,
                conf_state: Some(ConfState {
                    voters: vec![1, 2, 3],
                    ..Default::default()
                }),
            }),
        };
        let bytes = snapshot.encode_to_vec();
        let mut assembly = WalAssembly::new(bytes.len() as u64);
        let mut validation = Vec::new();
        let mut allocation = None;
        for (number, chunk) in bytes.chunks(16).enumerate() {
            let mut record = batch(
                &options,
                (number == 0).then_some(&HardState {
                    term: 4,
                    commit: 9,
                    ..Default::default()
                }),
                &[],
            );
            record.version = 3;
            record.snapshot = chunk.to_vec().into();
            record.snapshot_offset = (number * 16) as u64;
            record.snapshot_total = bytes.len() as u64;
            record.snapshot_digest = digest(&bytes);
            let result = assembly
                .accept(record, number as u64 * 100, &mut validation)
                .unwrap();
            if number + 1 < bytes.len().div_ceil(16) {
                let pending = assembly.pending.as_ref().unwrap();
                let allocation = *allocation.get_or_insert(pending.snapshot.as_ptr());
                assert_eq!(pending.snapshot.as_ptr(), allocation);
                assert_eq!(pending.snapshot.capacity(), bytes.len());
                assert_eq!(pending.snapshot.len(), (number + 1) * 16);
                assert!(result.is_none());
            } else {
                let recovered = result.unwrap();
                assert_eq!(recovered.record.version, 2);
                assert!(recovered.record.snapshot.is_empty());
                assert_eq!(recovered.snapshot.unwrap().as_ref(), &snapshot);
                assert!(assembly.pending.is_none());
            }
        }
    }
    #[test]
    fn incoming_checkpoint_spools_only_received_bytes_and_expiry_removes_them() {
        let directory = tempfile::tempdir().unwrap();
        let mut receiver = Stream::new(directory.path().to_path_buf());
        let mut part = Fragment {
            from: 1,
            to: 2,
            term: 4,
            index: 9,
            total: 64 * SNAPSHOT_FRAGMENT_BYTES as u64,
            checksum: 42,
            offset: 0,
            data: vec![13; SNAPSHOT_FRAGMENT_BYTES].into(),
            ack: false,
            file_backed: false,
            promotion_policy: false,
        };
        for number in 0..16 {
            part.offset = number * SNAPSHOT_FRAGMENT_BYTES as u64;
            assert!(receiver
                .receive(part.clone(), &[1, 2, 3])
                .unwrap()
                .is_none());
            let receiving = receiver.receiving.as_ref().unwrap();
            let received = (number + 1) * SNAPSHOT_FRAGMENT_BYTES as u64;
            assert_eq!(receiving.length, received);
            assert_eq!(receiving.file.metadata().unwrap().len(), received);
            assert!(receiving.identity.data.is_empty());
            assert_eq!(fragment(&mut receiver).offset, received);
        }
        for _ in 0..100 {
            receiver.tick(4, false);
        }
        assert!(receiver.receiving.is_none());
        assert_eq!(std::fs::read_dir(directory.path()).unwrap().count(), 0);
        // An expired receiver asks the sender to restart from zero; it cannot
        // advertise the discarded partial bytes as a completed checkpoint.
        assert!(receiver.receive(part, &[1, 2, 3]).unwrap().is_none());
        assert_eq!(fragment(&mut receiver).offset, 0);
        assert!(receiver.receiving.is_none());
    }

    #[test]
    fn duplicate_comparison_reuses_validation_storage_and_checks_all_bytes() {
        for file_backed in [false, true] {
            let directory = tempfile::tempdir().unwrap();
            let mut sender = Stream::default();
            sender.start(message()).unwrap();
            let mut first = fragment(&mut sender);
            first.file_backed = file_backed;
            let mut second = first.clone();
            second.offset = SNAPSHOT_FRAGMENT_BYTES as u64;
            second.data = vec![29; second.data.len()].into();
            let mut receiver = Stream::new(directory.path().to_path_buf());
            let mut scratch = second.encode_to_vec();
            let allocation = scratch.as_ptr();
            let capacity = scratch.capacity();
            for part in [&first, &second] {
                receiver
                    .receive_with_scratch(part.clone(), &[1, 2, 3], &mut scratch)
                    .unwrap();
            }
            for _ in 0..16 {
                for part in [&first, &second] {
                    scratch.clear();
                    part.encode(&mut scratch).unwrap();
                    assert!(receiver
                        .receive_with_scratch(part.clone(), &[1, 2, 3], &mut scratch,)
                        .unwrap()
                        .is_none());
                    assert_eq!(scratch, part.data);
                    assert_eq!(scratch.as_ptr(), allocation);
                    assert_eq!(scratch.capacity(), capacity);
                    assert_eq!(
                        receiver.ack.as_ref().unwrap().offset,
                        2 * SNAPSHOT_FRAGMENT_BYTES as u64
                    );
                }
            }
            let mut conflicting = second.clone();
            conflicting.corrupt_byte(conflicting.data.len() - 1);
            assert!(receiver
                .receive_with_scratch(conflicting, &[1, 2, 3], &mut scratch)
                .is_err());
            assert!(receiver.ack.is_none());
            assert_eq!(
                receiver.receiving.as_ref().unwrap().length,
                2 * SNAPSHOT_FRAGMENT_BYTES as u64
            );
            receiver
                .receiving
                .as_mut()
                .unwrap()
                .file
                .set_len(SNAPSHOT_FRAGMENT_BYTES as u64)
                .unwrap();
            assert!(receiver
                .receive_with_scratch(second, &[1, 2, 3], &mut scratch)
                .is_err());
            assert!(receiver.receiving.is_none());
            assert!(receiver.ack.is_none());
        }
    }

    #[test]
    fn staging_io_errors_discard_partial_state_without_acknowledging_it() {
        let directory = tempfile::tempdir().unwrap();
        let mut sender = Stream::default();
        sender.start(message()).unwrap();
        let first = fragment(&mut sender);
        let mut unavailable = Stream::new(directory.path().join("missing"));
        assert!(unavailable.receive(first.clone(), &[1, 2, 3]).is_err());
        assert!(unavailable.packets(1).unwrap().is_empty());
        assert!(unavailable.receiving.is_none());

        let mut receiver = Stream::new(directory.path().to_path_buf());
        receiver.receive(first.clone(), &[1, 2, 3]).unwrap();
        receiver
            .receiving
            .as_mut()
            .unwrap()
            .file
            .set_len(0)
            .unwrap();
        // A duplicate must be checked against the actual staged bytes. Failure
        // to read them also clears the acknowledgment queued by the first part.
        assert!(receiver.receive(first.clone(), &[1, 2, 3]).is_err());
        assert!(receiver.receiving.is_none());
        assert!(receiver.completed.is_none());
        assert!(receiver.packets(1).unwrap().is_empty());
        assert_eq!(std::fs::read_dir(directory.path()).unwrap().count(), 0);
        let mut receiver = Stream::new(directory.path().to_path_buf());
        receiver.receive(first.clone(), &[1, 2, 3]).unwrap();
        let mut read_only = tempfile::NamedTempFile::new_in(directory.path()).unwrap();
        read_only.as_file_mut().write_all(&first.data).unwrap();
        receiver.receiving.as_mut().unwrap().file = File::open(read_only.path()).unwrap();
        let mut next = first;
        next.offset = SNAPSHOT_FRAGMENT_BYTES as u64;
        assert!(receiver.receive(next, &[1, 2, 3]).is_err());
        assert!(receiver.receiving.is_none());
        assert!(receiver.completed.is_none());
        assert!(receiver.packets(1).unwrap().is_empty());
        drop(read_only);
        assert_eq!(std::fs::read_dir(directory.path()).unwrap().count(), 0);
    }

    #[test]
    fn damaged_staging_file_never_becomes_a_completed_checkpoint() {
        let directory = tempfile::tempdir().unwrap();
        let mut sender = Stream::default();
        sender.start(message()).unwrap();
        let first = fragment(&mut sender);
        let mut receiver = Stream::new(directory.path().to_path_buf());
        receiver.receive(first.clone(), &[1, 2, 3]).unwrap();
        let file = &mut receiver.receiving.as_mut().unwrap().file;
        file.seek(SeekFrom::Start(0)).unwrap();
        file.write_all(&[0xff]).unwrap();
        let sending = sender.sending.get(&2).unwrap();
        let mut offset = SNAPSHOT_FRAGMENT_BYTES;
        while offset < sending.bytes.len() {
            let end = (offset + SNAPSHOT_FRAGMENT_BYTES).min(sending.bytes.len());
            let part = Fragment {
                offset: offset as u64,
                data: sending.bytes.fragment(offset, end - offset).unwrap(),
                ..first.identity()
            };
            let result = receiver.receive(part, &[1, 2, 3]);
            if end == sending.bytes.len() {
                assert!(result.is_err());
            } else {
                assert!(result.unwrap().is_none());
            }
            offset = end;
        }
        assert!(receiver.receiving.is_none());
        assert!(receiver.completed.is_none());
        assert!(receiver.packets(1).unwrap().is_empty());
        assert_eq!(std::fs::read_dir(directory.path()).unwrap().count(), 0);
    }
}

#[cfg(test)]
mod file_tests {
    use super::*;
    #[test]
    fn stalled_file_finalization_keeps_raft_responsive_and_discards_old_terms() {
        for (superseded, corrupt, shutdown) in [
            (false, false, false),
            (true, false, false),
            (false, true, false),
            (false, false, true),
        ] {
            let directory = tempfile::tempdir().unwrap();
            let options = PeerOptions {
                group_id: 1,
                node_id: 2,
                voters: vec![1, 2, 3],
                wal_path: directory.path().join("peer.wal"),
            };
            let mut peer = DurablePeer::open(options.clone()).unwrap();
            let mut source = std::io::repeat(17).take(2 * 1024 * 1024);
            let blob =
                checkpoint_file::Blob::capture(directory.path(), &mut source, 2 * 1024 * 1024)
                    .unwrap();
            if corrupt {
                std::fs::OpenOptions::new()
                    .write(true)
                    .open(directory.path().join(&blob.manifest.name))
                    .unwrap()
                    .write_all(&[99])
                    .unwrap();
            }
            let mut sender = Stream::new(directory.path().to_path_buf());
            sender
                .start_file(
                    Message {
                        from: 1,
                        to: 2,
                        term: 4,
                        msg_type: MessageType::MsgSnapshot as i32,
                        snapshot: Some(Snapshot {
                            metadata: Some(SnapshotMetadata {
                                index: 9,
                                term: 3,
                                conf_state: Some(ConfState {
                                    voters: vec![1, 2, 3],
                                    ..Default::default()
                                }),
                            }),
                            ..Default::default()
                        }),
                        ..Default::default()
                    },
                    blob,
                )
                .unwrap();
            let (release, gate) = std::sync::mpsc::channel();
            peer.stream.finalization_gate = Some(gate);
            let mut final_packet = Vec::new();
            while peer.stream.finishing.is_none() {
                let packets = sender.packets(1).unwrap();
                assert_eq!(packets.len(), 1);
                final_packet = packets[0].bytes.clone();
                peer.step(&final_packet).unwrap();
                for packet in peer.stream.packets(1).unwrap() {
                    let packet = Packet::decode(packet.bytes.as_slice()).unwrap();
                    let ack = Fragment::decode(packet.message.as_ref()).unwrap();
                    assert!(ack.offset < ack.total);
                    sender.acknowledge(&ack);
                }
            }
            // The worker cannot complete until release is sent. Raft must still
            // answer heartbeats, without restoring or acknowledging the image.
            for _ in 0..30 {
                peer.tick().unwrap();
                let heartbeat = Message {
                    from: 1,
                    to: 2,
                    term: if superseded { 5 } else { 4 },
                    msg_type: MessageType::MsgHeartbeat as i32,
                    ..Default::default()
                };
                peer.step(
                    &Packet {
                        version: 1,
                        group: 1,
                        message: heartbeat.encode_to_vec().into(),
                    }
                    .encode_to_vec(),
                )
                .unwrap();
                if !superseded {
                    peer.step(&final_packet).unwrap();
                }
                let output = peer
                    .process_ready_with_snapshot_reader(
                        |_, _| Ok(()),
                        |_, _, _| panic!("unfinished image restored"),
                    )
                    .unwrap();
                assert!(output.iter().any(|packet| {
                    let packet = Packet::decode(packet.bytes.as_slice()).unwrap();
                    packet.version == 1
                        && Message::decode(packet.message.as_ref())
                            .unwrap()
                            .get_msg_type()
                            == MessageType::MsgHeartbeatResponse
                }));
                assert!(output
                    .iter()
                    .all(|packet| Packet::decode(packet.bytes.as_slice()).unwrap().version == 1));
                assert_eq!(peer.applied_index(), 0);
                assert!(!peer.is_leader());
            }
            if shutdown {
                let (started, dropping) = std::sync::mpsc::channel();
                let worker = std::thread::spawn(move || {
                    started.send(()).unwrap();
                    drop(peer);
                });
                dropping.recv().unwrap();
                assert!(DurablePeer::open(options.clone()).is_err());
                release.send(()).unwrap();
                worker.join().unwrap();
                assert!(DurablePeer::open(options).is_ok());
                continue;
            }
            release.send(()).unwrap();
            let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
            let mut restored = false;
            let mut completed = false;
            while peer.stream.finishing.is_some() {
                assert!(std::time::Instant::now() < deadline);
                for packet in peer
                    .process_ready_with_snapshot_reader(
                        |_, _| Ok(()),
                        |id, reader, length| {
                            assert!(!superseded && !corrupt);
                            assert_eq!(id.index, 9);
                            assert_eq!(length, 2 * 1024 * 1024);
                            let mut bytes = Vec::new();
                            reader.read_to_end(&mut bytes).unwrap();
                            assert!(bytes.iter().all(|&byte| byte == 17));
                            restored = true;
                            Ok(())
                        },
                    )
                    .unwrap()
                {
                    let packet = Packet::decode(packet.bytes.as_slice()).unwrap();
                    if packet.version == 3 {
                        let ack = Fragment::decode(packet.message.as_ref()).unwrap();
                        completed |= ack.ack && ack.offset == ack.total;
                    }
                }
                std::thread::yield_now();
            }
            assert_eq!(restored, !superseded && !corrupt);
            assert_eq!(completed, !superseded && !corrupt);
            assert_eq!(
                peer.applied_index(),
                if superseded || corrupt { 0 } else { 9 }
            );
            assert!(peer.healthy().is_ok());
            if superseded || corrupt {
                assert_eq!(
                    std::fs::read_dir(&peer.stream.payload_directory)
                        .unwrap()
                        .count(),
                    0
                );
            }
        }
    }

    #[test]
    fn memory_fragments_share_retained_bytes_across_retries() {
        let dir = tempfile::tempdir().unwrap();
        let message = Message {
            from: 1,
            to: 2,
            term: 4,
            msg_type: MessageType::MsgSnapshot as i32,
            snapshot: Some(Snapshot {
                data: (0..2 * SNAPSHOT_FRAGMENT_BYTES + 17)
                    .map(|index| (index % 251) as u8)
                    .collect(),
                ..Default::default()
            }),
            ..Default::default()
        };
        let expected = message.encode_to_vec();
        let mut sender = Stream::new(dir.path().to_path_buf());
        sender.start(message).unwrap();
        let source = &sender.sending.get(&2).unwrap().bytes;
        let Source::Memory(bytes) = source else {
            panic!("expected memory source")
        };
        for offset in [
            0,
            SNAPSHOT_FRAGMENT_BYTES,
            0,
            expected.len() - 17,
            SNAPSHOT_FRAGMENT_BYTES,
        ] {
            let size = SNAPSHOT_FRAGMENT_BYTES.min(expected.len() - offset);
            let part = source.fragment(offset, size).unwrap();
            assert_eq!(part.as_ptr(), bytes[offset..].as_ptr());
            assert_eq!(&part[..], &expected[offset..offset + size]);
        }
        let retained = source.fragment(expected.len() - 17, 17).unwrap();
        sender.completed_send(2);
        assert_eq!(&retained[..], &expected[expected.len() - 17..]);
    }

    #[test]
    #[cfg(unix)]
    fn file_fragments_reuse_the_open_handle_across_retries() {
        let dir = tempfile::tempdir().unwrap();
        let data: Vec<u8> = (0..2 * SNAPSHOT_FRAGMENT_BYTES + 17)
            .map(|index| (index % 251) as u8)
            .collect();
        let blob =
            checkpoint_file::Blob::capture(dir.path(), &mut data.as_slice(), data.len() as u64)
                .unwrap();
        let original = dir.path().join(&blob.manifest.name);
        let moved = dir.path().join("moved-payload");
        let metadata = Message {
            from: 1,
            to: 2,
            term: 4,
            msg_type: MessageType::MsgSnapshot as i32,
            snapshot: Some(Snapshot {
                metadata: Some(SnapshotMetadata {
                    index: 9,
                    term: 3,
                    ..Default::default()
                }),
                ..Default::default()
            }),
            ..Default::default()
        };
        let mut sender = Stream::new(dir.path().to_path_buf());
        sender.pipeline_file_fragments = true;
        sender.start_file(metadata, Arc::clone(&blob)).unwrap();
        drop(blob);
        // Removing the pathname proves subsequent reads use the retained handle.
        std::fs::rename(&original, &moved).unwrap();
        let source = &sender.sending.get(&2).unwrap().bytes;
        let Source::File { prefix, .. } = source else {
            panic!("expected file source")
        };
        let mut expected = prefix.clone();
        expected.extend_from_slice(&data);
        for offset in [
            0,
            SNAPSHOT_FRAGMENT_BYTES,
            0,
            2 * SNAPSHOT_FRAGMENT_BYTES,
            SNAPSHOT_FRAGMENT_BYTES,
            prefix.len() - 1,
            prefix.len(),
        ] {
            let size = SNAPSHOT_FRAGMENT_BYTES.min(expected.len() - offset);
            let data = source.fragment(offset, size).unwrap();
            assert_eq!(data, expected[offset..offset + size]);
            for promotion_policy in [false, true] {
                let part = Fragment {
                    offset: offset as u64,
                    promotion_policy,
                    ..sender.sending[&2].identity.clone()
                };
                let direct = source
                    .encode_file_fragment(&part, 17, offset, size, 32)
                    .unwrap();
                let version = if promotion_policy { 6 } else { 3 };
                let encoded = encode_envelope_reserved(
                    version,
                    17,
                    &Fragment {
                        data: data.clone(),
                        ..part
                    },
                    32,
                )
                .unwrap();
                assert_eq!(direct, encoded);
                assert!(direct.capacity() >= direct.len() + 32);
            }
        }
        let packets = sender.packets(17).unwrap();
        let offsets = |packets: Vec<PeerPacket>| {
            packets
                .into_iter()
                .map(|packet| {
                    let envelope = Packet::decode(packet.bytes.as_slice()).unwrap();
                    Fragment::decode(envelope.message).unwrap().offset
                })
                .collect::<Vec<_>>()
        };
        assert_eq!(offsets(packets), vec![0, SNAPSHOT_FRAGMENT_BYTES as u64]);

        let first_ack = sender.sending[&2]
            .identity
            .acknowledgment(SNAPSHOT_FRAGMENT_BYTES as u64);
        assert!(!sender.acknowledge(&first_ack));
        assert_eq!(
            offsets(sender.packets(17).unwrap()),
            vec![2 * SNAPSHOT_FRAGMENT_BYTES as u64]
        );
        assert!(sender.packets(17).unwrap().is_empty());
        sender.retry_failed_delivery(2);
        assert_eq!(
            offsets(sender.packets(17).unwrap()),
            vec![
                SNAPSHOT_FRAGMENT_BYTES as u64,
                2 * SNAPSHOT_FRAGMENT_BYTES as u64
            ]
        );
        std::fs::rename(&moved, &original).unwrap();
        sender.completed_send(2);
        assert!(!original.exists());
    }

    #[test]
    fn file_transfer_checks_payload_corruption_and_retains_active_send_files() {
        let dir = tempfile::tempdir().unwrap();
        let mut source = std::io::repeat(17).take(5 * 1024 * 1024);
        let blob =
            checkpoint_file::Blob::capture(dir.path(), &mut source, 5 * 1024 * 1024).unwrap();
        let name = blob.manifest.name.clone();
        let message = Message {
            from: 1,
            to: 2,
            term: 4,
            msg_type: MessageType::MsgSnapshot as i32,
            snapshot: Some(Snapshot {
                data: Vec::new(),
                metadata: Some(SnapshotMetadata {
                    index: 9,
                    term: 3,
                    conf_state: Some(ConfState {
                        voters: vec![1, 2, 3],
                        ..Default::default()
                    }),
                }),
            }),
            ..Default::default()
        };
        let mut sender = Stream::new(dir.path().to_path_buf());
        sender.start_file(message, Arc::clone(&blob)).unwrap();
        blob.retire();
        drop(blob);
        assert!(dir.path().join(&name).exists());
        let mut receiver = Stream::new(dir.path().to_path_buf());
        let mut rejected = false;
        for _ in 0..20 {
            let packets = sender.packets(1).unwrap();
            assert_eq!(packets.len(), 1);
            let packet = Packet::decode(packets[0].bytes.as_slice()).unwrap();
            assert_eq!(packet.version, 3);
            let mut part = Fragment::decode(packet.message.as_ref()).unwrap();
            if part.offset > 0 {
                part.corrupt_byte(0);
            }
            let offset = part.offset;
            let mut result = receiver.receive(part, &[1, 2, 3]);
            if offset == 0 {
                let receiving = receiver.receiving.as_ref().unwrap();
                let (_, prefix) = receiving.staged.as_ref().unwrap();
                assert_eq!(
                    receiving.file.metadata().unwrap().len(),
                    receiving.length - prefix.len() as u64
                );
            }
            if receiver.finishing.is_some() {
                let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
                while receiver.finishing.is_some() {
                    assert!(std::time::Instant::now() < deadline);
                    result = receiver.poll_finished(4, &[1, 2, 3]);
                    std::thread::yield_now();
                }
            }
            match result {
                Err(_) => {
                    rejected = true;
                    break;
                }
                Ok(None) => {}
                Ok(Some(_)) => panic!("corrupt file checkpoint accepted"),
            }
            for ack in receiver.packets(1).unwrap() {
                let packet = Packet::decode(ack.bytes.as_slice()).unwrap();
                let ack = Fragment::decode(packet.message.as_ref()).unwrap();
                sender.acknowledge(&ack);
            }
        }
        assert!(rejected);
        assert!(receiver.received_payload.is_none());
        assert!(receiver.packets(1).unwrap().is_empty());
        drop(sender);
        assert!(!dir.path().join(name).exists());
        assert_eq!(
            std::fs::read_dir(&receiver.payload_directory)
                .unwrap()
                .count(),
            0
        );
    }
}
