// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

use super::{DurablePeer, PeerPacket};
use crate::{
    Driver, DriverGroupKey, DriverMailHandler, DriverOptions, DriverTickReceiver, DriverWorkerPool,
    MailPriority, RaftError,
};
use std::{
    cell::Cell,
    collections::BTreeMap,
    panic::{catch_unwind, AssertUnwindSafe},
    sync::{
        atomic::{AtomicBool, Ordering},
        mpsc, Arc, Mutex, Weak,
    },
    thread,
    time::Duration,
};

/// Runs one application's Ready work, including any restore or asynchronous
/// application completions. Return only packets produced by this peer.
pub type PeerReadyHandler =
    Box<dyn FnMut(&mut DurablePeer) -> Result<Vec<PeerPacket>, RaftError> + Send>;

/// Enqueues outbound packets without waiting for remote responses. An error
/// reports the destinations unreachable; it never manufactures an acknowledgement.
pub type PeerPacketDispatch =
    Arc<dyn Fn(DriverGroupKey, Vec<PeerPacket>) -> Result<(), RaftError> + Send + Sync>;

thread_local! {
    static ON_WORKER: Cell<bool> = const { Cell::new(false) };
}

fn control_allowed() -> Result<(), RaftError> {
    if ON_WORKER.with(Cell::get) {
        Err(RaftError::InvalidRequest(
            "blocking peer host operation inside a worker callback".into(),
        ))
    } else {
        Ok(())
    }
}

fn closed() -> RaftError {
    RaftError::InvalidRequest("peer host registration is closed".into())
}

/// Completion of a host command, not proof that a proposal committed. Use the
/// peer's proposal/read/campaign receipts for consensus completion. Dropping a
/// request does not cancel an admitted command.
pub struct PeerHostRequest<R> {
    result: mpsc::Receiver<Result<R, RaftError>>,
}

impl<R> PeerHostRequest<R> {
    /// Wait outside worker callbacks. Removal wakes queued callers with an error.
    pub fn wait(self) -> Result<R, RaftError> {
        control_allowed()?;
        self.result.recv().map_err(|_| closed())?
    }

    /// Bound local waiting without canceling an already admitted command.
    pub fn wait_timeout(self, timeout: Duration) -> Result<R, RaftError> {
        control_allowed()?;
        self.result
            .recv_timeout(timeout)
            .map_err(|error| match error {
                mpsc::RecvTimeoutError::Disconnected => closed(),
                mpsc::RecvTimeoutError::Timeout => {
                    RaftError::InvalidRequest("peer host response wait elapsed".into())
                }
            })?
    }
}

type Command = Box<dyn FnOnce(&mut DurablePeer) + Send>;

struct Work {
    generation: u64,
    bytes: usize,
    command: Option<Command>,
}

struct Core {
    peer: DurablePeer,
    ready: PeerReadyHandler,
    started: bool,
}

struct Group {
    key: DriverGroupKey,
    generation: u64,
    pool: Weak<DriverWorkerPool<Work>>,
    dispatch: PeerPacketDispatch,
    active: AtomicBool,
    tick_pending: AtomicBool,
    failure: Mutex<Option<RaftError>>,
    /// Set only by a failure, not by removal or host shutdown.
    faulted: Mutex<Option<RaftError>>,
    core: Mutex<Option<Core>>,
}

impl Group {
    fn reason(&self) -> RaftError {
        self.failure.lock().unwrap().clone().unwrap_or_else(closed)
    }

    fn close_admission(&self, reason: RaftError) {
        self.failure.lock().unwrap().get_or_insert(reason);
        self.active.store(false, Ordering::Release);
    }

    fn post(&self, work: Work) -> Result<(), RaftError> {
        if !self.active.load(Ordering::Acquire) {
            return Err(self.reason());
        }
        self.pool
            .upgrade()
            .ok_or_else(closed)?
            .send(self.key, MailPriority::Normal, work)
    }

    fn wake(&self) -> Result<(), RaftError> {
        self.post(Work {
            generation: self.generation,
            bytes: 1,
            command: None,
        })
    }

    fn fail(&self, core: &mut Core, error: RaftError) {
        self.faulted
            .lock()
            .unwrap()
            .get_or_insert_with(|| error.clone());
        self.close_admission(error);
        core.peer.stop();
    }
}

struct WorkerFlag;

impl Drop for WorkerFlag {
    fn drop(&mut self) {
        ON_WORKER.with(|flag| flag.set(false));
    }
}

impl DriverMailHandler<Work> for Group {
    fn handle_mail(&self, mails: Vec<Work>) {
        ON_WORKER.with(|flag| flag.set(true));
        let _flag = WorkerFlag;
        if !self.active.load(Ordering::Acquire) {
            return;
        }
        let mut slot = self.core.lock().unwrap();
        let Some(core) = slot.as_mut() else { return };
        let result = catch_unwind(AssertUnwindSafe(|| {
            let mut packets = Vec::new();
            let applied = core.peer.applied_index();
            // Recovery precedes the first command, even when both were drained together.
            let started = core.started;
            if !started {
                packets.extend((core.ready)(&mut core.peer)?);
                core.started = true;
            }
            let tick = self.tick_pending.swap(false, Ordering::AcqRel);
            if tick && !core.peer.stopped && core.peer.drain_through.is_none() {
                core.peer.tick()?;
            }
            let mut commands = false;
            for mail in mails {
                if mail.generation != self.generation || !self.active.load(Ordering::Acquire) {
                    continue;
                }
                if let Some(command) = mail.command {
                    commands = true;
                    command(&mut core.peer);
                }
            }
            if (started || tick || commands) && !core.peer.stopped {
                packets.extend((core.ready)(&mut core.peer)?);
            }
            let more = core.peer.applied_index() > applied && core.peer.has_ready();
            Ok::<_, RaftError>((packets, more))
        }));
        let (packets, more) = match result {
            Ok(Ok(output)) => output,
            Ok(Err(error)) => {
                self.fail(core, error);
                return;
            }
            Err(_) => {
                self.fail(
                    core,
                    RaftError::Storage("peer host callback panicked".into()),
                );
                return;
            }
        };
        drop(slot);
        if more {
            let _ = self.wake();
        }
        if packets.is_empty() || !self.active.load(Ordering::Acquire) {
            return;
        }
        let targets: Vec<_> = packets.iter().map(|packet| packet.to).collect();
        match catch_unwind(AssertUnwindSafe(|| (self.dispatch)(self.key, packets))) {
            Ok(Ok(())) => {}
            Ok(Err(_)) => {
                if let Some(core) = self.core.lock().unwrap().as_mut() {
                    for target in targets {
                        let _ = core.peer.report_unreachable(target);
                    }
                }
            }
            Err(_) => {
                if let Some(core) = self.core.lock().unwrap().as_mut() {
                    self.fail(
                        core,
                        RaftError::Transport("peer packet dispatch panicked".into()),
                    );
                }
            }
        }
    }
}

impl DriverTickReceiver for Group {
    fn fire_tick(&self) {
        self.tick_pending.store(true, Ordering::Release);
        // A full queue already has work that will consume the pending tick.
        let _ = self.wake();
    }
}

/// A cloneable admission handle. Commands run serially on the registration's
/// assigned worker, including commands submitted by transport callbacks.
#[derive(Clone)]
pub struct PeerHostHandle {
    group: Arc<Group>,
}

impl PeerHostHandle {
    pub fn key(&self) -> DriverGroupKey {
        self.group.key
    }

    /// The error that fenced this registration, or `None` if it is healthy or was only
    /// removed. An idle group is otherwise silent about a failed callback, so poll this
    /// to find replicas that need replacing.
    pub fn failure(&self) -> Option<RaftError> {
        self.group.faulted.lock().unwrap().clone()
    }

    /// Queue one bounded command. `bytes` charges the worker's batch budget;
    /// queue depth bounds command count, not memory retained by host closures.
    /// Refusal occurs before the command runs. A successful enqueue is not a
    /// consensus acknowledgement. Do not wait for the reply inside callbacks.
    pub fn submit<R: Send + 'static>(
        &self,
        bytes: usize,
        command: impl FnOnce(&mut DurablePeer) -> Result<R, RaftError> + Send + 'static,
    ) -> Result<PeerHostRequest<R>, RaftError> {
        let (reply, result) = mpsc::channel();
        self.group.post(Work {
            generation: self.group.generation,
            bytes: bytes.max(1),
            command: Some(Box::new(move |peer| {
                let _ = reply.send(command(peer));
            })),
        })?;
        Ok(PeerHostRequest { result })
    }

    /// Request another Ready pass, for example after host-owned async I/O ends.
    /// Application retries also receive a pass on each scheduled tick.
    pub fn wake(&self) -> Result<(), RaftError> {
        self.group.wake()
    }
}

/// One ticker and a fixed worker pool serving independently durable peers.
/// The host owns no network connections and creates no worker per group.
/// Callbacks must return promptly or delegate their I/O; one slow callback
/// delays other registrations assigned to the same worker, not the ticker.
pub struct PeerHost {
    clock: Option<Driver>,
    pool: Option<Arc<DriverWorkerPool<Work>>>,
    groups: BTreeMap<DriverGroupKey, Arc<Group>>,
    generation: u64,
}

impl PeerHost {
    pub fn start(options: DriverOptions) -> Result<Self, RaftError> {
        if options.max_queue_depth == 0
            || options.max_messages_each_poll == 0
            || options.driver_batch_bytes == 0
        {
            return Err(RaftError::InvalidRequest(
                "peer host budgets must be positive".into(),
            ));
        }
        let clock = Driver::start(options)?;
        let pool =
            DriverWorkerPool::start_with_mail_size(options, Arc::new(|work: &Work| work.bytes))?;
        Ok(Self {
            clock: Some(clock),
            pool: Some(Arc::new(pool)),
            groups: BTreeMap::new(),
            generation: 0,
        })
    }

    /// Transfer a peer and its application handler into the host. Recovery is
    /// serviced before the first queued command. The callback may use either
    /// synchronous or host-owned asynchronous Ready APIs, with their original
    /// application, snapshot, and durability contracts.
    pub fn register(
        &mut self,
        peer: DurablePeer,
        ready: PeerReadyHandler,
        dispatch: PeerPacketDispatch,
    ) -> Result<PeerHostHandle, RaftError> {
        control_allowed()?;
        let key = DriverGroupKey::new(peer.options.group_id, peer.options.node_id);
        if self.groups.contains_key(&key) {
            return Err(RaftError::InvalidRequest(
                "peer host already has this registration".into(),
            ));
        }
        let clock = self.clock.as_ref().ok_or_else(closed)?;
        let pool = self.pool.as_ref().ok_or_else(closed)?;
        self.generation = self.generation.checked_add(1).ok_or_else(closed)?;
        let group = Arc::new(Group {
            key,
            generation: self.generation,
            pool: Arc::downgrade(pool),
            dispatch,
            active: AtomicBool::new(true),
            tick_pending: AtomicBool::new(false),
            failure: Mutex::new(None),
            faulted: Mutex::new(None),
            core: Mutex::new(Some(Core {
                peer,
                ready,
                started: false,
            })),
        });
        pool.register_group(key, Arc::clone(&group) as Arc<dyn DriverMailHandler<Work>>)?;
        if let Err(error) =
            clock.register_group(key, Arc::clone(&group) as Arc<dyn DriverTickReceiver>)
        {
            pool.cancel_group(key);
            return Err(error);
        }
        // A timer may already have filled a depth-one queue with the first wake.
        let _ = group.wake();
        self.groups.insert(key, Arc::clone(&group));
        Ok(PeerHostHandle { group })
    }

    /// Close admission, quiesce tick and worker callbacks, cancel queued work,
    /// and release the peer's storage even while stale handles remain alive.
    /// For graceful application draining, first begin and poll peer shutdown
    /// through submitted commands, then remove the registration.
    pub fn remove(&mut self, key: DriverGroupKey) -> Result<(), RaftError> {
        control_allowed()?;
        let group = self
            .groups
            .remove(&key)
            .ok_or(RaftError::NodeNotFound(key.node_id))?;
        group.close_admission(closed());
        self.clock.as_ref().unwrap().cancel_group(key);
        self.pool.as_ref().unwrap().cancel_group(key);
        if let Some(mut core) = group.core.lock().unwrap().take() {
            core.peer.stop();
        }
        Ok(())
    }

    /// Stop all registrations immediately and join the host threads. Idempotent.
    pub fn stop(&mut self) -> Result<(), RaftError> {
        control_allowed()?;
        self.close();
        Ok(())
    }

    fn close(&mut self) {
        for group in self.groups.values() {
            group.close_admission(closed());
        }
        if let Some(mut clock) = self.clock.take() {
            clock.stop();
        }
        if let Some(mut pool) = self.pool.take() {
            for (key, group) in std::mem::take(&mut self.groups) {
                pool.cancel_group(key);
                if let Some(mut core) = group.core.lock().unwrap().take() {
                    core.peer.stop();
                }
            }
            // Admission is closed, so only submissions already inside send can
            // still own a temporary pool reference. No callback remains active.
            loop {
                match Arc::try_unwrap(pool) {
                    Ok(mut pool) => {
                        pool.stop();
                        break;
                    }
                    Err(shared) => {
                        pool = shared;
                        thread::yield_now();
                    }
                }
            }
        }
    }
}

impl Drop for PeerHost {
    fn drop(&mut self) {
        if ON_WORKER.with(Cell::get) && self.pool.is_some() {
            let mut host = Self {
                clock: self.clock.take(),
                pool: self.pool.take(),
                groups: std::mem::take(&mut self.groups),
                generation: self.generation,
            };
            // A callback cannot wait for its own completion. Cleanup proceeds
            // off-worker, after the callback releases its registration.
            thread::spawn(move || host.close());
        } else {
            self.close();
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::peer_runtime::PeerOptions;
    use std::collections::HashSet;
    use std::sync::atomic::AtomicUsize;

    fn peer(root: &std::path::Path, group: u64) -> DurablePeer {
        DurablePeer::open(PeerOptions {
            group_id: group,
            node_id: 1,
            voters: vec![1],
            wal_path: root.join(format!("{group}.wal")),
        })
        .unwrap()
    }

    fn ready() -> PeerReadyHandler {
        Box::new(|peer| peer.process_ready(|_, _| Ok(())))
    }

    #[test]
    fn peer_host_groups_share_the_configured_workers() {
        let root = tempfile::tempdir().unwrap();
        let mut host = PeerHost::start(DriverOptions {
            worker_num: 2,
            ..Default::default()
        })
        .unwrap();
        let mut handles = Vec::new();
        for group in 1..=32 {
            handles.push(
                host.register(peer(root.path(), group), ready(), Arc::new(|_, _| Ok(())))
                    .unwrap(),
            );
        }
        let workers: HashSet<_> = handles
            .iter()
            .map(|handle| {
                handle
                    .submit(1, |_| Ok(thread::current().id()))
                    .unwrap()
                    .wait_timeout(Duration::from_secs(3))
                    .unwrap()
            })
            .collect();
        assert!(!workers.is_empty());
        assert!(workers.len() <= 2);
        host.stop().unwrap();
    }

    #[test]
    fn peer_host_stale_queued_generation_cannot_call_a_replacement() {
        let root = tempfile::tempdir().unwrap();
        let mut host = PeerHost::start(DriverOptions::default()).unwrap();
        let first = host
            .register(peer(root.path(), 17), ready(), Arc::new(|_, _| Ok(())))
            .unwrap();
        host.remove(first.key()).unwrap();
        let replacement = host
            .register(peer(root.path(), 17), ready(), Arc::new(|_, _| Ok(())))
            .unwrap();
        let called = Arc::new(AtomicUsize::new(0));
        let stale = Arc::clone(&called);
        host.pool
            .as_ref()
            .unwrap()
            .send(
                replacement.key(),
                MailPriority::Normal,
                Work {
                    generation: first.group.generation,
                    bytes: 1,
                    command: Some(Box::new(move |_| {
                        stale.fetch_add(1, Ordering::SeqCst);
                    })),
                },
            )
            .unwrap();
        replacement
            .submit(1, |_| Ok(()))
            .unwrap()
            .wait_timeout(Duration::from_secs(3))
            .unwrap();
        assert_eq!(called.load(Ordering::SeqCst), 0);
        host.stop().unwrap();
    }
}
