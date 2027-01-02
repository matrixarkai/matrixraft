# Independent durable peers

Enable `peer-runtime` to use `matrixraft::peer_runtime::DurablePeer`. This optional
API hosts one voter per instance, backed by a pinned raft-rs core. The existing
`RaftCluster` and `NodeRuntime` APIs continue to model a peer group locally; they
must not be used as evidence that remote peers voted or persisted an entry.

**Background peer hosting**

`PeerHost` connects independent peers to the existing `Driver` ticker and bounded
worker pool. `DriverOptions` controls a fixed number of workers, per-group queue
depth, command batch count/bytes, and tick interval. No worker is created per peer.
Queue, batch, and interval budgets must be positive.

Register an already opened `DurablePeer`, a `PeerReadyHandler`, and a
`PeerPacketDispatch`. The Ready handler owns the application's existing apply,
restore, or asynchronous completion logic and returns the peer's outbound packets.
It runs during initial recovery before the first command, after command batches,
and on periodic ticks even without client traffic. Asynchronous completion workers
can call `PeerHostHandle::wake` to request an earlier pass. Retry pacing and
bounded application work remain the handler's responsibility.
When a Ready pass advances application and still has pending work, it rearms
the worker for the next bounded pass. A zero-progress retry waits for other
activity or a scheduled tick rather than spinning an idle worker.

The ticker queues work; it never performs journal I/O or application work.
Pending ticks coalesce when a worker is busy. Scheduling does not promise a hard
wall-clock deadline: blocking callbacks delay their assigned worker's groups.
Callbacks should return promptly or delegate I/O. Packet dispatch runs outside
the peer lock and must enqueue delivery without waiting for remote replies.
Dispatch errors report the destinations unreachable, allowing normal retries;
only actual incoming peer packets can acknowledge votes or log entries.

`PeerHostHandle::submit(bytes, command)` admits a command into its bounded queue
and returns a `PeerHostRequest`. The byte charge controls the worker's batching
budget, not a quota on memory captured by caller-owned closures. Queue refusal
happens before execution. `wait` and `wait_timeout` return the command's result;
admission or a returned proposal position is not a committed-write acknowledgement.
Use the peer's existing receipts for consensus completion. A wait timeout or a
dropped request does not cancel an already queued command. Blocking waits and host
lifecycle operations are rejected inside worker callbacks; those callbacks may
submit additional work without waiting for it.

`remove` closes admission, waits for active tick/worker callbacks, discards queued
commands, and drops the peer and application handler. Stale handles cannot submit
to a replacement registration with the same identity. Holding only an old host
handle does not retain the storage lock; captured readers and host-owned tasks
retain their existing lifetime contracts. Fatal Ready errors and callback panics
fence their registration without stopping other groups on the shared worker.

`stop` joins host threads and immediately stops all registrations. For graceful
application draining, submit `begin_shutdown`, keep servicing the peer until
`poll_shutdown` succeeds, then remove it. Dropping the host normally performs the
same immediate stop. A drop originating inside a worker callback defers cleanup
to a control thread so that callback cannot wait for itself.

`open_with_tuning` accepts `PeerTuning` for heartbeat and election ticks,
pre-vote, quorum checking, replication message bytes, in-flight messages, and
uncommitted payload bytes. `open_with_membership_and_tuning` applies the same
settings to membership-enabled peers. Existing constructors retain their defaults.
Tuning is local, is validated before opening storage, and may change on reopen;
hosts still supply the tick duration. Heartbeats must be positive and elections
longer than heartbeats. Replication message budgets are 1 byte through 4 MiB,
in-flight counts are 1 through 65,536, and the uncommitted budget must cover the
message budget. Election ticks cannot exceed half the platform's maximum `usize`.
Read confirmation continues to use quorum-safe mode even if quorum-based leader
step-down is disabled.

**Storage lifecycle**

`PeerTuning::open_mode` states the intent of one open attempt. It applies to plain,
membership-enabled, and role-aware constructors:

- `PeerOpenMode::OpenOrCreate` retains the default behavior and journal bytes.
- `PeerOpenMode::CreateNew { applied_index: 0 }` atomically creates fresh storage
  and rejects existing storage, including an empty or damaged journal. Concurrent
  creators cannot both initialize the same path.
- `PeerOpenMode::OpenExisting` requires a journal. A missing journal is an error,
  not permission to initialize another group.
- `PeerOpenMode::RecoverFromCheckpoint` requires a real retained application
  image, restores it, and replays its retained suffix even if the old application
  had reported a later flush floor. A deferred log marker is not an image.

Choose `OpenExisting` rather than reusing `CreateNew` when reopening storage.
The directory must already exist, and all handles holding the old peer's storage
lock must be dropped first. A missing-path rejection creates neither a journal
nor a runtime lock. A required-image rejection does not repair an incomplete tail.

A nonzero `CreateNew { applied_index }` starts a new group above an application
base the host already holds durably. It does not import an arbitrary existing
Raft history or manufacture application state. The base and its bootstrap
membership are persisted together in the initial journal frame, at storage term
one; later positions are established by real consensus. The terminal two `u64`
positions are not accepted as a base. Reopening skips that application base and
replays later committed entries. No restore callback receives the deferred base.

There is no transferable application image until the host captures one. A lower
follower waits for a real image: `snapshot_wanted()` requests capture, and
`checkpoint` can replace the deferred base at the same index. New entries still
require actual remote acknowledgments. Bootstrap voters must agree on the
application history represented by the configured base.

Checkpoint recovery durably removes the old flush floor before returning a peer
or permitting a restore callback. When a floor exists, this uses atomic journal
replacement, retaining the checkpoint payload, complete log suffix, term, and vote.
Its startup I/O and staging cost follow the retained suffix. Even a crash before
the first callback cannot leave a later ordinary reopen skipping required replay.
Membership recovery also starts at the checkpoint and replays later configuration
changes. Successful restoration is still required before application progress or
quorum reads can be reported. Normal open behavior is unchanged, and these modes
introduce no new packet or journal encoding.

`PeerTuning::max_pending_campaign_receipts` optionally admits 1 through 65,536
campaign completions. `None` disables the receipt APIs without changing ordinary
election behavior. `campaign_tracked` and `force_campaign_tracked` return a
`PeerCampaignReceipt`; several admitted waiters can observe the same local win.
Forced campaigns retain the existing voter-eligibility and already-campaigning
checks. Refused requests do not consume a receipt slot or trigger an election.

`Elected { term }` is published after actual quorum voting and durable Ready
processing, before application callbacks or host-owned application work finish.
An already established, durable leader can complete inline without another write.
The result records an election event, not a leadership lease, a read confirmation,
or application completion. A subsequent loss of leadership or application failure
does not rewrite that event. Use the returned term with term-fenced proposals,
which still check current leadership at admission.

A positive optional timeout bounds local waiting; `None` waits until a win,
loss, stop, or failure. Timeouts do not cancel consensus activity. Host ticks,
Ready processing, receipt polling, and new admissions service waiting requests.
Expired deadlines make the peer Ready, but live elections still need real packet
delivery and host ticks. `Lost`, `TimedOut`, `Stopped`, and `Failed` are retained
terminal outcomes, and late votes cannot revive a completed receipt. Dropping a
receipt releases its waiting slot at the next service point. Receipts neither
persist across restart nor retain the storage lock, and polling one on another
peer or a later open is rejected. No packet or journal format change is required.

`propose_with_options` and `propose_batch_with_options` accept
`PeerProposalOptions`. `expected_term` optionally fences admission to one exact
leadership term. `durable_command` syncs the journaled commit position before a
command reaches a synchronous callback or becomes a host-owned application task.
`ApplicationEntry::is_command` identifies these entries in application batches.
The corresponding `propose_tracked_with_options` and
`propose_batch_tracked_with_options` retain the ordinary receipt limits, deadlines,
and ordered completion rules. Acceptance alone is still not a commit acknowledgment.

A host can collect pending writes with the same proposal options and submit them
with `propose_batch`. The returned log IDs match the input order, with one log
entry per write. A batch shares an admission decision. Use the corresponding
tracked batch API when each caller needs its own completion receipt.

Commands retain the same payload and batch bounds as ordinary proposals. Their
durability requirement survives replication, deferred application, cache eviction,
restart, and checkpoint suffix rewrites. Repeated application attempts covered by
an already synced commit position do not add another barrier. Ordinary proposals
retain the existing commit-only barrier savings. Upgrade every peer and recovery
binary before admitting commands: command-bearing append packets use version 7,
and affected journal records carry an additional required format field. Earlier
readers reject these formats rather than silently ignore the durability contract.

`PeerTuning::max_log_cache_bytes` optionally sets a resident-entry high-water
target from 1 byte through 512 MiB. `None` retains the existing all-resident
behavior. Accounting includes entry structs, payloads, contexts, and cache
bookkeeping, including accepted proposals waiting for Ready persistence. Once the
target is crossed, durable committed prefixes are evicted
toward a half-target low watermark. A committed anchor and all uncommitted
entries remain resident; one oversized anchor may exceed the target. Proposal
admission waits when resident pressure includes uncommitted entries. Continue
Ready processing and real packet delivery so commitment can release pressure.

This is not a process-RSS cap: allocation capacity, in-flight inputs, validation
buffers, checkpoints, and uncommitted bursts are separate. Eviction also runs
during journal recovery, before application replay. Without an explicit apply
byte target, cache-enabled committed reads use batches no larger than the smaller
of 64 KiB and the cache target, with the usual single-oversized-entry exception;
the default Ready call still drains available work rather than yielding.

Cache eviction does not compact the journal, advance the logical log floor, or
create a checkpoint. Cold entries and terms are read from the durable journal,
so lagging replicas can catch up without an application image. A cold read goes to the journal records that hold its range through an in-memory
index of the current journal file, so its cost follows the range, not the size of the
journal. Each record is validated in full, including every entry's wire fields and its
checksum, the first time it is indexed and again whenever a read touches it. Damage
to a record that no read has touched since is not seen by reads; `PeerLogReader::verify`
re-validates a whole captured journal on demand, and reopening always does. Async read workers can fetch these ranges; already-committed
prefixes are revalidated by their immutability, current bounds, and peer/term
identity without rereading them on the peer worker. Uncommitted results still
require comparison against current entries. Checkpoint publication switches the
cache reader to the new generation while existing captured readers stay valid.
The extra cold-reader descriptor is opened only after eviction and released when
a checkpoint removes the need for it.
The setting can change on reopen without changing the journal format.
Cold-read integrity and I/O failures stop the peer rather than silently retrying
an empty Ready result.

`PeerTuning::max_disk_replicate_entries` optionally bounds one journal-backed
replication read to 1 through 65,536 entries, in addition to the existing message
byte budget. This applies both to synchronous cold-cache reads and to host-owned
async reads (which always read the journal). `None` retains byte-only batching.
Resident and unstable replication are not count-limited by this setting, nor are
committed application reads, checkpoint capture, or caller-owned log readers.
Partial ranges resume through the core's normal acknowledged replication progress;
the count limit never acknowledges entries or advances a replica's match index.
It may change on reopen without changing durable data or packet formats.

`PeerTuning::append_reorder` optionally admits an `AppendReorderTuning` window
for out-of-order, nonempty appends from the recognized leader in the current term.
The default `None` retains direct processing without allocating a window or reading
a reorder clock. An enabled window defaults to 128 messages, 4 MiB of charged
memory, and a 3 ms wait. Supported bounds are 1 through 1,024 messages, 1 byte
through 64 MiB, and a positive delay no longer than 60 seconds. Charging includes
encoded payloads and message/entry structs, not allocator overhead or unrelated
Ready buffers; this is not a process-RSS cap.

Held packets own their decoded payloads without copying them. They produce no
log acknowledgment or application work until a prefix arrives and the core
accepts them in log order. Ready processing still persists entries before returning
data acknowledgments. Repeated positions replace their retained message without
consuming another slot or restarting the first-arrival deadline. Expiry or pressure
discards the window and sends a retained message through normal core rejection so
the leader can retry. Oversized messages and empty probes use the direct path.
Higher terms and unrecognized leaders also retain normal core handling.

Poll `has_ready` and process Ready on a bounded host timer when precise expiry
matters. Fresh held packets are not Ready on their own; expired windows are.
Normal ticks also service expiry. Term, role, committed-membership, stop, and
shutdown changes discard unaccepted work. Reordering state is not journaled and
does not survive restart. The sender must still retry lost or discarded packets.

`PeerTuning::startup_election_delay` optionally inhibits ordinary elections for
a positive duration of at most 60 seconds. Every open starts a fresh monotonic
deadline after journal recovery. `None`, the default, adds no hold or startup
clock reads. The duration is local tuning, not a persisted timestamp.

While held, a follower does not start timeout campaigns, and `campaign()` refuses
an ordinary election. Newer-term ordinary vote and pre-vote requests are ignored
without changing the durable term or vote. Valid leader replication, heartbeats,
and checkpoints continue normally. Elapsed election ticks accumulate, so expiry
does not start an additional election wait. A recognized leader's handoff and
`force_campaign()` keep their existing forced-election behavior, quorum rules,
and voter-eligibility checks; an already forced election can keep progressing.

This is startup vote inhibition only. Reads remain quorum-confirmed; the option
does not enable cached lease reads or establish a cluster-wide lease policy.
It is not a substitute for fencing previous leaseholders before a forced election.

`transfer_leadership(target)` requests a handoff to another committed voter.
Only a leader may request it; unknown targets, learners, and the local identity
are refused. Continue
Ready processing and packet delivery: acceptance is not a role change. The core
catches up a lagging target before requesting its election and expires an
incomplete transfer on the configured election timeout by default. Proposals can
be refused while transfer is pending. A received timeout-now request must identify the
current recognized leader and current term; network transfer commands remain
unsupported, so only the local host can initiate this operation.

`closest_follower()` names the committed voter a handoff would catch up least: the one
the leader knows to match furthest among voters it has heard from since it won, ties to
the lowest node id, or `None` when this peer is not the leader or has heard from nobody.
`transfer_leadership_to_closest()` transfers to it and returns it, and is refused rather
than falling back to a voter that may be down.

`PeerTuning::replica_inactivity_tick` optionally sets an independent response-silence
window, from 1 through half the platform's maximum `usize`. With it, closest-follower
selection uses responses received within that window rather than the core's
periodically cleared quorum-activity flag. A candidate must still be another
committed voter heard from during this leadership term, and selection still uses
its actual acknowledged log position. Learners cannot become handoff targets.
`None` preserves the existing core-activity selection rule.

`PeerTuning::transfer_timeout_tick` optionally supplies an independent handoff
deadline, from 1 through half the platform's maximum `usize`. `None` preserves the
core-managed deadline. An explicit deadline can span multiple election intervals;
heartbeat cadence and quorum checks still run normally. Each host `tick` advances
the pending handoff once. A repeated request for the same target keeps its original
deadline; replacing the target starts a new one without restarting the quorum-check
clock. Expiry releases proposal admission only if this peer still leads; it never
elects or acknowledges the target. A role
or term change, local stop, or shutdown cancels the local clock. Neither the clock
nor the setting is journaled. Packets already returned to the host cannot be
recalled: an expired handoff is not a promise that a previously contacted target
will never campaign. Reopening uses the newly supplied tuning and normal election
and recovery rules.

After an outbound delivery failure, `report_unreachable(target)` reports the
local transport observation to the core. It can reset a full optimistic append
window to probing. Continue normal inputs and Ready processing to obtain retry
packets; the report itself never acknowledges data, commits an entry, or changes
membership. Targets must be other committed voters or learners. Repeated reports
are allowed, and network-injected unreachable messages remain unsupported. An
active checkpoint transfer can retry its current fragment on the next Ready
pass, subject to the send quota. Its acknowledged offset and idle expiry carry
over.

`set_automatic_elections(false)` suppresses timeout-driven campaigns locally.
It does not suppress voting, replication, explicit `campaign`, or transfer-driven
elections. Follower lease clocks continue advancing, and leaders continue
heartbeats and quorum checks. Re-enable it to resume automatic elections. The
policy is volatile: reopening a peer enables automatic elections by default, so
a host requiring suppression must set it again before driving ticks.

`force_campaign()` is a local administrative request to bypass pre-vote and
current-leader lease inhibition. It still requires committed-voter eligibility,
an up-to-date log, and received quorum votes; process Ready and deliver packets
to complete the election. Already leading is a no-op, and an in-progress election
or pre-election is refused. This operation remains available when automatic
elections are suppressed. Network timeout-now requests keep their existing
current-leader and current-term validation.

`DurablePeer::campaign`, `tick`, and `step` feed the local consensus state.

`PeerTuning::max_pending_proposal_receipts` enables bounded proposal completion
tracking for writes and membership changes, from 1 through 65536 outstanding
receipts. The default `None` keeps
ordinary proposals unchanged and allocates no tracker. `propose_tracked(value,
timeout)` returns a `PeerProposalReceipt` with its admitted log position;
`propose_tracked_in_term` adds the expected-term fence. `propose_batch_tracked`
returns one receipt per entry and refuses the whole batch before admission when
there are insufficient receipt slots. Existing payload, cache, and uncommitted
byte budgets still apply. A supplied timeout must be positive and fit the
monotonic clock; `None` imposes no deadline.

`propose_membership_tracked(change, timeout)` uses the same receipt quota and
confirms one committed membership phase after ordered local application. A manual
joint change still needs its separately requested `LeaveJoint` phase.
`propose_membership_auto_tracked(change, timeout)` waits through that request's
committed automatic joint exit and its application boundary. Single-phase learner
additions and removals complete at their own entry. `AddLearnerAuto` confirms the
learner addition and promotion intent, not the later catch-up-driven promotion.
The receipt's position always identifies the initial request, even when completion
requires a later exit entry. Rejected admission allocates no receipt or log position.

`poll_proposal(&receipt)` services outstanding work and returns `Pending`,
`Applied`, `TimedOut`, `LeadershipLost`, `Stopped`, or `Failed`. Only `Applied`
acknowledges the operation's committed, ordered application boundary. Merely
accepting, persisting, or replicating the entry does not complete the receipt.
Host-worker application waits for the contiguous completion prefix, not the
core's earlier application cursor. A partial application completes only its
consumed prefix. Terminal outcomes are retained on receipts even after checkpoint
compaction; `receipt.status()` observes the last outcome published by the worker.

Ticks, peer inputs, Ready processing, and tracked proposal admission service
receipt lifetimes. Expired receipts make `has_ready()` true for timer-driven
cleanup. Completion, expiry, and dropped handles release receipt admission;
dropping a handle is noticed on the next service pass. No background thread is
created. Leadership loss ends unconfirmed requests, including automatic transitions
whose exit has not been observed. A known durable membership boundary can still
finish behind older worker tasks or a covering checkpoint after leadership loss
or local voter removal. Already successful receipts remain successful.
Graceful shutdown continues committed application through
its captured fence, but closes waiting on uncommitted proposals. Immediate stop
or dropping the peer ends remaining receipts. Receipts do not retain the storage
lock and cannot be polled on a different peer or after reopening.

Timeout and other non-success outcomes abandon local waiting only: the entry
may still commit and apply. They are not rollback acknowledgments. Applications
that retry uncertain writes must supply their own durable deduplication keys.

`capture_log_reader` pins the current durable journal generation and its log
bounds. Its reader can move to another thread and read bounded entry ranges
without repairing files or sharing the writer cursor. Later appends are excluded;
checkpoint replacement does not invalidate an already captured generation.
Range reads reuse a record buffer and decode entry byte fields as borrowed views,
materializing only entries selected by the requested range and byte budget.
Once the journal is indexed, records the range does not need are not read at all; the
first read after a record is written validates it in full. The returned budget still includes its
crossing entry so that an oversized entry can make progress.
The caller must still reject obsolete results before using them for replication.
`enable_async_log_reads(capacity)` opts replication into bounded host-executed
durable reads. Drain `take_log_read_tasks`, execute each task on a host-owned
worker, and return its completion through `complete_log_read` on the exclusive
peer worker. Completion checks peer identity, current term, and current log
contents before resuming the core. Then process Ready as usual; a completion
does not itself acknowledge or emit durable network packets. The capacity covers
queued work, running work, and unconsumed completions; dropping work releases its
slot. The default remains synchronous storage reads.
Call `process_ready` after inputs. It synchronizes protobuf WAL batches before
returning outgoing protobuf packets or invoking the committed-entry callback; the
one exception is a leader's append and heartbeat packets when an early packet sink
is installed (see below).
Deliver packets only to their `to` peer. A successful `propose` allocates a log
position; it does not acknowledge commitment. A serving application acknowledges
only its matching committed log position after successful application.

For hosts sharing an application worker across groups, set
`PeerTuning::max_apply_bytes` to `Some(bytes)` with a value in `1..=4194304`.
Each Ready-processing call then delivers at most one committed-entry batch,
targeting that many encoded entry bytes. One larger entry is delivered whole to
ensure progress; checkpoint restore and WAL persistence are not byte-limited by
this setting. `None` retains the default drain-to-idle behavior.
After each call, reschedule the peer while `has_ready()` is true, even if no
packets were returned. That query covers immediately available local Ready work,
not in-flight host reads or checkpoint transfers, which still need completion
polling. New commit work exposed by persistence is handled in a later call and
crosses the same durable-state barrier before application or packet release.
Reads remain pending until their confirmed index is applied. Membership-enabled
peers reopening a journal refuse inputs until bounded replay reaches the
committed index. Reapply the tuning on reopen when bounded scheduling is needed.

`process_ready_retryable` accepts `ApplyDecision::Applied` or `ApplyDecision::Retry`
for each committed application entry. `Retry` must leave that entry unconsumed;
it stops application at that position without stopping durable replication.
Later application entries and membership changes wait behind it, and confirmed
reads still require their index to be applied. The deferred entry is attempted
at most once per call. Successfully applied prefix entries are not repeated in
the same open instance. Deferred work retains log positions and reuses synced
storage rather than retaining a separate queue of payload copies.

`has_ready()` remains true while application work is deferred. Back off retries
or wait for the application resource to become available, but keep driving ticks,
packets, and Ready processing so consensus can proceed. Replication acknowledgments
do not authorize client acknowledgments before successful local application.
Storage capacity remains finite; indefinite application stalls are not an
unbounded buffering guarantee. Local checkpoint capture and new membership
proposals require application work to settle first.

Use `process_ready_retryable_with_snapshot_reader` when checkpoints are enabled.
A successful checkpoint restore supersedes deferred entries through its index,
then suffix application resumes in order. Restore failures and callback errors
remain fatal, just as with the original APIs. Reopening rebuilds a fresh or
idempotent application from the checkpoint and committed log, including work
that was deferred before restart.

`process_ready_batch` supplies an `ApplicationBatch` view of contiguous committed
application entries. Its `iter()` and `get()` expose each entry's `position` and
borrowed `payload` without constructing a payload copy or an array of views.
Empty election no-ops are included. Membership changes are handled internally
between batches, never hidden inside a supplied application batch.

Return the number of entries consumed from the front, in `0..=batch.len()`.
Returning the full length consumes the batch; a shorter count defers only its
remaining suffix and all later application work. The returned count must match
the effects successfully committed by the application. Zero consumption requests
retry without applying anything. Batch errors and counts beyond the supplied
length stop the peer; they do not mark the batch applied. Existing retry backoff,
read ordering, byte targets, and restart requirements still apply.
`process_ready_batch_with_snapshot_reader` adds streaming checkpoint restoration
before suffix application. The per-entry APIs remain available unchanged.

`process_ready_retryable_with_restore` and `process_ready_batch_with_restore`
accept a restore callback returning `RestoreDecision::Restored` or `Retry`.
`Restored` requires consuming the entire declared image. `Retry` may stop reading
early, but must leave the application unchanged; the next attempt receives a new
reader starting at byte zero. The synced checkpoint is reused, including after
restart, without requiring another transfer or a full in-memory payload copy.
The callback is attempted at most once per Ready-processing call.

A pending image blocks all suffix application and application-dependent reads,
but durable consensus and replication can continue. `applied_index()` stays at
the position accepted by the application before the incoming image; a fresh
application reopening a checkpoint reports zero until restoration succeeds.
Membership-enabled startup recovery remains closed until restoration and replay
finish. A newer accepted checkpoint supersedes an older pending image.
`has_ready()` remains true while restoration is pending: back off restore attempts
while continuing ticks, packets, and Ready. Errors and incomplete `Restored`
results remain fatal. The original restore APIs retain their success-or-error
contract and do not implicitly retry an error.

Hosts may submit several proposals or already-queued incoming packets on the same
exclusive peer worker before calling `process_ready`. Bound each batch by count,
bytes, and elapsed time; do not wait for a batch to fill or starve ticks and Ready
processing. A successful input call is still not a durable acknowledgment. Send
only the packets returned by successful Ready processing and acknowledge client
writes only after their committed-entry callbacks succeed.

Batching proposals alone does not batch follower persistence. A receiver that
processes Ready after every packet can still produce many small WAL records.
The loopback process test compares unbatched inputs, batches of 16 proposals,
and batches of 16 proposals plus up to 16 queued packets per receiving peer.
This is a host scheduling choice, not a relaxation of the persistence barrier.

For an application batch already available on the leader, `propose_batch` submits
all values in one core proposal instead of broadcasting after each individual
`propose` call. It accepts 1..1024 nonempty values with at most 4 MiB of combined
payload and returns contiguous admitted log positions. Invalid batches allocate
no positions. The consensus core's uncommitted-byte budget still applies; a full
budget rejects the batch. Admission is not commitment, and applications must
still wait for the matching successful committed-entry callbacks.

`propose_in_term(expected_term, payload)` and
`propose_batch_in_term(expected_term, payloads)` additionally require local
leadership in exactly the supplied term. Capture the term when accepting work
whose authority must not survive a leadership change. The fence is checked on
the exclusive peer worker before admission, including when the same peer wins
leadership again in a later term. A mismatch returns `InvalidRequest`; a follower
returns `NotLeader`. Rejection allocates no log positions and does not append to
the WAL. Ordinary payload, batch, and backpressure limits remain in force.
These calls still return admissions, not durable commit acknowledgments.

`cargo run --release --features peer-runtime --example durable_peer_write_cost`
compares immediate individual proposals, deferred Ready processing after 16
individual proposals, and grouped admission of 16 values. It reports aggregate
WAL growth, packet count, packet bytes, and maximum Ready-call duration, excluding
election and restart from the measured interval. Every case checks all applied
values and exact replay on every voter after reopening. For 64 values of 64 bytes
with nine voters, the local probe produced:

| Admission | Batch size | WAL growth bytes | Packets | Packet bytes |
| --- | ---: | ---: | ---: | ---: |
| Individual | 1 | 93312 | 2048 | 75776 |
| Individual | 16 | 44712 | 2048 | 75776 |
| Grouped | 16 | 44712 | 128 | 39328 |

Deferring Ready alone reduces persistence overhead but does not undo broadcasts
already emitted by individual proposals. Grouped admission reduces those packets.
Ready timing includes local persistence and application capture; it is sensitive
to host load. These in-process packet exchanges do not measure network throughput
or establish a bound on production tail latency.

Live Ready installation borrows the core's decoded entries after WAL sync,
instead of decoding the just-encoded journal payload again. Recovery still
decodes the journal, and both paths share the same state and membership checks.
`cargo run --features peer-runtime --example durable_ready_allocations` measures
allocated bytes around single-voter `process_ready`, excluding payload creation
and proposal admission, and verifies exact application values after reopening.
Local debug-build measurements with the old decode call and the borrowed call:

| Entries | Bytes per value | Decode call | Borrowed call |
| ---: | ---: | ---: | ---: |
| 1 | 4096 | 29273 | 20793 |
| 1 | 65536 | 459356 | 327996 |
| 32 | 4096 | 930248 | 663784 |
| 32 | 65536 | 14692904 | 10494280 |

These are allocation volumes (about 29% lower here), not peak memory or
throughput. WAL bytes and persistence ordering are unchanged.

Owned-buffer WAL decoding also avoids copying encoded byte fields during
recovery. In the release-mode probe, reopening 32 entries of 65536 bytes fell
from 10,499,578 to 8,401,478 allocated bytes, a reduction of 2,098,100 bytes.
The probe still verifies every replayed value after the measured open call.

The same probe also routes a proposal through three durable voters, measures
allocations only inside `step`, and checks exact committed values and WAL replay
on every voter. Packet envelope validation compares a stack-encoded header and
the decoded payload against the received bytes, avoiding a second packet-sized
encoding buffer. Full protobuf decoding and inner-message validation remain.
The old full-envelope check and the stack-header check measured:

| Value bytes | Received packets | Received bytes | Old allocated bytes | New allocated bytes |
| ---: | ---: | ---: | ---: | ---: |
| 64 | 8 | 296 | 7512 | 7216 |
| 4096 | 8 | 8366 | 55910 | 47544 |
| 1048576 | 8 | 2097332 | 12589684 | 10492352 |

The removed allocation volume equals the received packet bytes in each case.
This local debug-build probe excludes Ready processing from the receive counter;
it is not a multi-host or end-to-end throughput measurement.

Retained checkpoints are shared with pending restoration on reopen. Installing
the checkpoint into the consensus core passes only its metadata, because the
core storage does not retain application data. The allocation probe also creates
and reopens 1 MiB and 5 MiB checkpoints, then verifies every restored byte outside
the measured open call:

| Checkpoint bytes | Old reopen allocated bytes | Retained payload | Shared WAL snapshot bytes | Reused validation buffer | Reused read buffer | Owned decode buffer | Single assembly allocation | Direct payload check |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1048576 | 9439915 | 7342779 | 6294212 | 5245621 | 5245621 | 4197024 | 4197024 | 4197024 |
| 5242880 | 61869246 | 51383502 | 47189350 | 42994863 | 38800376 | 33557474 | 27266609 | 22023713 |

The retained payload and shared snapshot changes remove approximately two
payload-sized copies. Reusing one canonical-encoding buffer across WAL records
removes another 1,048,591 allocated bytes for 1 MiB and 4,194,487 bytes for the
segmented 5 MiB checkpoint. These local release-mode results measure allocation
volume, not peak resident memory or restart latency. Reusing the bounded record
read buffer removes another 4,194,487 allocated bytes from the segmented case;
the single-record case is unchanged. Decoding byte fields from the owned read
buffer and reclaiming that storage removes another 1,048,597 bytes for 1 MiB
and 5,242,902 bytes for 5 MiB. Retaining verified fragments until completion,
then allocating their contiguous form once, removes another 6,290,865 bytes
from the segmented case without changing the single-record case. Comparing the
decoded snapshot payload directly while encoding only bounded metadata removes
another 5,242,896 bytes from segmented reopen.

Checkpoint replacement reuses one encoded WAL frame buffer across snapshot
fragments, retained suffix records and the final hard-state record. The same
release-mode allocation probe measures checkpoint creation separately from
payload construction and reopen:

| Checkpoint bytes | Fresh frame buffers | Reused frame buffer | Shared fragment slices | Direct payload check |
| ---: | ---: | ---: | ---: | ---: |
| 1048576 | 6291888 | 6291888 | 6291912 | 5243345 |
| 5242880 | 36700915 | 32506308 | 27263436 | 22020564 |

The reusable frame removes 4,194,607 allocated bytes from the segmented 5 MiB
case. Shared slices remove another 5,242,872 bytes during creation and 4,194,152
bytes during reopen. Snapshot framing, checksums, persistence barriers and replay
bytes are unchanged. This is allocation volume, not peak memory, device traffic
or checkpoint throughput. Direct payload comparison removes another 1,048,567
allocated bytes for 1 MiB and 5,242,872 bytes for 5 MiB during creation.

The application callback receives election no-ops as empty payloads. On reopen,
the WAL restores term, vote, log, and commit state, and committed entries replay
from the beginning, or from the latest application checkpoint and its suffix.
Supply a fresh application, or an explicitly idempotent applier. An application or persistence failure stops that peer instance; restart
and recover before serving. Keep the WAL file intact for the life of the group.

Hosts can use `persisted_wal_bytes()` for byte-based checkpoint scheduling
without querying filesystem metadata on each applied batch. It reports the
current WAL file length, not cumulative writes or separate checkpoint payload
files. Unpersisted proposals do not increase it; checkpoint replacement may
decrease it. Failed peers refuse the value. The runtime exclusively owns the WAL;
this is not a detector for external deletion or modification of live files.

Checkpoint WAL rewriting groups retained entries into records targeting at most
1 MiB and 1024 entries. A larger individual entry keeps the existing 8 MiB record
bound. The replacement is still fully synced before publication, and its final
hard state still follows all retained entries. For 2048 retained 64-byte values,
the deterministic frame-size check drops suffix bytes from 216962 to 149444 and
suffix records from 2048 to 2. This excludes the checkpoint itself and is not a
throughput measurement; larger values save proportionally less header space.

The initial voter set, group, and node identity are recorded and checked during
recovery. `open` keeps membership fixed; the opt-in API below supports changes.
Transport threads, authentication, and graceful
worker lifecycle integration remain required before
production use. The WAL is bounded to 512 MiB,
individual frames to 8 MiB, and proposals to 4 MiB. Reaching the WAL bound stops
writes; it does not discard history.

## Dependency decision

The core is pinned to upstream commit
`ad13f3d90780f53aea2488c6a4b76c0d334bf136` with only the Prost codec enabled.
The older released core brings in `protobuf` 2.x, which has
[RUSTSEC-2024-0437](https://rustsec.org/advisories/RUSTSEC-2024-0437.html).
That package is absent from this feature's dependency graph. Packet and WAL
messages use Prost; the tests include excessive protobuf nesting and local-only
message rejection. Do not enable the alternate codec.

The pinned core still uses `fxhash` 0.2.1. Its
[RUSTSEC-2025-0057](https://rustsec.org/advisories/RUSTSEC-2025-0057.html) advisory
reports lack of maintenance, not a known vulnerability. `deny.toml` records this
specific maintenance exception; vulnerability checks remain enabled. Review the
exception whenever the core revision changes and remove it when upstream replaces
the hasher. This dependency maintenance risk remains part of production review.

## Validation scope

Encoded WAL entries use owned byte buffers during replay. Batch decoding avoids
an intermediate payload copy, and entry decoding reads from the shared buffer
without another temporary copy. The persisted protobuf fields are unchanged.

`cargo run --features peer-runtime --example durable_ready_allocations` measures
both Ready processing and reopening committed entry batches. In a local debug
run with 32 entries of 64 KiB, reopen allocation volume fell from 14,692,910 to
10,499,646 bytes. Ready allocation volume increased from 10,494,280 to 10,495,304
bytes due to buffer metadata. These are allocated-byte totals, not peak resident
memory, disk traffic, or recovery latency. Exact entry positions and payloads are
verified after reopen, outside the allocation measurement.

Tests exchange encoded packets between independent cores. They prove that an
isolated peer cannot elect itself, a missing quorum cannot commit, a new majority
can replace an isolated leader's uncommitted tail, and restart replays committed
data. Additional tests exercise storage failure, application failure, durable
identity, exclusive locking, every truncated final append, and record corruption.
These packet-exchange tests do not establish socket transport, multi-host scale,
or power-loss safety. Checkpoint process-crash coverage is described below.

`tests/peer_process_transport.rs` separately runs 3, 5, and 9 independent voter
processes over loopback TCP. For each group size it commits 32 values of 64 or
4096 bytes under each of four batching policies (including `propose_batch`), checks every voter, kills
all voter processes, and checks exact replay after reopening every WAL. It also
compares aggregate WAL growth after election settles. The parent routes messages;
this is not a production peer server, a multi-host throughput test, or a
power-loss durability test. Run it with:

```text
cargo test --release --features peer-runtime --test peer_process_transport -- --test-threads=1 --nocapture
```

## Host-executed application batches

Set `PeerTuning::max_inflight_apply_tasks` to opt in to a bounded application
pipeline, for example `Some(5)`. Supported capacities are 1 through 64; `None`
retains the existing synchronous APIs. Use `process_ready_async_apply(restore)`
to persist consensus work, return packets, and queue committed application work.
Drain `take_application_tasks()` after Ready processing and on the host's normal
completion loop. Synchronous Ready callbacks are refused in this mode.

Each `PeerApplyTask` owns its entries. Dispatch tasks to an ordered application
worker: preparation may run in parallel, but mutations for one peer must follow
log order. Return `task.finish()` to `complete_application_task`. Completion
delivery may arrive out of order; `applied_index()` advances only over the
contiguous completed prefix. Quorum reads still wait for that application prefix,
not the core's independent committed-membership progress.

The capacity includes queued tasks, running tasks, and completed batches whose
earlier batches have not completed. Each batch contains at most 1,024 entries
and uses the existing application-read byte target, or 64 KiB when no target is
configured. One larger entry remains whole. Payload ownership moves into tasks;
the peer starts no application threads. Task and completion handles retain the
storage lock, so release all old handles before reopening the same storage.
Queued and running host tasks are not by themselves `has_ready` work: the host
must dispatch tasks and consume completions, rather than spin on Ready.

Committed membership is processed in consensus order independently of application
workers; membership entries never reach the task's application batch. Checkpoint
capture waits for application work to settle. Incoming checkpoints can be made
durable while old tasks run, but their application restore callback waits until
every issued task or completion handle has been returned or dropped. The restore
replaces the old task generation before suffix tasks are issued.

`task.reject_after(n)` reports an applied prefix and rejects the remaining entries;
`n` must be smaller than the batch length. Stop mutating later tasks and return or
drop their handles. Dropping an unreported task or completion is also rejection.
`required_application_checkpoint()` names the first index requiring repair.
Application dispatch and local campaigns pause until a leader checkpoint repairs
that state. A rejected leader attempts an immediate handoff to a caught-up voter
and steps down. The core requests the replacement image without inventing an
application acknowledgment. The healthy leader's `snapshot_wanted()` signals when
the host must capture a sufficiently recent application image. Existing receive
quotas also cover a repair image at an unchanged committed index.

Graceful shutdown keeps dispatching and completing work through its committed
fence. Repair application rejection before closing admission. If a task is
rejected during draining and no checkpoint is already pending, shutdown reports
an error rather than claiming completion: stop, release handles, and reopen with
a fresh or idempotent application. This local tuning option changes no journal
or packet formats and may change on reopen. Uncompleted work replays normally.

## Quorum-confirmed reads

A leader calls `begin_read` to obtain a local token, continues processing and
transporting Ready packets, then calls `poll_read`. A true result consumes the
token only after the core confirms a current-term quorum and the corresponding
commit index has applied locally. Serve the read immediately on that same
application worker. Leadership loss, unknown tokens, and failed peers are errors.
This uses the safe quorum mode, not a clock-based lease.

`begin_read_with_timeout(duration)` returns a `PeerReadTicket` with a positive
monotonic deadline; an unrepresentable deadline is refused before admission.
`poll_timed_read(&mut ticket)` returns `Pending`, `Ready`, or `TimedOut`.
Success still requires a quorum confirmation and local application through its
index. At or after the deadline, even an earlier confirmation cannot succeed.
Terminal outcomes are retained on the ticket; an unfinished request loses
validity when its leadership term changes. Tickets belong to one open peer and
cannot be used after reopening, even with the same node identity.

Ticks, Ready processing, and new read admission reclaim expired timed requests,
including their core read contexts. `has_ready()` includes expired requests so
a host timer can drive cleanup without incoming traffic. No background thread
is created; hosts must continue polling or ticking. Dropping a ticket does not
cancel it early; `cancel_timed_read(&ticket)` does. Tickets do not hold the storage
lock alive. Timeout only abandons local waiting: delivered packets cannot be
recalled, and a late reply cannot confirm a newer request. Ordinary `begin_read`
requests retain their explicit-cancellation behavior and have no deadline.

`PeerTuning::max_pending_reads` bounds outstanding tokens from 1 through 1024;
the default remains one. Each token has its own quorum and local-application
fence, and callers may poll or cancel them in any order. Requests admitted before
the leader commits an entry in its new term wait locally, within the same limit,
then enter quorum confirmation in admission order. Confirmed but unpolled
tokens still occupy admission slots. With concurrency enabled, Ready keeps the
newest queued heartbeat per recipient, including its surviving read context,
rather than sending a heartbeat for each token. A later quorum response may confirm earlier
requests in consensus order, but an earlier response cannot confirm a request
admitted afterward. Changing the committed membership invalidates every token.
Concurrent application reads may also share a token if all were admitted before
it began. On client timeout, keep
polling or call `cancel_read(token)`. Cancellation releases the matching core
request and ready confirmation; a mismatched token cannot cancel a newer read.
Queued heartbeats retain liveness but lose the canceled context and are coalesced
per destination. Late responses cannot confirm a subsequent token. This bounds
pending contexts and queued heartbeats even during repeated cancellation in a partition. Read tokens are
not persistent and must not be reused across peer instances. Confirmations do
not append entries or WAL records; writes and elections still do, and snapshot
compaction remains necessary for a long-running write workload.

## Local stop and graceful shutdown

`stop()` closes admission immediately, cancels local read contexts, queued host
reads, outgoing checkpoints, partial receives, and unsent packets, and makes the
peer stop advertising leadership. It does not apply pending entries, force a
commit, remove membership, or truncate an uncommitted suffix. Packets already
returned to the host cannot be recalled.

`begin_shutdown()` closes admission and returns the current committed index as
a fixed application fence. Continue Ready processing with the normal application
and checkpoint-restore callbacks until `poll_shutdown()` returns true. Repeated
requests keep the original fence. During draining, new inputs, ticks, campaigns,
proposals, reads, configuration requests, and checkpoint capture are refused;
Ready processing returns no outbound packets. The drain needs no new quorum
traffic because its fence is already committed.

Application or restore `Retry` leaves completion pending. A storage or callback
error is still fatal and cannot be reported as graceful completion. An immediate
`stop()` may abort draining, in which case polling reports an error unless the
fence has already applied. `has_ready()` becomes false once stopped, and further
Ready calls are refused. Shutdown itself is not persisted: after dropping the
instance, reopen with a fresh or idempotent application and perform normal replay.

Stopping retains exclusive storage ownership. Drop the peer and outstanding
capture tickets before reopening its storage. A canceled owned file-finalization
worker remains owned until joined; its uncommitted result is never installed or
acknowledged. Drop waits for any such worker while retaining the storage lock.
Host-owned read tasks may finish, but their late completions cannot revive a
stopped peer or be supplied to a reopened instance.

## Refusals that can be retried

`RaftError::Busy` means the request was well formed but a bounded resource is
full, so trying again after the peer makes progress can succeed. It never
changes the log. The peer returns it when:

- a read is admitted while `max_pending_reads` tokens are outstanding
- a tracked proposal or campaign is admitted while its receipt budget is full
- a proposal arrives while the durable log cache is waiting for commitment
- a proposal or batch arrives while a leadership transfer is pending; once the
  target wins, the old leader reports `NotLeader`
- a proposal or batch would exceed `max_uncommitted_size`; it succeeds again once
  earlier entries commit

Every other refusal that is not a leadership or storage condition remains
`RaftError::InvalidRequest`, which a retry will not fix: an empty or oversized
payload, a disabled feature, a stale term fence, a receipt from another peer.
A host should retry `Busy` after driving Ready and polling, and report
`InvalidRequest` to its caller. A proposal the consensus core drops for any other
reason, for example because this node is no longer in the membership, still
reports `InvalidRequest`.

## Applying committed entries on host workers

By default `process_ready` applies committed entries through the callback before it
returns, so a slow application delays the next append and sync. Set
`PeerTuning::max_inflight_apply_tasks` to `Some(n)`, from 1 through 64, to let
the host apply them on its own workers while the peer keeps persisting and
exchanging packets. `None`, the default, keeps the synchronous callback.

Drive the peer with `process_ready_async_apply(restore)` in place of
`process_ready`. It persists, sends, and advances consensus but applies nothing.
Then call `take_application_tasks`, which claims each committed batch not yet
handed out, up to `n` outstanding batches. A `PeerApplyTask` owns its entries:
read them with `entries()` and mutate the application with them.

Tasks for one peer must mutate the application in the order they were issued.
Preparing a batch may run in parallel, and completions may reach the peer in any
order. Finish a task with `finish()`, or with `reject_after(consumed)` to report an
applied prefix and reject the rest, then give the returned `PeerApplyCompletion`
to `complete_application_task`. A completion only works on the peer that issued
the task. Applied positions advance only through a contiguous prefix of
completed tasks.

A rejected task, or one dropped without completing, leaves its entries
unapplied. Do not apply later tasks, and report or drop them before a replacement
checkpoint arrives. `required_application_checkpoint` returns the first index the
peer needs a leader checkpoint to cover. A checkpoint restore waits until every
issued task has settled.

The pipeline helps when applying a batch costs about as much as a sync, because
the apply of one batch overlaps the persistence of the next. With a fast
application it adds a hand-off per batch and gains nothing, so leave it off
unless application time shows up in write latency.

`async_apply_overlap_probe` measures this: one voter on a virtual disk where a
sync takes about 3 ms, 4 KiB writes, alternating rounds (four per row, eight for
1 ms), and four outstanding batches. Total time for the same writes, synchronous callback over
pipeline:

| Application cost per entry | Speedup |
|---|---|
| none | 0.75 to 0.93 (the pipeline was slower) |
| 1 ms | 1.13 to 1.68 |
| 3 ms | 1.78 to 1.96 |

Set `AB_DIR` to a directory on the disk you will use and `AB_APPLY_US` to your
application's cost, and compare before enabling it.

## Application checkpoints and lagging voters

`set_checkpoint_transfer_limiters(send, receive)` attaches independent optional
`Arc<Mutex<ByteQuotaLimiter>>` budgets. Share the same instance across groups for
a host-wide budget. Capacities must be at least 1 MiB, the fixed fragment size;
initial available bytes may be zero. Removing or replacing a limiter is local
and does not change the WAL format. Reopening a peer restores unlimited transfers
until the host reattaches its budgets.

The host must refill each shared budget once at its chosen cadence, for example
with `RateLimiterRefiller`; peer ticks never refill it. Send admission charges
encoded checkpoint fragment bytes before reading file payloads or producing data
packets. Receive admission charges fragment bytes before staging or duplicate
verification I/O, and also covers direct inline snapshots. Failed or retried data
attempts may consume quota again. This controls transfer payload I/O, not WAL
writes, finalization scans, application restoration, or bytes already received
by the host transport.

Direct snapshots larger than the receive bucket accumulate bounded quota credits
across retries. Only their sender, term, checkpoint index, length, and reserved
byte count are retained; no application state advances and no payload is kept
until the whole cost has been reserved. A changed identity or limiter discards
the old credits without refunding attempted work.

Quota denial defers work without sleeping or advancing the accepted prefix.
Normal consensus traffic and transfer control packets remain uncharged. Paused
senders emit bounded metadata-only probes using the acknowledgment envelope;
receivers answer with their actual staged prefix or validated completion.
Keep driving ticks and Ready polling even when no application work is ready.
Long quota pauses preserve partial transfers while their current leader remains
recognized; a term or role change still discards obsolete sends. Use the current
runtime at both ends for this keepalive behavior. A send limiter routes even small
snapshots through the framed path so they cannot bypass admission.

After processing all Ready work, call `checkpoint` on the exclusive application
worker with a binary snapshot of the exact applied state. The runtime records its
applied index, term and committed configuration; it retains any persisted uncommitted
suffix without applying it. A synced replacement WAL is published by atomic rename
and its directory is synced. The stable `.runtime.lock` sidecar remains locked
across inode replacement. Do not remove the WAL or lock sidecar; missing or empty
history beside an existing lock is refused. An incomplete first WAL record is
refused without truncation. A later torn final append retains the older prefix.

Use `process_ready_with_snapshot` for every subsequent Ready pass and on reopen.
Its restore callback installs the checkpoint before committed suffix entries are
applied. A lagging voter receives the saved snapshot through the normal peer
packet transport and publishes its new WAL before restoring application state or
acknowledging Raft progress. Failure to persist or restore stops that peer. The
older `process_ready` method refuses a checkpoint that needs restoration.

`MAX_CHECKPOINT_BYTES` is 256 MiB. Checkpoints up to 4 MiB retain the inline
snapshot packet and version-2 WAL encoding. Larger checkpoints use version-2
transport packets containing acknowledged 1 MiB fragments and version-3 WAL
records. Every packet and WAL record still fits the existing 8 MiB frame bound.
The segmented WAL prefix is accepted only when contiguous, complete, and checksum
verified; an interrupted prefix is refused without truncating the file. The old
WAL remains authoritative until the complete replacement is synced and renamed.

Fragment identities and acknowledgments contain no payload and are built without
cloning fragment data. Outgoing fragments encode directly into their packet
buffer, avoiding an intermediate full-fragment protobuf buffer. Both memory and
file transfers retain identical wire bytes and the same frame-size checks.

Inline transfer fragments share slices of the retained encoded checkpoint, including
retries, instead of copying a payload-sized buffer before packet encoding. The
wire packet still owns its encoded bytes. Tests verify shared addresses at initial,
repeated, and final offsets, exact payload contents, and slice lifetime after the
sender releases its transfer. File-backed fragments still allocate their read buffer.

Packet envelopes decode their message field into an owned byte buffer, then move
that allocation into the mutable validation buffer. This avoids the intermediate
payload copy made when decoding directly into a vector. It applies to ordinary
peer messages and both checkpoint formats; canonical encoding checks and public
packet types are unchanged. Tests verify allocation identity through the move and
bound duplicate-fragment allocation volume in the full receive path.

Checkpoint fragment payloads also decode into owned byte buffers, avoiding a
second copy inside the fragment decoder. Together with envelope-buffer reuse,
the duplicate receive path is bounded by two payload-sized allocations plus
bookkeeping. The file-transfer tests enforce this bound for 1 MiB fragments while
exercising packet loss, duplicates, suffix recovery, and full restart.

`PeerTuning::max_checkpoint_sends` accepts `Some(1)` through `Some(64)` and
frames all outgoing snapshots under that limit, including small images. `None`
retains the direct small-image path and one outgoing bulk transfer. Each peer
still retains only one incoming transfer. Additional lagging voters remain on
the consensus retry path until an outgoing slot is free.

Outgoing transfers have independent acknowledgment windows, retries, and expiry.
Ready rotates data priority by recipient and emits at most one 1 MiB data
fragment across all sends per poll; due metadata probes and acknowledgments
remain independent. Keep polling on a bounded timer while transfers are in
flight. Shared send budgets apply to the aggregate, not once per recipient.
One stalled voter does not prevent another active recipient from advancing.
Applying a committed membership change drops sends to recipients no longer in
the consensus progress tracker, including their retained payload handles.

Each active memory-backed send retains its own encoding. File-backed sends
share captured payload ownership but have independent read handles and metadata;
publishing a newer checkpoint cannot change bytes already being sent. The old
payload is released when its last send finishes or expires. Choose a concurrency
limit that fits the host's memory and descriptor budget, and prefer file-backed
checkpoints for large fan-out.

A sender advances from an aligned cumulative prefix acknowledgment. By default,
retries occur after ten local ticks, an outgoing transfer expires after 100 ticks
without local admission deferral or matching receiver acknowledgments, and partial
receives expire after 100 ticks without matching data or keepalive traffic.
`PeerTuning::checkpoint_inactivity_tick` optionally sets a positive host-tick
window for each transfer and the subsequent wait for an installation response.
The supported maximum is half `usize::MAX`; `None` retains the existing 100-tick
transfer and 10-tick installation-response windows. This tuning is local and may
change on reopen without changing the journal or packets.

With a configured window, an expired outgoing transfer immediately releases its
slot and notifies consensus of failure, allowing a later retry. Probe intervals
are at most ten ticks and at most half the configured window, rounded down to a
minimum of one tick. Local send-quota deferral pauses the sender's inactivity
clock; valid keepalive responses refresh it without acknowledging new bytes.
No timeout interrupts an owned file-finalization worker or publishes partial
application state. Expiry requires host ticks, not wall-clock polling alone.
A receiver that
restarts requests retransmission from offset zero. If only the outgoing attempt
expires, a retry can use the receiver's retained prefix after its first duplicate
fragment, without replaying the rest of that prefix. Routing, term, image identity,
and alignment must match; transport prefixes never advance a Raft match index.
Repeated delivery after
completion does not restore state twice. Transport completion only resumes Raft
probing: it never advances a follower's matched index or commits a proposal.
Checkpoint acknowledgments leave the runtime only after processing persistence
and application work successfully.

The application snapshot and assembled transfer remain memory-backed; this is
bounded packet transport, not constant-memory application snapshotting. Plan for
snapshot copies during encoding, validation and restoration. Checkpoints larger
than 256 MiB are refused before history replacement. Applications whose state can
exceed that limit need a file-backed snapshot API before enabling automatic
compaction; the runtime must not discard their history to fit the bound.

Upgrade every voter to a runtime supporting segmented checkpoints before enabling
them. Older runtimes refuse the new packet and WAL versions. Storage nodes must
adopt complete application capture/restore and choose a checkpoint policy before
this API reclaims their history automatically. This library change alone does
not enable automatic compaction in those applications.

Tests cover lagging-voter transfer, replay after total restart, preserved undecided
suffixes, repeated history reclamation, replacement locking, failed publication,
restore failure, every truncated inline checkpoint prefix, segmented record
boundaries, and byte corruption. Child processes exit during segmented writing
and immediately before and after the atomic replacement to verify that reopening
sees complete old or new history. These are process-crash tests, not
power-loss or filesystem fault-injection claims.

Large-checkpoint tests transfer 9 MiB state through packet loss, duplicates, a
receiver restart, and multiple lagging voters. They verify a subsequent write and
total restart. Decoder tests cover conflicting senders, reordered extents, stale
terms, and corrupt streams. These tests do not establish deployment-scale memory
or throughput limits.

### Incoming checkpoint staging

An incomplete incoming checkpoint is held in an automatically removed temporary
file in the WAL directory. Only received fragments consume file space; the
advertised total does not preallocate it. Duplicate fragments are compared with
the staged bytes. Creation, read or write errors discard partial state without
acknowledging it, and expiry or peer shutdown releases the file. A retry after
partial state is discarded starts at offset zero.

After packet validation, duplicate comparison reuses the decoded packet's buffer
for its staging-file read. This removes a separate fragment-sized allocation
(up to 1 MiB per duplicate) without retaining a scratch buffer between packets or
adding read calls. The comparison still checks every byte, and read errors still
discard partial state without acknowledging it.

Staging is expendable transport state. Completion still requires checksum and
canonical-message validation, followed by durable WAL publication and application
restore before completion packets can escape. The final decoder, outgoing
snapshot and installed application checkpoint still use complete in-memory
buffers, and the 256 MiB application bound remains. File staging alone does not
provide larger checkpoints or a fully streaming restore API.

### Checkpoint publication durability

A replacement WAL is written in full, including any retained log suffix, and
synced once before its atomic publication. Individual records in that temporary
file do not each require a sync: recovery continues to use the previous WAL until
the rename. Live WAL appends still sync before returning. Publication retains the
stable runtime lock and the parent-directory sync. A write or sync failure stops
checkpoint publication and leaves the peer failed until restart.

## File-backed checkpoints

`checkpoint_from_reader(reader, length)` captures an application checkpoint with
64 KiB copying buffers. It accepts up to 16 GiB on a 64-bit host and requires the
reader to end at the declared length. Call it on the exclusive application worker
at a settled applied position, just like `checkpoint`. Capture and checksum scans
are synchronous; a very large capture can delay that worker.

Use `process_ready_with_snapshot_reader` to restore through a bounded reader,
consuming exactly the supplied length before returning success. The retained log
suffix applies afterwards. The Raft core retains snapshot metadata only; payloads
live in a directory named `<wal filename>.payloads` beside the WAL. Treat this
directory and the WAL as one durability unit for backups and recovery. Missing or
corrupt committed payloads refuse startup. The legacy byte-slice API still reads
old checkpoints, but refuses file payloads above its 256 MiB allocation bound.

The payload is synced before an atomic WAL replacement publishes a version-4
binary protobuf manifest. That manifest names a bounded local filename, length,
and checksum; it does not contain the application bytes. Previous payload files
remain available to active transfers and are removed after their last user drops.
Orphan capture files are removed on reopen under the exclusive runtime lock.

File transfers use packet version 3 and canonical protobuf fragment metadata.
The stream consists of a bounded length/checksum header, a canonical protobuf
Raft message containing snapshot metadata, and the payload bytes. Each fragment
is at most 1 MiB. The receiver stages bytes on disk, validates the envelope and
payload checksums, then publishes its own local payload and WAL manifest before
restoring application state. Transport acknowledgments do not commit entries.

An outgoing file transfer opens its payload once and retains that handle through
fragment reads and retries. The single outgoing transfer slot bounds this to one
additional file handle per peer; completion, expiry, or loss of leadership closes
it. Reads still seek to the requested offset, so retransmissions do not depend on
the previous read position. This avoids reopening the payload for every 1 MiB
fragment without changing the wire format or checksum validation.

The final file fragment starts one owned background worker to copy, checksum and
sync the staged payload. `step` returns without waiting for that work. Call
`process_ready_with_snapshot_reader` on a bounded timer, including when no network
packet arrives, to collect completion; `checkpoint_receive_pending` reports this
outstanding work. No completion acknowledgment or application restoration occurs
before successful validation. An older-term result is discarded, and malformed
payloads are rejected without stopping the voter. One worker per peer bounds
concurrency even if other transfers arrive. Shutdown joins the owned worker and
removes unpublished payloads.

Installation reuses the payload validated and synced by the receive worker,
avoiding another full checksum scan on the Raft loop. Received images still
obey the incoming commit-position floor and exact manifest checks; they do not
inherit local-capture compaction rules. Reopening from the WAL continues to scan
and validate the entire payload before recovery.

This moves file finalization off packet processing. Fragment staging, final WAL
publication and application restoration remain synchronous. It does not remove
disk latency from those operations or establish a maximum recovery latency.

Upgrade every voter before using the new capture API. Older readers reject the
new WAL and packet versions; no automatic fallback sends an empty snapshot.
Existing `checkpoint(Vec<u8>)` callers keep their original formats and 256 MiB
bound. This API removes full-payload buffering in the peer runtime; applications
must separately adopt streaming serialization and restoration to benefit.

### Accumulated append packets

Several bounded network packets can accumulate into a Ready larger than the
8 MiB record ceiling. The journal splits those entries into bounded records,
persists a new term and vote before them, and writes the advanced commit index
after them. It syncs the complete append before returning any acknowledgment.
Every complete record prefix can reopen; an incomplete physical record still
fails closed. Record and total WAL bounds are checked before writing the first
part. This uses the existing version-1 records and does not raise the 512 MiB
WAL ceiling or change checkpoint formats.

### Background checkpoint capture

Call `prepare_checkpoint` at a settled applied position and take an immutable
application snapshot at the returned position before processing more mutations.
Move the ticket and snapshot to a worker. `CheckpointCapture::capture` serializes,
checksums and syncs the payload without borrowing the peer. The caller can continue
processing peer traffic and applying writes while the worker runs.

Return the `PreparedCheckpoint` to the originating peer and call
`install_checkpoint` after draining ready work; reads may stay outstanding. Installation
preserves all log entries after the captured position, including newer committed
writes. A busy peer returns an error without consuming the prepared result; retry
once settled. A result superseded by a newer checkpoint returns `false` and should
be dropped. A result from another open peer is rejected.

Tickets and prepared results hold the runtime storage lock until released. Dropping
an unpublished result removes its payload. Applications should bound concurrent
captures (normally one), arrange worker cancellation or completion at shutdown,
and never claim a worker snapshot includes writes applied after its captured
position. The application owns snapshot consistency; the runtime cannot verify
its contents. This API retains the existing file and packet formats.

Set `PeerTuning::checkpoint_after_bytes` to any nonzero `u64` byte count to opt into
threshold-admitted captures. Call `prepare_checkpoint_if_due` after Ready or on a
bounded host timer. It returns one capture ticket when enough encoded entry bytes
have actually applied since the published image and application state is settled.
Election and membership entries count; uncommitted entries, retried application
suffixes, WAL headers, and image payload bytes do not. The default `None` keeps
captures manual. Pending reads or restore work defer admission without failing
the peer. Stopped or failed peers still reject admission.

This application-work budget is independent of journal capacity. A value above
512 MiB is valid, including `u64::MAX`; it does not raise either journal layout's
storage limits. Hosts must still capture or trim before reaching those limits.

Due requests are coalesced across queued tickets, worker ownership, and prepared
results. Dropping abandoned or failed work allows retry. Publishing releases a
superseded request even if its prepared handle remains live; publishing an older
staged image leaves later applied bytes eligible for another capture. Manual
requests remain independent. A successfully restored received image resets this
local budget; retained entries replayed afterward rebuild it, including on reopen.
No counters or policy settings are journaled, and no worker is started implicitly.
Freeze application state at the ticket position and complete the existing capture
and installation workflow. This threshold is a maintenance hint, not a disk cap:
hosts must poll and publish promptly, and the existing WAL bound still applies.

Final WAL replacement and sync remain synchronous and their cost grows with the
retained log. Snapshot export, serialization, validation and restore may also block
unless the application explicitly schedules them off its consensus loop. The API
alone does not change an application's threading or latency guarantees.

## Skipping replay of entries the application already holds

A restart normally delivers every committed entry after the latest checkpoint again,
so the application must be fresh or idempotent. An application whose state is itself
durable can narrow that. After it has flushed its own state through log index `n`,
call `set_flushed_index(n)`. The peer records `n` in its WAL with one durability
barrier, and a later reopen starts with `n` already applied: only entries after the
greater of `n` and the latest checkpoint are delivered, and never beyond the
recovered commit index. `flushed_index()` reports the recorded value.

Call it only once the application really is durable through `n`: after a reopen the
entries at or below it are not delivered again, so an application that had not
flushed them would lose them. `n` cannot exceed `applied_index()`, a value at or below
the recorded one is a no-op, and a checkpoint carries the value into its replacement
WAL. Report it occasionally rather than per entry, since each new value costs a
barrier.

Durable-membership peers persist the configuration and pending automatic learner
promotions at `n` in the same record, including both voter sets and automatic-exit
state during a joint transition. Capturing an older position reconstructs its
configuration through the consensus core in bounded history reads; it never
changes live membership or calls the application. The same durability barrier
also records commitment through that floor. Recovery starts with that configuration
and replays later configuration entries before admitting peer inputs as usual.
Membership floor records require a runtime that understands their WAL field;
older binaries refuse to open those journals.

If `n` predates an existing checkpoint, that checkpoint anchors its configuration
instead of requiring compacted history. Recovery requires a checkpoint covering
that anchor and still restores its image when it is newer than the flushed state.

A checkpoint at or below the flushed floor is not restored over the application's
newer durable state. An image above the floor still requires restoration. The
floor shortens replay; it does not trim the WAL, which still grows until a
checkpoint replaces it.

## Trimming the log below the flushed index

`set_flushed_index(n)` shortens replay but the WAL still holds every entry until a
checkpoint replaces it. An application whose own state is durable can also drop that
log with `trim_log_to(n)`, where `n` is at or below the flushed index: the WAL is
rewritten with a marker snapshot at `n`, the entries after it, the hard state and the
floor, so the cost follows the entries kept, not the log dropped. A value below the log's
current start is a no-op and a value past the flushed index is refused. With durable
membership, the marker carries the configuration and promotion policy at the trim
position, while later changes remain in the suffix. A flushed floor beyond the
trim retains its own configuration independently, so recovery can skip application
replay without skipping membership. Capturing a real image later uses the current
applied configuration and restores ordinary follower catch-up.

The marker is not an application image. It records where the log now begins, and it is
recognised by `is_deferred_snapshot` and `DEFERRED_SNAPSHOT`:

- A reopen starts with the marker's index applied and never calls the restore callback
  for it, because the application already holds that state. Applications without a
  durable state machine must not use the trim.
- The peer never serves it. A follower that needs entries below `n` cannot be given them
  from the log, and the peer has no image to send, so it waits and `snapshot_wanted()`
  turns true.
- The host answers `snapshot_wanted()` by calling `checkpoint` with its application
  state, at its applied index. That replaces the marker, including at the marker's own
  index, and the follower then catches up through the usual snapshot transfer. Until the
  host does, the follower stays behind.

A trim does not count toward the byte policy that schedules checkpoints, and it does not
answer a waiting follower; only a real checkpoint does.

`replication_retention_index()` bounds retention by local application and, on a
leader, every protected replica's actual acknowledged log position. This includes
learners and both sides of a joint configuration. With no inactivity window, all
configured replicas stay protected, even when silent. Followers use their own
applied index because they do not maintain authoritative remote replication progress.

`trim_flushed_log()` trims through the lesser of that boundary and the reported
flushed index, using the same settled-application and recovery requirements as
`trim_log_to`. It returns the resulting logical log floor. An already compacted
prefix never comes back: a returning replica may reduce the retention boundary
below that floor, in which case the helper does not move the floor backward.
The explicit `trim_log_to` API remains available independently of this policy.

With `replica_inactivity_tick` enabled, each new leadership term and each newly
configured replica starts a fresh grace window. A replica is protected until it
has received no valid current-term response for the configured number of host
ticks. Ordinary append responses, including rejections, heartbeat responses, and
acknowledgments matching an active checkpoint transfer restart its window.
Malformed packets, older-term responses, unrelated transfer acknowledgments, and
transport failure reports do not. A heartbeat or checkpoint transport acknowledgment
never advances the known log match on its own.

New replicas get grace for retention but cannot be selected for closest-follower
handoff until heard from. Membership changes preserve existing members' clocks,
remove departed members, and give re-added identities new grace. Role changes and
reopening discard the clocks; they are local tick counters, not persisted timestamps.
The disabled policy keeps no contact map. Drive host ticks during silence; no
background timer is created. This policy changes neither quorum activity nor
commitment, voting, replication retries, or read confirmation. A replica returning
after its retained history was trimmed still needs the host's real application
checkpoint when `snapshot_wanted()` is raised.

## Segmented Journals

`PeerTuning::wal_segment_bytes` selects record-aligned segmented journals for new
storage or the next checkpoint replacement. Targets range from 4 KiB through
512 MiB. A record larger than the target stays whole in one segment. Existing
single-file journals retain their layout until replacement; existing segmented
journals remain segmented when the setting is omitted on reopen.

The WAL path becomes a checksummed manifest. Data lives in an owned sibling
directory with a `.segments` suffix. Keep that directory, the manifest, runtime
lock, and checkpoint payload directory together when moving storage. Upgrade
every recovery reader before enabling this format; older readers refuse it.
The record encodings, peer identity checks, and compact watermark offsets are
unchanged. Logical record bytes can exceed the single-file 512 MiB bound, up to
32 TiB and 65,536 segments. Segment targets are not disk quotas.
Set `max_log_cache_bytes` when retaining large histories: segmentation alone does
not bound resident entry memory.

Rotation truncates only unused spare capacity and synchronizes the sealed prefix
before creating a later segment. Recovery rejects missing or shortened sealed
segments; only a torn final append is eligible for the existing tail repair.
Zero filling and block reservations stay within the active segment's allocation
window. Shared filesystem durability flushes segment data and directory changes,
not just the small manifest. A rotation may add a seal sync to the normal Ready
durability request.

Checkpoint publication atomically replaces the manifest after synchronizing a
new generation. Captured log readers pin the previous generation with shared
leases and keep their own read positions and length bounds. Its files are
reclaimed only after publication is durable and those readers are gone. Reopen
also reclaims validated unreferenced generations whose leases can be acquired
exclusively. Unexpected paths are not recursively removed.

This layout supports rotation and generation reclamation. Checkpoints and
flushed-log recycling still rewrite the retained suffix; they do not yet reuse
sealed segments without copying. Captured readers can therefore delay physical
space reclamation even when `persisted_wal_bytes()` has fallen. That method counts
logical records, not manifests, spare capacity, or pinned old generations.

## Automatic Flushed-Log Recycling

`PeerTuning::wal_recycle_after_bytes` opts into automatic recycling after a logical
WAL growth threshold (1 byte through `u64::MAX`). The default `None` leaves trimming
manual. Ready processing and host ticks attempt a trim at settled boundaries;
pending application work, recovery, and shutdown defer it. Outstanding quorum
reads do not: a replacement leaves the applied position and every read
confirmation as they were, so a peer that always has a read in flight still
recycles. Hosts
must still report genuinely durable application state with `set_flushed_index`.
The trim cannot pass that floor or `replication_retention_index()`. Silent
replicas continue to protect their history unless their configured inactivity
window expires. Without a safe forward boundary, recycling waits.

Each successful checkpoint replacement resets the growth budget to its new logical
length, including retained entries. A large retained suffix therefore does not
cause rewrites every idle poll. Reopening counts the existing logical WAL toward
the threshold; changing or disabling this tuning on reopen changes no wire format.
Zero-filled spare capacity is not charged. A marker trim does not satisfy the
separate byte policy for capturing real application images.

This policy is not a disk quota. With either layout, recycling still
rewrites the retained suffix through atomic checkpoint replacement, with its
normal durability barrier and directory sync. It can block the worker performing
Ready or tick work. Single-file journals retain their 512 MiB logical limit;
segmented journals have the bounds described above. Hosts must drive progress,
release completed reads, and supply durable floors early enough.
A threshold above a layout's capacity cannot trigger before that capacity is
reached; setting a larger budget never enlarges the underlying journal.
A returning replica below the trimmed boundary still needs a real application
checkpoint when `snapshot_wanted()` is raised. Replacement I/O failure fences the
peer and returns an error rather than returning that Ready's outbound packets.

## Reserving disk ahead of the log (opt-in, Linux)

`PeerTuning::wal_preallocate_bytes` (4 KiB through 512 MiB, default `None`) makes the
journal call `fallocate` with `KEEP_SIZE` ahead of its logical end, in chunks of at
least that size, so appends write into blocks that are already allocated. The file's
length stays the logical length of the log, so recovery, `persisted_wal_bytes()` and
the WAL bound are unchanged, and a filesystem that cannot reserve space only loses the
benefit. The reserved space is disk the file holds beyond its length, per open peer,
until a checkpoint replaces the WAL; on other platforms the setting is ignored.

Measure it before turning it on. On the one disk this was tried on, ext4 on a virtual
disk, 256-byte single-voter writes at 8 interleaved rounds showed no gain: the median
write took 2.78 ms with the setting off, 2.97 ms with 1 MiB and 2.90 ms with 16 MiB,
inside the noise of a shared machine. Appends still extend the file's length, so each
`fsync` still has to commit that change. A filesystem or device where allocating blocks
is the expensive part may behave differently.

## Prewriting WAL space with zeros

`PeerTuning::wal_zero_fill_bytes` opts into a zero-filled tail for new WALs
and checkpoint replacements on Unix. It accepts 4 KiB through 512 MiB and
defaults to `None`. The journal writes and syncs zeros ahead of its logical
end, then overwrites that space with records. Opening an existing WAL
preserves its layout until a checkpoint replaces it.

Choosing the extent. A refill writes and syncs a whole extent, so it shows in the
tail of the write latency, not in the median. Measured on one ext4 virtual disk that was
shared with other work, so treat the figures as a shape rather than a promise:

- Three voters in separate processes, 4 KiB writes: median throughput rose about
  1.3 times with a 1 MiB extent and about 1.27 times with 4 MiB, and the median exchange
  latency fell in every round, with no change in allocations.
- One voter, 4 KiB writes, 4000 writes: the median write was 1.9 to 2.6 times faster
  with a 4 MiB extent, and its p99 was no worse than the original layout. A 1 MiB extent
  refilled four times as often and its p99 was several times worse in two of the three rounds that recorded both tails.

An extent of 4 MiB or more kept the tail in line with the original layout in these runs;
1 MiB and smaller raised it. Run the ignored `zero_fill_write_latency_ab` test with
`AB_EXTENT`, `AB_PAYLOAD`, `AB_WRITES` and `AB_DIR` set to a directory on the disk you will
use, and compare the p99 and maximum lines as well as the median.

Set `MATRIXRAFT_BENCH_WAL_ZERO_FILL_BYTES=4194304` for a 4 MiB extent in the
process write benchmark. Leave the variable unset for the default layout.
Keep compact commit watermarks disabled in both runs when comparing the
layouts. Measure bytes written and syncs when an extent is filled as well as
steady-state latency. The benchmark's logical WAL growth excludes the
zero-filled tail and does not count the extra writes used to fill it.

## Compact commit watermarks

`PeerTuning::compact_commit_watermarks` enables fixed 24-byte commit-only
records in ordinary WALs. It defaults to off. Entry batches, election state,
and zero-tail WALs use the existing encoding. A compact record advances the
commit index while preserving the term and vote. It uses the same durability
ordering as the existing commit-only record.

Upgrade every runtime and WAL reader that opens the affected files before
enabling the option. Disabling it switches subsequent writes to the existing
format. Before downgrading, disable compact writes and verify that a completed
checkpoint has rewritten each affected WAL in the existing format.

Set `MATRIXRAFT_BENCH_COMPACT_WATERMARKS=1` to enable compact records in the
five-voter SSH write benchmark and the two-quorum comparison.

## Replica progress and failure cause

On a leader, `replica_progress()` lists every other member with its role, the
highest position it is known to hold, how many entries it is behind, whether it
is being probed, replicated to, or sent a checkpoint, and whether it has answered
recently. It returns an empty list elsewhere.

An error in journal, application, or replication work fences the peer until it is
reopened. `failure()` returns the first such cause, and later calls include it in
their error.

## Durable read leases

Linux hosts with suspend-aware elapsed clocks can opt into read leases by
calling `DurablePeer::begin_read_lease`. Use this only when each voter's
elapsed clock rate stays within 25% of real time, including during host or
virtual machine pauses. Hosts without that guarantee can use `begin_read`
for fresh quorum confirmation.

Send the returned grant packets and drive normal Ready processing and replies.
Call `read_lease_position` for each read. A returned position means the
current-term lease has matching durable grants from a majority and the local
application has reached the commit position. Read an application view at or
beyond that position. If the method returns no position, use a fresh quorum
read or retry acquisition. Requests allow holds from 1 millisecond to 1 second.
The leader deadline is half the requested hold from the start of acquisition.
Reads can continue under the last confirmed deadline while a renewal is
pending. Only a confirmed renewal can extend that deadline.

Only data leaders serve lease reads. A voting witness can grant the election
fence. A nonvoting witness or learner cannot count toward the grant quorum.
Joint configurations use fresh quorum reads. A leader waits for its local
grant to expire before proposing a membership change. The granting voters
also defer competing votes and forced campaigns until their grants expire.

The first grant syncs a marker beside each granting peer's WAL. Keep the marker
with the WAL on restart or when moving storage. On reopen, the peer observes a
one-second election quarantine before granting again. Quiesce any lease
users and let outstanding grants expire before moving to a runtime that
does not understand the marker or grant packets. Upgrade the voters before
enabling host-side acquisition.

Run `three_voter_read_lease_measurements` to measure the first grant exchange
and 512 subsequent reads. Set `MATRIXRAFT_BENCH_SUSTAIN_LEASE_READS=1` to pace
the reads at 2 ms intervals and delay delivery of each of four renewals while
25 reads run under the previously confirmed deadline.
On Linux, set `MATRIXRAFT_BENCH_LEASE_ROCKSDB_LIB` to the absolute path of an
installed RocksDB shared library to read a seeded key from RocksDB. The
benchmark opens and seeds the database before timing. With the variable
unset, reads use the in-memory application value.
Set `MATRIXRAFT_BENCH_LEASE_HTTP=1` to use the benchmark's HTTP/JSON read
endpoint. The ignored `external_lease_http_read_measurements` test runs the
same client against an already seeded endpoint specified as
`MATRIXRAFT_BENCH_LEASE_HTTP_TARGET=host:port`.
Set `MATRIXRAFT_BENCH_HTTP_READ_VOTERS=5` to run the same fixture with five
voter processes. The default is three.

Set `MATRIXRAFT_BENCH_HTTP_FRESH_READS=1` with the HTTP mode to require a
fresh quorum for each read. The same client, application storage, and pacing
options apply. The benchmark pipelines follower exchanges, allows the next
read to start after quorum confirmation, and reports a separate drain boundary
for outstanding replies. No read lease is acquired in this mode.

## Measuring durable writes across local processes

To inspect durable writes across separate local processes, run:

```sh
cargo test --locked --features peer-runtime --test peer_process_transport \
  independent_tcp_voters_commit_and_recover_after_process_restart -- --nocapture
```

Each row describes one proposal and receive batching configuration. WAL
amplification sums logical file growth across peers. Replication amplification
sums encoded Raft packet sizes before test transport framing. Both divide by
the bytes submitted to the leader once. Allocation totals count allocation
and reallocation requests on peer threads during request handling, Ready
processing, and packet collection. The exchange timings include the loopback
test router and serial delivery, so use them for diagnostics.

When comparing WAL amplification, identify which files each counter covers.
MatrixRaft counts framed records in the peer WAL, including state-only records.
The baseline adapter samples growth of consensus segment files. If the baseline
stores consensus metadata in separate files, segment growth omits that traffic.
File length samples also omit rewrites that replace a file with one of the same
size. Application database logs and device write amplification require their
own measurements.

The ignored `three_voter_write_failover_measurements` and
`five_voter_write_failover_measurements` process tests write 256 entries
before stopping the leader. They probe the survivors with a write every
100 ms until one acknowledges, and report the time from the stop request to
that acknowledgment alongside shutdown time and probe attempts. They measure
client p99 for another 256 writes with one voter down and time catch-up from
the restart request until that voter reports all writes applied. Both verify
the full payload history afterward. Set
`MATRIXRAFT_BENCH_ELECTION_TICK_MS=200` to use 200 ms ticks instead of the
default 100 ms, with the same nominal 1 s election and 200 ms heartbeat
intervals.
Set `MATRIXRAFT_BENCH_PAYLOAD_BYTES` to a value from 1 to 4096 to vary the
command size in either test. The default is 4096 bytes.
Set `MATRIXRAFT_BENCH_DIRECT_ELECTION=1` to have each tick exchange packets
over voter-to-voter connections during failover. The controller still
schedules ticks and probes. In direct mode, the first tick that produces
packets is observed after the exchange returns. With the default relay,
the controller observes the packets before forwarding them.
With direct election enabled, set `MATRIXRAFT_BENCH_REUSE_ELECTION_CONNECTIONS=1`
to probe the leader reported by a tick before closing its voter connections.
This measures a first write on existing connections.

Write latency phases cover the 256 post-election writes while the stopped voter
is offline. Set `MATRIXRAFT_BENCH_DEFER_COMMIT_BROADCAST=1` to defer standalone
commit notifications during the run. The fixture drives a heartbeat before the
crash and after the timed writes, so it can verify the replicas' applied logs.
WAL growth and optional allocation samples include that final heartbeat, and
the replication drain timestamp precedes the stopped voter's restart.
Set `MATRIXRAFT_BENCH_FAILOVER_BATCH_SIZE` from 1 to 16 to submit distinct
proposals together after the leader changes. The default is 1. The fixture
acknowledges each batch after all its proposals commit and reports latency
per batch. The last batch may be smaller. The first successful write probe
and the total of 256 post-election writes are independent of batch size.

Set `MATRIXRAFT_BENCH_SNAPSHOT_CATCHUP=1` to checkpoint on the replacement
leader before restarting the stopped voter. This run requires one snapshot
restore and verifies the same applied history afterward. During this catch-up,
the leader sends replication directly to the other voters. The benchmark
reports encoded Raft bytes for that window. Set
`MATRIXRAFT_BENCH_COMPRESSED_CHECKPOINT=1` as well to compress the application
payload with gzip in the benchmark. The benchmark keeps the raw payload when
gzip would enlarge it. This requires gzip on each voter. The benchmark reports
the checkpoint creation request duration separately from catch-up. Set
`MATRIXRAFT_BENCH_RANDOM_PAYLOADS=1` for reproducible high-entropy payloads.

Set `MATRIXRAFT_BENCH_FILE_CHECKPOINT=1` together with snapshot catch-up to
create a file-backed checkpoint and retain 16 subsequent writes in the log.
The restarted voter must restore the checkpoint once, replay the retained
writes, and match the full applied history.
Set `MATRIXRAFT_BENCH_CHECKPOINT_TAIL_WRITES` from 0 to 16 to use the same
number of post-checkpoint writes for either checkpoint type. The default
is 16 for file-backed checkpoints and 0 for in-memory checkpoints.

### Running the five-voter benchmark over SSH

Use a controller that can reach each voter over TCP and SSH. Preinstall the
matching release test binary on each MatrixRaft voter. The SSH launcher uses
Python 3 on the controller and on each voter. Use a fresh, writable benchmark
directory on each voter for each run, and keep it through the restart check.

For voter IDs 1 through 5, export the corresponding variables with that ID
substituted for `N`.

| Variable | Value |
| --- | --- |
| `MATRIXRAFT_BENCH_VOTER_N_SSH` | Authorized SSH destination with key-based authentication |
| `MATRIXRAFT_BENCH_VOTER_N_ADDR` | Numeric IP address and TCP port reachable by the controller and all voters |
| `MATRIXRAFT_BENCH_VOTER_N_BIN` | Absolute path to the executable on the voter |
| `MATRIXRAFT_BENCH_VOTER_N_DIR` | Absolute path to the voter-local benchmark directory |
| `MATRIXRAFT_BENCH_VOTER_N_ALLOC_PRELOAD` | Voter-local allocator probe library path, when measuring process allocations |

```sh
export MATRIXRAFT_BENCH_PEER_LAUNCHER="$PWD/scripts/launch_benchmark_voter.py"
export MATRIXRAFT_BENCH_SUPERVISE_PEERS=1 MATRIXRAFT_BENCH_DIRECT_WRITES=1
export MATRIXRAFT_BENCH_EARLY_SEND=1 MATRIXRAFT_BENCH_PROPOSALS=512
cargo test --release --features peer-runtime --test peer_process_transport \
  five_voter_single_key_write_measurements -- --ignored --nocapture
```

With early dispatch enabled, set `MATRIXRAFT_BENCH_EARLY_QUORUM_ONLY=1` to
send before the leader's WAL barrier to the lowest voter IDs needed alongside
the leader for a quorum. The benchmark dispatches the other packets after
Ready processing. Use this for latency comparisons where voter IDs identify
the faster links.

Direct-write runs report latency percentiles for initial leader Ready
processing, time from initial Ready completion to the local commit reply, and
the rest of the client round trip. Each phase is ranked independently across
the same samples. To inspect all phases for a single end-to-end percentile,
use the corresponding `quorum_latency_component` row. Direct write runs also
report the first quorum completion and percentiles for the subsequent sets.
The overall percentiles still include the first set.

Set `MATRIXRAFT_BENCH_PAYLOAD_BYTES` to choose the payload size in bytes for the
five-voter single-key, coalesced, and grouped write runs. The default is 4096.
Use the same payload size in the baseline adapter when comparing amplification.
For `five_voter_coalesced_write_measurements`, set
`MATRIXRAFT_BENCH_WRITE_SETS` to choose between 1 and 256 sets of 16 independent
writes. The default is 32 sets. The benchmark compares the complete applied
history on each voter before and after restarting every voter.
Direct write runs establish voter connections with a heartbeat before measuring
write latency and process allocations.
The write workload reports completed proposals per second across the entire
submission loop, including each exchange's remaining replication after quorum
confirmation. This rate excludes voter startup, connection warmup, and recovery
verification.
With parallel dispatch enabled, set `MATRIXRAFT_BENCH_OVERLAP_WRITE_REPLIES=1`
to carry a bounded number of pending voter replies between write sets. The
mode uses one inflight append per voter to match the benchmark's request/reply
workers. The submission rate ends before the final drain. Replication and allocation totals
include the drain, and the benchmark still verifies every voter after restart.

`DurablePeer::set_deferred_commit_broadcast(true)` lets the leader publish
ordinary commit updates on subsequent appends or heartbeats. It may delay
follower application until the next heartbeat, so the host must continue
driving ticks during idle periods. Use
`MATRIXRAFT_BENCH_DEFER_COMMIT_BROADCAST=1` to measure this option in direct
write or leadership transfer runs. A final heartbeat runs outside the timed
workload, before verifying the followers' applied history.

Run `five_voter_read_index_measurements` to measure 2,048 quorum reads with
direct voter traffic. Set `MATRIXRAFT_BENCH_READ_SET_WIDTH` to `1` or `16` and
enable `MATRIXRAFT_BENCH_EARLY_SEND` for parallel voter dispatch. The benchmark
checks that reads wait for quorum confirmation and that they leave the WAL
unchanged. It reports the full read-set exchange latency and voter traffic.
The `read_quorum_p99_us` line measures leader-side time from Ready processing
until every read in the set is confirmed, before the remaining replies drain.
The `read_client_p99_us` line measures the client round trip to that confirmation.
The controller drains each exchange before submitting the next set.

Run `five_voter_leader_transfer_measurements` to rotate leadership between
five live voters. Set `MATRIXRAFT_BENCH_TRANSFER_ROUNDS` to select 1–256
rounds. The default is 32. Each round commits eight writes before requesting the
handoff. Use `MATRIXRAFT_BENCH_TRANSFER_SERIAL_WRITES=1` to submit those writes
one at a time. The benchmark measures until the first write is acknowledged by
the new leader.
The old leader drives the handoff exchange directly with its peers.
Set `MATRIXRAFT_BENCH_TRANSFER_TARGET_DRIVES=1` to pass the handoff message
to the caught-up target and let it drive the election from its own connections.
With target-driven handoffs, set `MATRIXRAFT_BENCH_TRANSFER_EARLY_PROBE=1`
to submit the first write before processing the Ready from the winning vote.
The election entry and probe can share a durability barrier. The target
acknowledges the probe after its log position is applied, and the exchange
timing and traffic include the probe.
The benchmark verifies that the old leader rejects a post-transfer write and
that every voter recovers the complete history after restart.
The `transfer_tail_exchange_us` line breaks down the p99 sample into the
handoff exchange, connection turnover, and first write acknowledgment. Its
`target_observed_us` field measures from Ready processing until the voter
driving the exchange sees the target's leader ID.
The workload also reports WAL growth and, when allocation sampling is enabled,
voter allocations across the write and transfer rounds.

Set `MATRIXRAFT_BENCH_LEARNER_BOOTSTRAP=1` and run
`four_voter_learner_promotion_measurements` to start three voters and add a
fourth through a file-backed checkpoint. Run
`six_voter_learner_promotion_measurements` to start five voters and add a sixth
using the same fixture. Both benchmarks measure catch-up and promotion, then
verify the final voter configuration and applied data after restart. They report
the learner's application restore duration and completion timestamp, plus the
time from restore to locally applied stable membership. Compare timestamps from
the learner and the controller only when the processes share a clock. With
`MATRIXRAFT_BENCH_DIRECT_LEARNER=1`, set
`MATRIXRAFT_BENCH_EARLY_SEND=1` to dispatch peer exchanges in parallel. The
fixture releases those connections before the next voter drives Ready. Set
`MATRIXRAFT_BENCH_PERSISTENT_LEARNER_TCP=1` with direct learner mode to keep
connections between exchanges. Each voter still processes one request at a
time. The controller drains and closes the connections before its final write
and restart verification.

To exercise recovery in direct learner mode, use a file-backed checkpoint
larger than 1 MiB and set `MATRIXRAFT_BENCH_LEARNER_FRAGMENT_FAILURE=reported`
or `silent`. Both options drop the first full fragment at the sender before
the socket write. The reported case calls `report_unreachable` and checks
that the identical fragment is available before another tick. The silent case
waits for the regular retry.

For the baseline run, set each voter binary to its baseline server executable
and point each voter directory at fresh storage. Set
`BASELINE_RAFT_NATIVE_VOTER_HOSTS` to the five service hostnames or IPv4 addresses
in voter order. The adapter uses ports `19390 + 100 * voter_id` through that
value plus two. Supply the baseline executable paths and root expected by the
adapter on the controller, then run the same workload.

```sh
export BASELINE_RAFT_NATIVE_VOTER_LAUNCHER="$PWD/scripts/launch_benchmark_voter.py"
export BASELINE_RAFT_NATIVE_WAL_SCANNER="$PWD/scripts/sample_benchmark_wal.py"
bash scripts/baseline_raft_native_kvbench_adapter.sh \
  --workload single_key_writes --node-count 5 --iterations 512 \
  --batch-size 1 --payload-size-bytes 4096
```

The adapter defaults to a single latency report covering the full workload.
Set `MATRIXRAFT_BENCH_REMOTE_ALLOCATIONS=1` for both runs when the same probe
is available on all voters. The probe counts whole-process allocations.
Use workload-window packet captures on the voter network for a matched IP-byte
comparison. The MatrixRaft harness's encoded Raft packet sizes omit IP and TCP
overhead.

## Persisting many groups on one host

By default every `DurablePeer` owns its own WAL file and issues its own
`fsync` per Ready that needs one.

On Linux, create a `SharedWalDurability` for a dedicated local WAL filesystem
and pass clones of its `Arc` to `DurablePeer::set_shared_wal_durability`.
When the host drives those peers concurrently, one filesystem-wide `syncfs`
can make several Ready batches durable. If only one peer joins within the
collection window, the coordinator syncs that peer's WAL file. Peers wait for
the result before advancing persistence-dependent state. A sync error fails the batch and
subsequent batches on that coordinator. Checkpoint publication retains its
own file and directory syncs. Use Linux 5.8 or later for filesystem
writeback error reporting through `syncfs`.

The batching window trades latency for opportunities to share a barrier.
`SharedWalDurability::barriers()` counts actual sync attempts, while each
peer's WAL counter still counts its own durability requests.

A host with one driver thread can call `DurablePeer::process_ready_group`
with a bounded slice of peers and the coordinator. The call stages each
peer's ordinary Ready writes, then issues a shared filesystem sync without
waiting for the collection window. It resumes each peer after the barrier.
When only one peer reaches a durability barrier, the call syncs that peer's
WAL file directly.
The per-peer results retain input order and identify which peers can emit
packets or need recovery. The application and restore callbacks receive both
the group and node IDs. A driver can reuse the result vector across rounds
with `DurablePeer::process_ready_group_into`.

On Linux, run the Ready-processing benchmark on the filesystem you want to
measure. The positional arguments set the active group count and batch capacity.
The environment variables set the concurrent collection window and stagger
between worker starts, in microseconds.

```sh
MATRIXRAFT_BENCH_SHARED_WAL_WINDOW_US=500 \
  cargo run --release --features peer-runtime --example shared_wal_latency -- 4 8
MATRIXRAFT_BENCH_SHARED_WAL_WINDOW_US=500 MATRIXRAFT_BENCH_SHARED_WAL_STAGGER_US=200 \
  cargo run --release --features peer-runtime --example shared_wal_latency -- 4 8
```

Each run reports 128 rounds of one 4 KiB proposal per group. Compare sync
attempts and round latency across the independent, concurrent, and single-driver
rows. The single driver receives its groups together, so the stagger only
applies to the two threaded modes. When the number of groups exceeds capacity,
the single driver processes multiple slices per round.

To compare two quorums sharing the same five voter processes, build the
`peer_process_transport` test executable with `--release --features peer-runtime`
and configure the five SSH voters as described above. Put the same test
executable on every voter. Use two sets of empty voter directories on the
filesystem under test, one per mode. The test restarts voters using their
existing directories to verify recovery, then changes the leader and verifies
that a lagging voter catches up.

Run the executable on the controller with parallel delivery enabled. Use
`MATRIXRAFT_BENCH_INDEPENDENT_QUORUM_WALS=1` for the independent run and leave
that variable unset for the shared run.

```sh
export MATRIXRAFT_BENCH_PEER_LAUNCHER="$PWD/scripts/launch_benchmark_voter.py"
MATRIXRAFT_BENCH_SUPERVISE_PEERS=1 MATRIXRAFT_BENCH_PARALLEL_QUORUM_DELIVERY=1 \
  "$controller_executable" --exact shared_processes::five_voter_shared_quorum_measurements \
  --ignored --nocapture
```

Set `MATRIXRAFT_BENCH_SPARSE_QUORUM_WRITES=1` to write to only one group
during the timed rounds. Both groups still participate in the recovery checks. Set
`MATRIXRAFT_BENCH_SHARED_QUORUM_ROUNDS` for 1 through 128 rounds, with 16 as the
default. Use 128 rounds to compare round p99 without making it the maximum
sample by definition.

The controller measures proposal replies and the time until each round's packet
delivery settles. Voter Ready time is summed across all voters, including work
they perform concurrently. Reported Raft bytes count encoded packets carried
through the controller. Voter allocation counters cover request handling
through Ready processing and packet collection, before reply serialization.
The controller checks the full applied history outside the timed rounds.

A micro-benchmark of the filesystem call alone (not of `DurablePeer` end to end)
measured the cost of making one 340-byte record per group durable, per round, on one
ext4 disk with 16 CPUs, median of six interleaved repetitions:

| groups | one thread, one file each | one thread per file | one shared file, one `fsync` |
| --- | --- | --- | --- |
| 1 | 2.9 ms | 2.9 ms | 2.8 ms |
| 4 | 11.3 ms | 3.4 ms | 3.1 ms |
| 16 | 70.3 ms | 10.8 ms | 4.9 ms |
| 64 | 271 ms | 14.1 ms | 5.3 ms |

One thread working through the groups in turn is linear in the group count, about
4 ms per group here. Giving each group's `process_ready` its own thread brought 64
groups from 271 ms to 14 ms, because the filesystem coalesces concurrent `fsync`s of
different files into one journal commit. Sharing a single WAL file across groups, which
this library does not do, added a further 2.6x at 64 groups and about 1.1x at four or
fewer. A `DurablePeer` is `Send` and independent of every other peer, so a host can run
`process_ready` for different groups on different threads with no library support;
each peer still needs one thread at a time, because `process_ready` takes `&mut self`.

Treat the figures as a shape rather than a promise. They come from one disk, a
filesystem that coalesces concurrent `fsync`s (others, and some devices, may not), the
`fsync` call alone with no consensus work or contention, and a machine shared with
other builds. Measure your own storage with `persisted_wal_barriers()` and wall-clock
time around `process_ready` before relying on the ratios.

## Reading the fsync cost

`persisted_wal_barriers()` is the number of durability barriers (`fsync`s of the
WAL) the peer has issued since it was opened, and `persisted_wal_records()` the
number of records written to the current WAL file. A write costs one barrier
however many records it needs, so the first is the figure to watch: it grows by one
per Ready that carries entries or changes the term or vote, and not at all for a
Ready that only advances the commit index. A checkpoint replaces the WAL file; it
counts the replacement's sync as one more barrier, so the barrier count never goes
backwards, while the record count starts again with the new file. Neither value is
persisted, and a failed peer refuses both, as `persisted_wal_bytes()` does.

## Sending a leader's packets before its fsync

A leader's append and heartbeat packets do not depend on its own copy of the
Ready being durable: the core counts the leader's entry toward a quorum only after
`process_ready` reports it persisted. `DurablePeer::set_early_packet_sink` installs
a sink that receives those packets as soon as the Ready is taken, before the
journal write and fsync, so replication to the followers overlaps the leader's own
fsync instead of waiting behind it.

Use `DurablePeer::set_early_packet_sink_for_voters` to overlap replication
to selected voters only. Other destinations' packets are returned after
Ready processing. The filtered sink also leaves a packet in the returned
batch when an earlier packet to the same destination is already queued there.

Every packet that depends on the Ready being durable is still returned by
`process_ready` after the sync: every packet a non-leader produces, and every
acknowledgment. A packet given to the sink is not also returned. With no sink
installed every packet is returned after the sync, as before.

The sink runs on the thread that drives `process_ready` and must not block on it. If
it returns an error the peer stops like any other persistence failure. A leader
that crashes after sending but before syncing has only sent entries it never
counted, so the followers' copies are the ones the next leader reconciles.

## Heartbeat commit bounds

Heartbeat packets cannot advance commit beyond the receiving peer's local log.
The boundary includes entries already received and awaiting persistence. A packet
with a larger commit position is rejected before entering the consensus core,
changing term, or writing durable state. A later valid packet can still proceed.

Raft requires durable term, vote and log state for each voter identity. Losing a
voter's storage does not authorize starting an empty voter under the same ID.
Keep the old process fenced and preserve its remaining files. The fixed-membership
runtime does not provide a new-identity replacement or membership-change workflow.
Rejecting an inconsistent heartbeat prevents a core panic; it does not reconstruct
lost votes or make identity reuse safe.


## Opt-in durable membership

New groups may use `DurablePeer::open_with_membership(options, permitted)`.
Supply the same sorted inventory of at most 64 nonzero unique IDs to every peer,
including all bootstrap voters and future learners. Bootstrap and committed voter
sets may use the full inventory, up to 64 voters. Upgrade every peer and recovery
reader before exceeding seven voters. The accepted member count increases without
changing packet or journal encodings; older readers retain their smaller limit.
The inventory, bootstrap voters, group and local ID are bound into
every binary protobuf WAL record. Keep these options unchanged on every reopen.
This API does not migrate an existing fixed-membership WAL. Fixed-mode readers,
older runtimes and a changed inventory refuse membership-enabled history.

Before ticking, campaigning or delivering packets to any newly opened instance,
call the appropriate `process_ready` variant successfully. This restores its
checkpoint and replays committed configuration entries before it can vote.
`membership()` reports the last applied configuration; inspect it only after this
initial recovery. Configuration entries are applied internally and do not reach
the application's normal-entry callback.

Applications must authenticate and route packets for the whole permitted
inventory. An inventory entry is permission to join, not a vote. A fresh identity
outside the bootstrap voter set cannot campaign until promoted. Serialize all
operations on the application worker and use this replacement sequence:

1. Fence the failed process and preserve its durable files. Start the replacement
   with a distinct permitted ID and new storage, then drain its initial recovery.
2. The leader proposes `MembershipChange::AddLearner(id)`. Wait for the returned
   position to apply; proposal acceptance alone does not acknowledge commitment.
3. If `membership_checkpoint_needed()` is true, publish a fresh application
   checkpoint at the current applied position. A compacted image predating the
   learner cannot seed that learner. A staged capture retains its capture-time
   configuration and can therefore still require a newer checkpoint.
4. Transport packets until the learner catches up. `Promote(id)` refuses a
   learner whose matched position is below the leader's commit. Promotion enters
   explicit joint consensus; both old and new majorities must acknowledge writes.
5. After the joint entry applies, propose `LeaveJoint` and wait for it to apply.
   Remove the old voter with `Remove(old_id)`, wait for that joint entry to apply,
   then commit another `LeaveJoint`. Removing a learner needs no joint phase.

Only one configuration proposal may be pending. While joint, only `LeaveJoint`
is admitted. The last voter cannot be removed, and promotion beyond 64 voters
is refused. A leader removed from both voter sets steps down and refuses writes
and campaigns. Every applied configuration invalidates outstanding read tokens;
start a fresh quorum-confirmed read under the new membership.

`propose_membership_auto(change)` offers the same admission and catch-up checks
but lets the elected leader append the joint exit automatically. Promotion and
voter removal still pass through both-majority joint consensus; adding or removing
a learner remains a single configuration entry. The returned position identifies
the initial change, not its final exit. Continue ticking, Ready processing, and
real packet delivery. First wait for the returned position to apply, then verify
the requested membership with no outgoing voters; an empty outgoing set before
the initial entry applies does not acknowledge this request. While joint,
`membership().auto_leave` distinguishes automatic completion from a manual exit.
Automatic completion survives a new leader, journal replay, and checkpoints taken
during the transition. It can remain pending indefinitely without both majorities;
an elapsed host timeout never manufactures a vote. The existing manual API remains
unchanged. Upgrade every peer and recovery reader before opting in: older runtimes
reject automatic transition entries and automatic joint checkpoint metadata.

`MembershipChange::AddLearnerAuto(id)` commits a learner with durable promotion
intent. It uses the same permitted inventory and admission checks as `AddLearner`.
The elected leader schedules promotion after that learner has acknowledged the
committed log, application recovery has settled, proposal capacity is available,
and no configuration change or handoff is pending. Promotion and its automatic joint exit still require real
votes from both majorities. A timeout never promotes a disconnected learner.

`membership().automatic_learners` lists committed learners awaiting promotion.
Only one promotion is proposed at a time; the 64-identity inventory bounds voters. Intent
survives leadership changes, journal replay, inline and file checkpoints, and
staged captures installed after later membership changes. Removing a learner
cancels its intent. Ordinary `AddLearner` remains manual. Proposal acceptance
acknowledges neither catch-up nor promotion: wait for the addition to apply, then
verify that the learner is a voter and the outgoing voter set is empty. Continue
driving Ready, ticks, and transport while waiting.

Upgrade every peer and recovery reader before using automatic learners. Their
configuration entries carry a recognized intent context. Checkpoints preserve
the capture-time policy separately from application bytes in a canonical journal
field and extended snapshot packets, including fragmented transfers. Older
readers reject these extensions. The application payload and bootstrap inventory
are unchanged; a staged image cannot borrow a newer image's membership policy.

Checkpoint metadata preserves both voter sets and learners. Recovery applies
retained configuration entries in order, including after an older staged capture.
Tests exercise both-majority partitions, learner catch-up, leader removal,
restart during joint consensus, every complete WAL record prefix, and checkpoint
history across configuration changes. Run them in WSL with
`cargo test --locked --features peer-runtime --test peer_membership`.

This library API does not implement endpoint discovery, an administrative network
API, application catalog changes or automatic replacement. Applications must wire
those operations before offering membership changes to operators. Losing a
voter's durable state never makes reuse of its old identity safe.

### Witness Membership

Use `DurablePeer::open_with_roles` or `open_with_roles_and_tuning` to opt an entire
group into explicit replica roles. Pass `PeerRoles { local: PeerRole::Data,
bootstrap_witnesses: vec![3] }` on data replicas and select `PeerRole::Witness`
on witness replicas. Every peer must use the same bootstrap voter set, permitted
inventory, and bootstrap witness IDs, including spare identities that have not
joined yet. A spare witness selects its local witness role before its first open.
Role-aware groups use fenced packets and journal identities; ordinary constructors
and their existing packet and membership-policy formats remain unchanged.

Witnesses vote and durably acknowledge metadata entries but cannot campaign,
accept a leadership handoff, or lead quorum reads. Ordinary proposal payloads are
not sent to witnesses. Durable command payloads and configuration entries are
retained and replayed. Borrowed application batches and host-owned worker tasks
mark ordinary witness entries with `ApplicationEntry::is_metadata`; those entries
still carry application positions and must be consumed in order. Checkpoints
remain opaque application images and may contain the state needed by commands.

The leader normally prefers a data-replica majority for commitment. If that
majority is unavailable, real recent voter responses can enable witness counting
at the quorum-clock boundary. Continue driving ticks, Ready processing, and packet
delivery; neither a timer nor a receipt manufactures an acknowledgment.

`MembershipChange::AddWitness(id)` adds a permitted, unused witness identity as a
voter through explicit joint consensus. After its initial entry applies, complete
`LeaveJoint`; `propose_membership_auto` and its tracked variant schedule that exit
automatically. Tracked automatic membership completes only after the joint exit
and ordered application. Both old and new majorities remain necessary. The
64-voter limit includes witnesses, and each voter set must retain a data voter.

As with learner admission, a checkpoint predating the new member cannot seed it.
When `membership_checkpoint_needed()` becomes true, capture a fresh image after
the addition applies, then continue transport. Inline, fragmented, file-backed,
and staged captures retain their capture-time configuration and role policy.
`membership().witnesses` reports active witness replicas in the voter or learner
sets, including either side of a joint configuration.

Role history includes removed identities and survives checkpoint replacement,
flushed membership floors, log trimming, and restart. A removed witness can rejoin
as a witness, but cannot become a data learner or data voter. A retired data
identity cannot become a witness. Local storage roles are immutable: reopening a
journal under another local role or bootstrap role list is refused. Use a distinct
permitted identity and storage when replacing a replica with a different role.

### Witness Voting

To create a new role-aware group with data-only voting, set
`PeerTuning::bootstrap_witness_voting_disabled` on every peer. A data quorum can
then elect and commit without receiving witness responses. The bootstrap choice
is fenced in the immutable journal and packet identities. Keep the original
setting on every reopen, even after a later committed policy change. It cannot
be changed on existing storage or enabled through ordinary constructors.

`MembershipChange::SetWitnessVoting(false)` changes a role-aware group to
data-only voting while witnesses continue receiving metadata, commands, and
checkpoints. Use `propose_membership_auto` for automatic joint exit, or request
the initial change and `LeaveJoint` explicitly. The tracked automatic variant
acknowledges completion only after the exit and ordered application.

This is a committed group policy, not a process-local flag. Both old and new
majorities govern the transition. During joint membership, outgoing witnesses
retain their old votes; wait for an empty outgoing voter set before treating
them as excluded. `membership().witness_voting` reports the committed target,
and `membership().nonvoting_witnesses` lists witnesses assigned a nonvoting role.
The ordinary learner fields contain only data learners.

After joint exit, only data voters count toward elections, commit advancement,
quorum reads, and leader quorum checks. Witness acknowledgments still advance
their real replication progress and retention positions, but cannot replace a
missing data vote. New `AddWitness` requests follow the committed policy and join
as nonvoting replicas while voting is disabled. Nonvoting witnesses can be removed
with `Remove` without changing the data voting set.

`SetWitnessVoting(true)` restores active witnesses to voting through another
joint transition. Re-enabling requires capacity for every active witness under
the 64-voter limit. The permitted inventory also bounds nonvoting replicas. A group
without active witnesses can still record this policy for future joins. Repeating
a setting reconfirms it through consensus without changing replica identities.

The policy survives leader changes, checkpoint transfer, staged capture, flushed
floors, compaction, and restart. Upgrade every peer and recovery reader before
using it: policy-change entries and disabled-voting checkpoint metadata are
explicitly fenced from older formats. Unselected groups retain their original
packet and policy encodings.
