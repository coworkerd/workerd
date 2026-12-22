# Persistent SQLite on the threaded WAL connection

One child generation shares one inherited socket across its Homes, objects
and facets. The child and the node must both speak revision 6 in HELLO and
READY. Failure to negotiate leaves the generation unavailable. This private
connection does not define the storage or peer formats.

The existing length prefix is a little-endian u32 counting the bytes after
the prefix. Integers below are unsigned and little-endian. A string uses a
u16 byte count followed by that many bytes.

| Direction | Fields following the length |
| --- | --- |
| Child request | Type 12, request u64, binding u64, action u8, payload |
| Node reply | Type 9, same request, binding and action, status u8, result |
| Child abandons an incomplete open | Type 13, binding u64 |

Types are one byte. Each request or notification has a fresh id. Each database selection
has a fresh binding. The binding remains the same through admission,
settlement and checkpointing. It is distinct from the shipper open id and
from SQLite's attempt. All ids expire with the connection. A reply with
an unknown request or a different binding or action fails the connection.
Use the existing ACK status codes. Only a successful SELECT has result
bytes. The node must retain its original ledger across connection loss.

| Action | Request payload |
| --- | --- |
| 1 SELECT | Object name, namespace key and storage id as strings, local facet and parent as u32, facet name as a string |
| 2 PAGES | First one-based page u32 and a consecutive run of whole pages |
| 3 VERIFIED | Empty |
| 4 ATTACH | Shipper open id u64, frame count u32, 32-byte WAL header only when the count is nonzero |
| 5 PROPOSE | SQLite open and sequence as u64, page size, previous page count, final page count, first frame and frame count as u32, alarm presence u8 and only when present the due time u64 |
| 6 COMMITTED | Same SQLite open and sequence |
| 7 ROLLED_BACK | Same SQLite open and sequence |
| 8 RECOVERY_REQUIRED | Same SQLite open and sequence |
| 9 RECORD | Shipper open and commit as u64, page size and frame count as u32, 16 bytes of salts and rolling checksums from the last frame, all zero for a backfilled base |

PROPOSE carries the final alarm setter from the same SQLite transaction
on database zero. A one means the next eight bytes give Unix milliseconds
(zero for due now). A zero means no setter survives. Rollback to a savepoint
restores the earlier setter. Clearing an alarm removes the setter. Keep this
value with the original reservation through recovery and delivery, even
when the shipper batches commits or the child exits before MSG_ALARM.

The node resolves SELECT against its registered route and chooses the
database number, term and image. Neither side sends a filesystem path.
Before replying the node must have exclusive control of that slot and
installed any rebuilt file. An empty selection requires the absence of
the main file and WAL. The SELECT result has exactly 176 bytes.

| Offset | Result field |
| --- | --- |
| 0, 64 | Namespace and object ids, each 64 lowercase hex digits |
| 128 | Durable database number u32, zero only for the root |
| 132, 140 | Previous shipper open id and commit, each u64 |
| 148, 152, 156 | Page size, page count and frame count, each u32 |
| 160 | 16-byte recorded WAL boundary as in RECORD |

For a nonempty image the child reopens at the selected prefix under the
exclusive reservation. It sends PAGES on the pinned transaction in order,
skipping the lock page. A batch holds at most 256 KiB of page data, or 64
ordinary 4 KiB pages. The node verifies coverage and content against its
selected image before acknowledging VERIFIED. Only then may the kernel
clear the recovery fence. An empty selection goes straight to VERIFIED.
The child samples the WAL after recovery and checks the exact selected
boundary before constructing the shipper.

OPEN announces an unbound shipper. ATTACH joins it to the selection.
The node must match the registration, database, cursor and Home channel
before allowing service. Process ATTACH even if the Home has not yet
consumed OPENED. Do not require the Home to pump messages while a
synchronous hook is waiting. The connection thread continues to route
responses. An unsuccessful open after selection sends ABANDON. A bound
writer retains the existing CLOSED ordering after a confirmed SQLite close.

SQLite checks its local limit and calls PROPOSE just before publication.
In one turn on the durable log loop, the node reserves this attempt, checks
the live grant and replies. A refusal or loss of the only reply prevents
publication. A granted attempt has exactly one settlement. Actions 6–8
are one-way notifications. They precede any FRAMES on the same FIFO.
The control traffic per commit is a 59-byte proposal (67 with an alarm), a 23-byte reply and
a 38-byte settlement including length prefixes. A lost settlement cannot justify
refunding the reservation. Retire the writer and reconcile under exclusive
recovery. COMMITTED transfers the charge to the log. The ordinary FRAMES
and ACK exchange still controls client confirmation.

By default, a guarded `deleteAll()` holds the input gate until the node confirms the write.
A guarded clear drops the schema and reclaims the free list in the same
WAL transaction, including on databases without auto-vacuum. Page one
remains. An alarm preserved by the caller can grow the image again before
admission. The proposal reports the final page count. Refusing it restores
the earlier schema and pages. A partial clear that throws synchronously
stops the actor before it can commit or accept another write.

A guarded clear refuses a busy descendant. Without an owner, it also
refuses a stored descendant. With an owner, the Home stops the subtree
and requests a clear ticket before proposing the WAL write. The owner
confirms the deletion requests and settles the descendants before
granting the ticket. Child starts stay fenced through confirmation even
if the caller drops its promise. A refused parent write can therefore
leave descendants deleted. Repeating the clear also visits stored
descendants of an empty database.

The node checks RECORD against the confirmed tip and persists it before
responding. A full backfill sends another RECORD for the same commit
with zero frames before SQLite may truncate. Neither record is a vote.

## Live image reads

| Direction | Fields following the length |
| --- | --- |
| Node request | Type 10, shipper open u64, pin u64, first page u32, count u32 |
| Child reply | Type 14, same open, pin, first page and count, status u8, result |

The node uses increasing nonzero pin ids and one outstanding read per
open. A range of (0, 0) starts a read transaction and returns the commit
u64, page size u32 and page count u32. A positive count requests up to
128 KiB of consecutive one-based pages. The reply packs the page bytes
in order, omitting the SQLite lock page. Status zero means success.
A failed read returns a nonzero status and no result. A range of (1, 0)
releases the pin without a reply.

A newer pin replaces the old one. A late release cannot displace a newer
request. The child retires an idle pin after one confirmation timeout
since the last successful request. A reader delays both checkpoint RECORDs.
On release the writer retries any due checkpoint, even without a new write.
