------------------------ MODULE FelixTenantKeyRetire ------------------------
\* Retiring a tenant key version, as docs/tenant-key-retirement-design.md
\* describes it: every broker counts the keyrings on its disk by version (the
\* census) and reports the count; the control plane retires a version only
\* once every registered node not declared dead has a report that clears it.
\*
\* The control plane keeps each tenant's versions, the current one, the
\* tombstones, the key counter (`seq`) and the sequence at which each version
\* stopped being current (`sup`), one record per node id with its last
\* accepted census, the declared-dead storage ids, and one backup of all of
\* it that an import puts back. Version ids are random in Felix, so an import
\* never makes a later add reuse one: `nextIdx` is outside the store.
\*
\* Each disk has one shard directory per shard, a set of copies under
\* `.kept/`, and a frame copy's building directory, each holding at most one
\* keyring wrapped to one version (sets here, empty for none). It also holds
\* the broker's copy of the tenant keys (`keys`, `view`), its storage id and
\* the id it rotated from, and offloaded entries, each naming the version its
\* shard's keyring was wrapped to when it was uploaded, or none (`known`
\* false) for an entry from before the field. The object store is not
\* restored with the disk.
\*
\* A broker process makes keyrings (`open_new` as separate steps: pin, read
\* the key under the creation lock, store, record the change, drop the
\* handle), rewraps them, moves one into `.kept/` and copies one back, runs a
\* frame copy under the source's slot lock, refreshes its keys from the
\* control plane (a tenant's new key may fail to open), and takes a census:
\* start (taking the key sequence), visit each location, re-read the ones in
\* the change log, then under the exclusive creation lock read the counter
\* and the handle registry. It reports the census, and drops a retired
\* version after a complete census of its own, started after it saw the
\* retire, finds nothing under it (the salvage rule). It makes or rewraps a
\* tenant's keyrings only once an answer of this process applied for the
\* tenant, never from the key copy alone.
\*
\* Invariants, over every disk whose broker runs registered:
\*
\*   KeysKept    -- every keyring on it, any it is making, and every
\*                  offloaded entry of it is wrapped to a version its broker
\*                  holds or the control plane still has.
\*   RetireSafe  -- no keyring on it, none it is making, and no offloaded
\*                  entry of it is wrapped to a retired version, unless the
\*                  disk was restored from a backup that the control plane
\*                  could not have known about when it retired (`excused`):
\*                  that case is the salvage rule's, which KeysKept checks.
\*
\* `Removed` names the fences taken out; each configuration that removes one
\* must find a counterexample, or says why the fence is not needed alone.
\* `Fixes` names changes to the design this model found necessary.
\*
\* Not modelled: metadata replicas (a control-plane step is one atomic read
\* and write), a write of a broker's key copy that fails or lands late (`keys`
\* is both the keys in memory and the copy on disk, so an answer changes the
\* two in one step), the `tenant_key_retire` feature, failures of the census walk
\* other than the change log's bound, `.deleted/` and `.discarded/`, a node
\* with no storage id, a declare-dead of a running node, a backup restored
\* without its key copy or after a root rotation, and keyring copies in the
\* object store.

EXTENDS Naturals, FiniteSets, TLC

CONSTANTS
    Disks,          \* data directories
    NodeIds,        \* FELIX_NODE_ID values a disk can start under
    StorageIds,     \* storage ids, including ones a rotation can take
    NoSid,          \* no storage id
    T1, T2,         \* two tenants; T1 owns every shard
    Shards,
    MaxIdx1,        \* versions T1 may ever have
    MaxIdx2,        \* versions T2 may ever have; 0 leaves it uncreated
    KeyedDisks,     \* disks whose shards start with a keyring under T1's first version
    KeyFails,       \* tenants whose new key may fail to open on a broker
    UnsureDisks,    \* disks whose shards start with an offloaded entry naming no version
    StartLevel,     \* metadata level at the start: 66, 67 or 68
    MaxRestarts, MaxRestores, MaxDiskBackups, MaxImports, MaxCPBackups,
    MaxCreates, MaxKept, MaxCopies, MaxOffloads, MaxDeclares, MaxDeletes,
    MaxRenames,
    MaxRegs,        \* registrations in all
    MaxRereads,     \* census re-read rounds before it gives up as incomplete
    Fixes,          \* changes to the design the model needs, see FixNames
    Removed         \* fences taken out, see FenceNames

FenceNames == {
    "creation_lock",            \* open_new takes it shared; the census's last read takes it exclusive
    "registry",                 \* the census reads live handles' versions under that lock
    "seq_check",                \* a census taken before a version stopped being current does not clear it
    "behind",                   \* a tenant whose answer did not apply reports its own sequence
    "merge_copy",               \* the key copy keeps a version an answer leaves out
    "clear_on_register",        \* a registration clears the node's census
    "delete_refusal",           \* a record is not deleted while it could hold a retire back
    "clear_on_import",          \* an import clears every census
    "import_floor",             \* a report taken against keys from before an import is refused
    "keep_records",             \* an import keeps node records the backup lacks
    "dead_any_node_id",         \* a dead storage id is refused under any node id
    "dead_union",               \* an import keeps the union of both dead sets
    "live_key",                 \* open_new reads the live current key, not a pinned one
    "key_from_answer",          \* a keyring is made or rewrapped under a tenant's key only after an answer of this process applied for it
    "current_filter",           \* the report does not leave out the broker's current version
    "salvage_after_retire",     \* a retired version is dropped only after a census started after the retire was seen
    "salvage_keeps_unsure",     \* the salvage rule keeps every version of a tenant with an entry naming no version
    "change_counter",           \* keyring writes and renames go in a change log the census re-reads
    "counter_under_lock",       \* open_new records its change before it lets the creation lock go
    "counter_under_exclusive",  \* the census reads the counter under the exclusive lock
    "rotated_from",             \* a registration carries the storage id it rotated from
    "count_unsure",             \* an offloaded entry naming no version blocks its tenant
    "count_offloaded"           \* an offloaded entry blocks the version it names
}

FixNames == {
    "record_with_op",           \* a rename or keyring write and its change-log record are one step to the census
    "in_flight_wait",           \* a change is named in flight before it starts; the census's last look waits for it
    "delete_counts_current",    \* a record is not deleted while its census names any version
    "delete_needs_dead"         \* a record is deleted only after its node is declared dead
}

ASSUME Removed \subseteq FenceNames
ASSUME Fixes \subseteq FixNames
ASSUME StartLevel \in {66, 67, 68}
ASSUME NoSid \notin StorageIds

Has(f) == f \notin Removed
Fixed(f) == f \in Fixes

Tenants == {T1, T2}
ShardTenant(s) == T1
MaxIdx(t) == IF t = T1 THEN MaxIdx1 ELSE MaxIdx2
TenantVers(t) == {<<t, i>> : i \in 1..MaxIdx(t)}
V == TenantVers(T1) \cup TenantVers(T2)
\* `.kept/` and building directories stay empty when nothing moves or copies a
\* keyring there, so the walk skips them then.
LocKinds == {"dir"} \cup (IF MaxKept > 0 THEN {"kept"} ELSE {})
                    \cup (IF MaxCopies > 0 THEN {"build"} ELSE {})
Locs == {<<k, s>> : k \in LocKinds, s \in Shards}
Max(x, y) == IF x > y THEN x ELSE y

InitNid == CHOOSE f \in [Disks -> NodeIds] : \A d, e \in Disks : d /= e => f[d] /= f[e]
InitSid == CHOOSE f \in [Disks -> StorageIds] : \A d, e \in Disks : d /= e => f[d] /= f[e]

Budgets == {"restart", "restore", "dbak", "import", "cpbak", "create", "kept",
            "copy", "offload", "declare", "delete", "rename"}
Limit == [restart |-> MaxRestarts, restore |-> MaxRestores, dbak |-> MaxDiskBackups,
          import |-> MaxImports, cpbak |-> MaxCPBackups, create |-> MaxCreates,
          kept |-> MaxKept, copy |-> MaxCopies, offload |-> MaxOffloads,
          declare |-> MaxDeclares, delete |-> MaxDeletes, rename |-> MaxRenames]

NoRec == [on |-> FALSE, tok |-> 0, sid |-> NoSid, dead |-> FALSE, has |-> FALSE,
          seqT |-> [t \in Tenants |-> 0], older |-> {}, unsure |-> {}]
Cleared(r) == [r EXCEPT !.has = FALSE, !.seqT = [t \in Tenants |-> 0],
                        !.older = {}, !.unsure = {}]
CenIdle == [ph |-> "idle", todo |-> {}, seen |-> {}, unsure |-> {},
            seqT |-> [t \in Tenants |-> 0], ks |-> 0, retAt |-> {}, rr |-> 0]
MkIdle == [ph |-> "idle", v |-> {}]

VARIABLES
    \* control plane
    cpVers, cpCur, retired, sup, seq, floor, rec, deadSet, cpBak, level,
    \* outside the store: the next version id of each tenant
    nextIdx,
    \* each disk
    dir, kept, build, keys, view, sid, rotFrom, nid, off, dbak,
    \* each broker process
    run, token, lastSeq, tseq, ans, retSeen, cen, mk, registry, clog, pend,
    copying, msg, lastClean,
    \* ghosts and bounds
    fresh, excused, spent, regs, after

cpv == << cpVers, cpCur, retired, sup, seq, floor, rec, deadSet, cpBak, level, nextIdx >>
diskv == << dir, kept, build, keys, view, sid, rotFrom, nid, off, dbak >>
procv == << run, token, lastSeq, tseq, ans, retSeen, cen, mk, registry, clog, pend,
            copying, msg, lastClean >>
ghostv == << fresh, excused, spent, regs, after >>
vars == << cpv, diskv, procv, ghostv >>

Can(k) == spent[k] < Limit[k]
\* Actions a retire is recorded as coming after, for the witnesses.
Witnessed == {"import", "delete", "declare", "create", "kept", "copy", "offload", "restore"}
Use(k) == spent' = [spent EXCEPT ![k] = @ + 1]

Sealed == UNION {{<<t, i>> : i \in cpVers[t]} : t \in Tenants}
SupOf(v) == IF sup[v] = 0 THEN 1 ELSE sup[v]
DeadSid(s) == \E p \in deadSet : p[2] = s

Stored(d) == UNION {dir[d][s] \cup kept[d][s] \cup build[d][s] : s \in Shards}
Making(d) == UNION {IF mk[d][s].ph \in {"pinned", "keyed"} THEN mk[d][s].v ELSE {} : s \in Shards}
OffVers(d) == UNION {{e.v : e \in off[d][s]} : s \in Shards}
ViewVers(vw) == {<<t, vw[t]>> : t \in {u \in Tenants : vw[u] > 0}}
OnDisk(d) == Stored(d)
\* The control plane cannot tell this disk apart from a dead one.
Tracked(d) == ~DeadSid(sid[d]) /\ ~DeadSid(rotFrom[d])

Up(d) == run[d] /\ token[d] > 0
Holders(d) == {s \in Shards : mk[d][s].ph = "keyed"}
SlotFree(d, s) == mk[d][s].ph \in {"idle", "pinned", "open"} /\ s \notin copying[d]

VersAt(d, l) ==
    CASE l[1] = "dir" -> dir[d][l[2]]
      [] l[1] = "kept" -> kept[d][l[2]]
      [] OTHER -> build[d][l[2]]
\* A shard directory holds its offload manifest, read with its keyring.
VisitVers(d, l) ==
    VersAt(d, l) \cup
        (IF l[1] = "dir" /\ Has("count_offloaded")
         THEN {e.v : e \in {x \in off[d][l[2]] : x.known}} ELSE {})
VisitUnsure(d, l) ==
    IF l[1] = "dir" /\ Has("count_unsure") /\ \E e \in off[d][l[2]] : ~e.known
    THEN {ShardTenant(l[2])} ELSE {}

\* The change log holds what changed since the running census started.
Logged(d, ls) == IF cen[d].ph = "idle" THEN {} ELSE clog[d] \cup ls

\* A keyring write that can change a wrap, or a rename of a directory holding
\* one, recorded after it completes: as a later step (`pend`), or with the
\* write under `record_with_op`. Under `in_flight_wait` (`census::Change`)
\* `pend` is the change named in flight from before the operation until its
\* record. Naming it before the write adds nothing here: the census's last
\* look cannot fall in between, and a walk reading the old state there reads
\* what it would have read before the change began.
Note(d, ls) ==
    IF ~Has("change_counter") THEN UNCHANGED << clog, pend >>
    ELSE IF Fixed("record_with_op")
         THEN /\ clog' = [clog EXCEPT ![d] = Logged(d, ls)]
              /\ UNCHANGED pend
         ELSE /\ pend' = [pend EXCEPT ![d] = @ \cup ls]
              /\ UNCHANGED clog

-----------------------------------------------------------------------------
\* The control plane.

Init ==
    /\ cpVers = [t \in Tenants |-> IF t = T1 THEN {1} ELSE {}]
    /\ cpCur = [t \in Tenants |-> IF t = T1 THEN 1 ELSE 0]
    /\ retired = {}
    /\ sup = [v \in V |-> 0]
    /\ seq = IF StartLevel >= 67 THEN 1 ELSE 0
    /\ floor = 0
    /\ rec = [n \in NodeIds |-> NoRec]
    /\ deadSet = {}
    /\ cpBak = {}
    /\ level = StartLevel
    /\ nextIdx = [t \in Tenants |-> IF t = T1 THEN 1 ELSE 0]
    /\ dir = [d \in Disks |-> [s \in Shards |->
                IF d \in KeyedDisks THEN {<<ShardTenant(s), 1>>} ELSE {}]]
    /\ kept = [d \in Disks |-> [s \in Shards |-> {}]]
    /\ build = [d \in Disks |-> [s \in Shards |-> {}]]
    /\ keys = [d \in Disks |-> {<<T1, 1>>}]
    /\ view = [d \in Disks |-> [t \in Tenants |-> IF t = T1 THEN 1 ELSE 0]]
    /\ sid = InitSid
    /\ rotFrom = [d \in Disks |-> NoSid]
    /\ nid = InitNid
    /\ off = [d \in Disks |-> [s \in Shards |->
                IF d \in UnsureDisks THEN {[v |-> <<ShardTenant(s), 1>>, known |-> FALSE]} ELSE {}]]
    /\ dbak = [d \in Disks |-> {}]
    /\ run = [d \in Disks |-> FALSE]
    /\ token = [d \in Disks |-> 0]
    /\ lastSeq = [d \in Disks |-> 0]
    /\ tseq = [d \in Disks |-> [t \in Tenants |-> 0]]
    /\ ans = [d \in Disks |-> {}]
    /\ retSeen = [d \in Disks |-> {}]
    /\ cen = [d \in Disks |-> CenIdle]
    /\ mk = [d \in Disks |-> [s \in Shards |-> MkIdle]]
    /\ registry = [d \in Disks |-> {}]
    /\ clog = [d \in Disks |-> {}]
    /\ pend = [d \in Disks |-> {}]
    /\ copying = [d \in Disks |-> {}]
    /\ msg = [d \in Disks |-> {}]
    /\ lastClean = [d \in Disks |-> {}]
    \* No disk has registered yet, so the control plane has never heard of
    \* the keyrings it starts with: like a disk from somewhere else, only the
    \* salvage rule covers it until it registers.
    /\ fresh = [d \in Disks |-> TRUE]
    /\ excused = [d \in Disks |-> {}]
    /\ spent = [k \in Budgets |-> 0]
    /\ regs = 0
    /\ after = {}

\* Adding a version makes it current; the first one creates the tenant. Below
\* level 67 nothing records a sequence.
Rotate(t) ==
    /\ nextIdx[t] < MaxIdx(t)
    /\ LET i == nextIdx[t] + 1
           s2 == IF level >= 67 THEN seq + 1 ELSE seq
       IN /\ nextIdx' = [nextIdx EXCEPT ![t] = i]
          /\ cpVers' = [cpVers EXCEPT ![t] = @ \cup {i}]
          /\ cpCur' = [cpCur EXCEPT ![t] = i]
          /\ seq' = s2
          /\ sup' = IF cpCur[t] > 0 /\ level >= 67
                    THEN [sup EXCEPT ![<<t, cpCur[t]>>] = s2] ELSE sup
    /\ UNCHANGED << retired, floor, rec, deadSet, cpBak, level >>
    /\ UNCHANGED << diskv, procv, ghostv >>

RaiseLevel ==
    /\ level < 68
    /\ level' = level + 1
    \* The counter starts with level 67; a version that stopped being current
    \* before it counts as superseded at 1 (SupOf).
    /\ seq' = IF level = 66 THEN 1 ELSE seq
    /\ UNCHANGED << cpVers, cpCur, retired, sup, floor, rec, deadSet, cpBak, nextIdx >>
    /\ UNCHANGED << diskv, procv, ghostv >>

\* A census that clears version v for a retire.
Clears(r, v) ==
    /\ r.has
    /\ Has("seq_check") => r.seqT[v[1]] >= SupOf(v)
    /\ v \notin r.older
    /\ v[1] \notin r.unsure

Counted(n) == rec[n].on /\ ~rec[n].dead

Retire(t, i) ==
    LET v == <<t, i>> IN
    /\ level = 68
    /\ i \in cpVers[t]
    /\ i /= cpCur[t]
    /\ \E n \in NodeIds : Counted(n)
    /\ \A n \in NodeIds : Counted(n) => Clears(rec[n], v)
    /\ cpVers' = [cpVers EXCEPT ![t] = @ \ {i}]
    /\ retired' = retired \cup {v}
    /\ seq' = seq + 1
    \* A disk restored while its node was stopped: the control plane could not
    \* know, and the salvage rule is what saves it.
    /\ excused' = [d \in Disks |->
                    IF fresh[d] /\ Tracked(d) /\ v \in OnDisk(d)
                    THEN excused[d] \cup {v} ELSE excused[d]]
    /\ UNCHANGED << cpCur, sup, floor, rec, deadSet, cpBak, level, nextIdx >>
    /\ after' = after \cup {k \in Witnessed : spent[k] > 0}
    /\ UNCHANGED << diskv, procv, fresh, spent, regs >>

StoppedNode(n) == \A d \in Disks : nid[d] = n => ~run[d]

DeclareDead(n) ==
    /\ Can("declare")
    /\ rec[n].on /\ ~rec[n].dead
    /\ StoppedNode(n)
    /\ rec' = [rec EXCEPT ![n].dead = TRUE]
    /\ deadSet' = deadSet \cup {<<n, rec[n].sid>>}
    /\ Use("declare")
    /\ UNCHANGED << cpVers, cpCur, retired, sup, seq, floor, cpBak, level, nextIdx >>
    /\ UNCHANGED << diskv, procv, fresh, excused, regs, after >>

\* The census would block retiring a version: as first designed, a version
\* that is not current; with `delete_counts_current`, any version.
Blocks(n) ==
    \E t \in Tenants :
        \E i \in (IF Fixed("delete_counts_current") THEN cpVers[t] ELSE cpVers[t] \ {cpCur[t]}) :
            ~Clears(rec[n], <<t, i>>)

DeleteRecord(n) ==
    /\ Can("delete")
    /\ rec[n].on
    /\ StoppedNode(n)
    \* A census is a snapshot: the node can make a keyring after it, so only
    \* a declare-dead, which refuses the disk for good, makes a delete safe.
    /\ Has("delete_refusal") =>
        IF Fixed("delete_needs_dead") THEN rec[n].dead ELSE rec[n].dead \/ ~Blocks(n)
    /\ rec' = [rec EXCEPT ![n] = NoRec]
    /\ Use("delete")
    /\ UNCHANGED << cpVers, cpCur, retired, sup, seq, floor, deadSet, cpBak, level, nextIdx >>
    /\ UNCHANGED << diskv, procv, fresh, excused, regs, after >>

TakeCPBackup ==
    /\ Can("cpbak")
    /\ cpBak' = {[vers |-> cpVers, cur |-> cpCur, retired |-> retired, sup |-> sup,
                  seq |-> seq, rec |-> rec, dead |-> deadSet]}
    /\ Use("cpbak")
    /\ UNCHANGED << cpVers, cpCur, retired, sup, seq, floor, rec, deadSet, level, nextIdx >>
    /\ UNCHANGED << diskv, procv, fresh, excused, regs, after >>

Import ==
    /\ Can("import")
    /\ level >= 67
    /\ cpBak /= {}
    /\ LET b == CHOOSE x \in cpBak : TRUE
           s2 == Max(seq, b.seq) + 1
           Clr(r) == IF Has("clear_on_import") THEN Cleared(r) ELSE r
       IN /\ cpVers' = b.vers
          /\ cpCur' = b.cur
          /\ retired' = b.retired
          /\ sup' = b.sup
          /\ seq' = s2
          /\ floor' = IF Has("import_floor") THEN s2 ELSE floor
          /\ rec' = [n \in NodeIds |->
                      IF b.rec[n].on THEN Clr(b.rec[n])
                      ELSE IF Has("keep_records") /\ rec[n].on THEN Clr(rec[n])
                      ELSE NoRec]
          /\ deadSet' = IF Has("dead_union") THEN deadSet \cup b.dead ELSE b.dead
          \* A version the backup does not retire is no longer excused, so a
          \* later retire of it is checked again.
          /\ excused' = [d \in Disks |-> excused[d] \cap b.retired]
    /\ Use("import")
    /\ UNCHANGED << cpBak, level, nextIdx >>
    /\ UNCHANGED << diskv, procv, fresh, regs, after >>

-----------------------------------------------------------------------------
\* A broker and its disk.

Start(d) ==
    /\ ~run[d]
    /\ run' = [run EXCEPT ![d] = TRUE]
    /\ UNCHANGED << cpv, diskv, ghostv >>
    /\ UNCHANGED << token, lastSeq, tseq, ans, retSeen, cen, mk, registry, clog, pend,
                    copying, msg, lastClean >>

\* The same disk started under another FELIX_NODE_ID.
StartAs(d, n) ==
    /\ ~run[d]
    /\ Can("rename")
    /\ \A e \in Disks : nid[e] /= n
    /\ run' = [run EXCEPT ![d] = TRUE]
    /\ nid' = [nid EXCEPT ![d] = n]
    /\ Use("rename")
    /\ UNCHANGED << cpv, dir, kept, build, keys, view, sid, rotFrom, off, dbak >>
    /\ UNCHANGED << token, lastSeq, tseq, ans, retSeen, cen, mk, registry, clog, pend,
                    copying, msg, lastClean >>
    /\ UNCHANGED << fresh, excused, regs, after >>

\* A report already sent may still arrive.
Stop(d) ==
    /\ run[d]
    /\ Can("restart")
    /\ run' = [run EXCEPT ![d] = FALSE]
    /\ token' = [token EXCEPT ![d] = 0]
    /\ lastSeq' = [lastSeq EXCEPT ![d] = 0]
    /\ tseq' = [tseq EXCEPT ![d] = [t \in Tenants |-> 0]]
    /\ ans' = [ans EXCEPT ![d] = {}]
    /\ retSeen' = [retSeen EXCEPT ![d] = {}]
    /\ cen' = [cen EXCEPT ![d] = CenIdle]
    /\ mk' = [mk EXCEPT ![d] = [s \in Shards |-> MkIdle]]
    /\ registry' = [registry EXCEPT ![d] = {}]
    /\ clog' = [clog EXCEPT ![d] = {}]
    /\ pend' = [pend EXCEPT ![d] = {}]
    /\ copying' = [copying EXCEPT ![d] = {}]
    /\ Use("restart")
    /\ UNCHANGED << cpv, diskv, msg, lastClean, fresh, excused, regs, after >>

UsedSids == {sid[e] : e \in Disks} \cup {rotFrom[e] : e \in Disks}
            \cup {p[2] : p \in deadSet} \cup {rec[n].sid : n \in NodeIds}

TakeDiskBackup(d) ==
    /\ Can("dbak")
    /\ dbak' = [dbak EXCEPT ![d] = {[dir |-> dir[d], kept |-> kept[d], build |-> build[d],
                                     keys |-> keys[d], view |-> view[d]]}]
    /\ Use("dbak")
    /\ UNCHANGED << cpv, dir, kept, build, keys, view, sid, rotFrom, nid, off >>
    /\ UNCHANGED << procv, fresh, excused, regs, after >>

\* A whole-directory backup put back while the broker is stopped, with or
\* without the storage id rotation a start does when it finds an older copy.
Restore(d, rot) ==
    /\ ~run[d]
    /\ Can("restore")
    /\ dbak[d] /= {}
    /\ LET b == CHOOSE x \in dbak[d] : TRUE
           back == UNION {b.dir[s] \cup b.kept[s] \cup b.build[s] : s \in Shards}
       IN /\ dir' = [dir EXCEPT ![d] = b.dir]
          /\ kept' = [kept EXCEPT ![d] = b.kept]
          /\ build' = [build EXCEPT ![d] = b.build]
          /\ keys' = [keys EXCEPT ![d] = b.keys]
          /\ view' = [view EXCEPT ![d] = b.view]
          /\ excused' = [excused EXCEPT ![d] =
                          @ \cup (IF Tracked(d) THEN retired \cap back ELSE {})]
    /\ IF rot
       THEN \E s2 \in StorageIds \ UsedSids :
                /\ sid' = [sid EXCEPT ![d] = s2]
                /\ rotFrom' = [rotFrom EXCEPT ![d] = sid[d]]
       ELSE UNCHANGED << sid, rotFrom >>
    /\ fresh' = [fresh EXCEPT ![d] = TRUE]
    /\ Use("restore")
    /\ UNCHANGED << cpv, nid, off, dbak, procv, regs, after >>

Refused(d) ==
    \/ IF Has("dead_any_node_id") THEN DeadSid(sid[d]) ELSE <<nid[d], sid[d]>> \in deadSet
    \/ Has("rotated_from") /\ DeadSid(rotFrom[d])

\* Also again when the control plane no longer holds this registration.
Register(d) ==
    LET n == nid[d]
        r == rec[n]
    IN
    /\ run[d]
    /\ token[d] = 0 \/ r.tok /= token[d]
    /\ regs < MaxRegs
    /\ ~Refused(d)
    /\ rec' = [rec EXCEPT ![n] =
                IF r.on /\ ~Has("clear_on_register")
                THEN [r EXCEPT !.tok = regs + 1, !.sid = sid[d], !.dead = FALSE]
                ELSE [NoRec EXCEPT !.on = TRUE, !.tok = regs + 1, !.sid = sid[d]]]
    /\ token' = [token EXCEPT ![d] = regs + 1]
    /\ regs' = regs + 1
    /\ fresh' = [fresh EXCEPT ![d] = FALSE]
    /\ UNCHANGED << cpVers, cpCur, retired, sup, seq, floor, deadSet, cpBak, level, nextIdx >>
    /\ UNCHANGED << diskv, excused, spent, after >>
    /\ UNCHANGED << run, lastSeq, tseq, ans, retSeen, cen, mk, registry, clog, pend,
                    copying, msg, lastClean >>

\* One answer from GET /v1/encryption-keys. Each tenant is applied whole or
\* not at all; a tenant in F has a new key that does not open here.
Refresh(d) ==
    /\ Up(d)
    /\ \E F \in SUBSET KeyFails :
        LET ok == {t \in Tenants : t \notin F \/ view[d][t] = cpCur[t]}
            got == UNION {{<<t, i>> : i \in cpVers[t]} : t \in ok}
            gone == UNION {TenantVers(t) \ {<<t, i>> : i \in cpVers[t]} : t \in ok}
            ret == retired \cap UNION {TenantVers(t) : t \in ok}
            merged == IF Has("merge_copy") THEN keys[d] \cup got ELSE (keys[d] \ gone) \cup got
            \* Without the rule, a retired version goes on a census of an
            \* earlier process.
            early == IF ~Has("salvage_after_retire") /\ lastClean[d] /= {}
                     THEN ret \ (CHOOSE c \in lastClean[d] : TRUE) ELSE {}
        IN /\ view' = [view EXCEPT ![d] = [t \in Tenants |-> IF t \in ok THEN cpCur[t] ELSE view[d][t]]]
           /\ keys' = [keys EXCEPT ![d] = merged \ early]
           /\ retSeen' = [retSeen EXCEPT ![d] = @ \cup ret]
           /\ ans' = [ans EXCEPT ![d] = @ \cup ok]
           /\ IF level >= 67
              THEN /\ lastSeq' = [lastSeq EXCEPT ![d] = seq]
                   /\ tseq' = [tseq EXCEPT ![d] = [t \in Tenants |-> IF t \in ok THEN seq ELSE tseq[d][t]]]
              ELSE UNCHANGED << lastSeq, tseq >>
    /\ UNCHANGED << cpv, dir, kept, build, sid, rotFrom, nid, off, dbak >>
    /\ UNCHANGED << run, token, cen, mk, registry, clog, pend, copying, msg, lastClean >>
    /\ UNCHANGED ghostv

Send(d) ==
    /\ msg[d] /= {}
    /\ level >= 67
    /\ LET m == CHOOSE x \in msg[d] : TRUE
           ok == /\ rec[m.n].on
                 /\ rec[m.n].tok = m.tok
                 /\ rec[m.n].sid = m.sid
                 /\ m.ks <= seq
                 /\ \A t \in Tenants : m.seqT[t] <= seq
                 /\ Has("import_floor") => (m.ks >= floor /\ \A t \in Tenants : m.seqT[t] >= floor)
       IN rec' = IF ok
                 THEN [rec EXCEPT ![m.n] = [@ EXCEPT !.has = TRUE, !.seqT = m.seqT,
                                                     !.older = m.older, !.unsure = m.unsure]]
                 ELSE rec
    /\ msg' = [msg EXCEPT ![d] = {}]
    /\ UNCHANGED << cpVers, cpCur, retired, sup, seq, floor, deadSet, cpBak, level, nextIdx >>
    /\ UNCHANGED << diskv, ghostv >>
    /\ UNCHANGED << run, token, lastSeq, tseq, ans, retSeen, cen, mk, registry, clog, pend,
                    copying, lastClean >>

-----------------------------------------------------------------------------
\* Making a keyring (`KeyringSource::open_new`) in an empty shard directory.

\* Only with the pinned key: the key is taken long before the store.
MkPin(d, s) ==
    LET t == ShardTenant(s) IN
    /\ ~Has("live_key")
    /\ Up(d) /\ Can("create")
    /\ mk[d][s].ph = "idle" /\ dir[d][s] = {} /\ s \notin copying[d]
    /\ view[d][t] > 0
    /\ Has("key_from_answer") => t \in ans[d]
    /\ mk' = [mk EXCEPT ![d][s] = [ph |-> "pinned", v |-> {<<t, view[d][t]>>}]]
    /\ Use("create")
    /\ UNCHANGED << cpv, diskv, fresh, excused, regs, after >>
    /\ UNCHANGED << run, token, lastSeq, tseq, ans, retSeen, cen, registry, clog, pend,
                    copying, msg, lastClean >>

\* Takes the creation lock shared and reads the key. The census's last step
\* is atomic, so holding the lock is being in "keyed".
MkKey(d, s) ==
    LET t == ShardTenant(s) IN
    /\ Up(d)
    /\ dir[d][s] = {} /\ s \notin copying[d]
    /\ IF Has("live_key")
       THEN /\ mk[d][s].ph = "idle" /\ Can("create") /\ view[d][t] > 0
            /\ Has("key_from_answer") => t \in ans[d]
            /\ mk' = [mk EXCEPT ![d][s] = [ph |-> "keyed", v |-> {<<t, view[d][t]>>}]]
            /\ Use("create")
       ELSE /\ mk[d][s].ph = "pinned"
            /\ mk' = [mk EXCEPT ![d][s].ph = "keyed"]
            /\ UNCHANGED spent
    /\ UNCHANGED << cpv, diskv, fresh, excused, regs, after >>
    /\ UNCHANGED << run, token, lastSeq, tseq, ans, retSeen, cen, registry, clog, pend,
                    copying, msg, lastClean >>

\* Stores the keyring and publishes the handle under the lock. The change is
\* recorded under it too, or after it is let go.
MkStore(d, s) ==
    /\ mk[d][s].ph = "keyed"
    /\ dir' = [dir EXCEPT ![d][s] = mk[d][s].v]
    /\ registry' = IF Has("registry")
                   THEN [registry EXCEPT ![d] = @ \cup {<<s, x>> : x \in mk[d][s].v}]
                   ELSE registry
    /\ IF Has("counter_under_lock")
       THEN /\ mk' = [mk EXCEPT ![d][s].ph = "open"]
            /\ clog' = IF Has("change_counter")
                       THEN [clog EXCEPT ![d] = Logged(d, {<<"dir", s>>})] ELSE clog
       ELSE /\ mk' = [mk EXCEPT ![d][s].ph = "stored"]
            /\ UNCHANGED clog
    /\ UNCHANGED << cpv, kept, build, keys, view, sid, rotFrom, nid, off, dbak, ghostv >>
    /\ UNCHANGED << run, token, lastSeq, tseq, ans, retSeen, cen, pend, copying, msg, lastClean >>

\* open_new records the change before it returns the handle.
MkRecord(d, s) ==
    /\ mk[d][s].ph = "stored"
    /\ mk' = [mk EXCEPT ![d][s].ph = "open"]
    /\ clog' = IF Has("change_counter")
               THEN [clog EXCEPT ![d] = Logged(d, {<<"dir", s>>})] ELSE clog
    /\ UNCHANGED << cpv, diskv, ghostv >>
    /\ UNCHANGED << run, token, lastSeq, tseq, ans, retSeen, cen, registry, pend, copying,
                    msg, lastClean >>

MkDrop(d, s) ==
    /\ mk[d][s].ph = "open"
    /\ mk' = [mk EXCEPT ![d][s] = MkIdle]
    /\ registry' = [registry EXCEPT ![d] = {p \in @ : p[1] /= s}]
    /\ UNCHANGED << cpv, diskv, ghostv >>
    /\ UNCHANGED << run, token, lastSeq, tseq, ans, retSeen, cen, clog, pend, copying,
                    msg, lastClean >>

-----------------------------------------------------------------------------
\* Rewrapping, `.kept/`, frame copies and offloads. Each holds the shard's
\* slot lock for its length.

FlushPend(d) ==
    /\ pend[d] /= {}
    /\ clog' = [clog EXCEPT ![d] = Logged(d, pend[d])]
    /\ pend' = [pend EXCEPT ![d] = {}]
    /\ UNCHANGED << cpv, diskv, ghostv >>
    /\ UNCHANGED << run, token, lastSeq, tseq, ans, retSeen, cen, mk, registry, copying,
                    msg, lastClean >>

Cur(d, s) == <<ShardTenant(s), view[d][ShardTenant(s)]>>

RewrapDir(d, s) ==
    /\ Up(d) /\ SlotFree(d, s)
    /\ view[d][ShardTenant(s)] > 0
    /\ Has("key_from_answer") => ShardTenant(s) \in ans[d]
    /\ \E v \in dir[d][s] : v /= Cur(d, s) /\ v \in keys[d]
    /\ dir' = [dir EXCEPT ![d][s] = {Cur(d, s)}]
    \* An open shard's handle is rewrapped in place.
    /\ registry' = [registry EXCEPT ![d] = {IF p[1] = s THEN <<s, Cur(d, s)>> ELSE p : p \in @}]
    /\ Note(d, {<<"dir", s>>})
    /\ UNCHANGED << cpv, kept, build, keys, view, sid, rotFrom, nid, off, dbak, ghostv >>
    /\ UNCHANGED << run, token, lastSeq, tseq, ans, retSeen, cen, mk, copying, msg, lastClean >>

RewrapKept(d, s, v) ==
    /\ Up(d) /\ SlotFree(d, s)
    /\ view[d][ShardTenant(s)] > 0
    /\ Has("key_from_answer") => ShardTenant(s) \in ans[d]
    /\ v \in kept[d][s] /\ v /= Cur(d, s) /\ v \in keys[d]
    /\ kept' = [kept EXCEPT ![d][s] = (@ \ {v}) \cup {Cur(d, s)}]
    /\ Note(d, {<<"kept", s>>})
    /\ UNCHANGED << cpv, dir, build, keys, view, sid, rotFrom, nid, off, dbak, ghostv >>
    /\ UNCHANGED << run, token, lastSeq, tseq, ans, retSeen, cen, mk, registry, copying,
                    msg, lastClean >>

\* A Raft copy rotation renames the shard directory into `.kept/`.
MoveToKept(d, s) ==
    /\ Up(d) /\ Can("kept")
    /\ mk[d][s].ph = "idle" /\ s \notin copying[d]
    /\ dir[d][s] /= {}
    /\ kept' = [kept EXCEPT ![d][s] = @ \cup dir[d][s]]
    /\ dir' = [dir EXCEPT ![d][s] = {}]
    /\ Note(d, {<<"dir", s>>, <<"kept", s>>})
    /\ Use("kept")
    /\ UNCHANGED << cpv, build, keys, view, sid, rotFrom, nid, off, dbak >>
    /\ UNCHANGED << run, token, lastSeq, tseq, ans, retSeen, cen, mk, registry, copying,
                    msg, lastClean, fresh, excused, regs, after >>

\* A start copies a kept copy back (`carry_keyring`); the kept copy stays.
CopyBack(d, s, v) ==
    /\ Up(d)
    /\ mk[d][s].ph = "idle" /\ s \notin copying[d]
    /\ dir[d][s] = {} /\ v \in kept[d][s]
    /\ dir' = [dir EXCEPT ![d][s] = {v}]
    /\ Note(d, {<<"dir", s>>})
    /\ UNCHANGED << cpv, kept, build, keys, view, sid, rotFrom, nid, off, dbak, ghostv >>
    /\ UNCHANGED << run, token, lastSeq, tseq, ans, retSeen, cen, mk, registry, copying,
                    msg, lastClean >>

\* A same-node frame copy writes the keyring last, then renames the building
\* directory into place.
CopyWrite(d, s) ==
    /\ Up(d) /\ Can("copy")
    /\ mk[d][s].ph = "idle" /\ s \notin copying[d]
    /\ dir[d][s] /= {} /\ build[d][s] = {}
    /\ build' = [build EXCEPT ![d][s] = dir[d][s]]
    /\ copying' = [copying EXCEPT ![d] = @ \cup {s}]
    /\ Note(d, {<<"build", s>>})
    /\ Use("copy")
    /\ UNCHANGED << cpv, dir, kept, keys, view, sid, rotFrom, nid, off, dbak >>
    /\ UNCHANGED << run, token, lastSeq, tseq, ans, retSeen, cen, mk, registry, msg,
                    lastClean, fresh, excused, regs, after >>

CopyRename(d, s) ==
    /\ s \in copying[d]
    /\ dir' = [dir EXCEPT ![d][s] = build[d][s]]
    /\ build' = [build EXCEPT ![d][s] = {}]
    /\ copying' = [copying EXCEPT ![d] = @ \ {s}]
    /\ Note(d, {<<"dir", s>>, <<"build", s>>})
    /\ UNCHANGED << cpv, kept, keys, view, sid, rotFrom, nid, off, dbak, ghostv >>
    /\ UNCHANGED << run, token, lastSeq, tseq, ans, retSeen, cen, mk, registry, msg, lastClean >>

\* An upload names the version the shard's keyring is wrapped to now.
Offload(d, s) ==
    /\ Up(d) /\ Can("offload")
    /\ dir[d][s] /= {}
    /\ off' = [off EXCEPT ![d][s] = @ \cup {[v |-> x, known |-> TRUE] : x \in dir[d][s]}]
    /\ Use("offload")
    /\ UNCHANGED << cpv, dir, kept, build, keys, view, sid, rotFrom, nid, dbak >>
    /\ UNCHANGED << procv, fresh, excused, regs, after >>

Retention(d, s) ==
    /\ Up(d)
    /\ off[d][s] /= {}
    /\ off' = [off EXCEPT ![d][s] = {}]
    /\ UNCHANGED << cpv, dir, kept, build, keys, view, sid, rotFrom, nid, dbak >>
    /\ UNCHANGED << procv, ghostv >>

-----------------------------------------------------------------------------
\* The census.

CenStart(d) ==
    /\ Up(d)
    /\ cen[d].ph = "idle"
    /\ lastSeq[d] > 0
    /\ cen' = [cen EXCEPT ![d] =
                [ph |-> "walk", todo |-> Locs, seen |-> {}, unsure |-> {},
                 seqT |-> [t \in Tenants |-> IF Has("behind") THEN tseq[d][t] ELSE lastSeq[d]],
                 ks |-> lastSeq[d], retAt |-> retSeen[d], rr |-> 0]]
    /\ clog' = [clog EXCEPT ![d] = {}]
    /\ UNCHANGED << cpv, diskv, ghostv >>
    /\ UNCHANGED << run, token, lastSeq, tseq, ans, retSeen, mk, registry, pend, copying,
                    msg, lastClean >>

CenVisit(d, l) ==
    /\ cen[d].ph = "walk"
    /\ l \in cen[d].todo
    /\ cen' = [cen EXCEPT ![d].todo = @ \ {l},
                          ![d].seen = @ \cup VisitVers(d, l),
                          ![d].unsure = @ \cup VisitUnsure(d, l)]
    /\ UNCHANGED << cpv, diskv, ghostv >>
    /\ UNCHANGED << run, token, lastSeq, tseq, ans, retSeen, mk, registry, clog, pend,
                    copying, msg, lastClean >>

CenReread(d) ==
    /\ cen[d].ph = "walk"
    /\ cen[d].todo = {}
    /\ clog[d] /= {}
    /\ cen[d].rr < MaxRereads
    /\ cen' = [cen EXCEPT ![d].seen = @ \cup UNION {VisitVers(d, l) : l \in clog[d]},
                          ![d].unsure = @ \cup UNION {VisitUnsure(d, l) : l \in clog[d]},
                          ![d].rr = @ + 1]
    /\ clog' = [clog EXCEPT ![d] = {}]
    /\ UNCHANGED << cpv, diskv, ghostv >>
    /\ UNCHANGED << run, token, lastSeq, tseq, ans, retSeen, mk, registry, pend, copying,
                    msg, lastClean >>

\* Changes keep coming: the census is incomplete and is not sent.
CenGiveUp(d) ==
    /\ cen[d].ph = "walk"
    /\ cen[d].todo = {}
    /\ clog[d] /= {}
    /\ cen[d].rr >= MaxRereads
    /\ cen' = [cen EXCEPT ![d] = CenIdle]
    /\ clog' = [clog EXCEPT ![d] = {}]
    /\ UNCHANGED << cpv, diskv, ghostv >>
    /\ UNCHANGED << run, token, lastSeq, tseq, ans, retSeen, mk, registry, pend, copying,
                    msg, lastClean >>

\* A change still in flight after the wait: incomplete, not sent.
CenWaitOut(d) ==
    /\ Fixed("in_flight_wait")
    /\ cen[d].ph = "walk"
    /\ cen[d].todo = {}
    /\ pend[d] /= {}
    /\ cen' = [cen EXCEPT ![d] = CenIdle]
    /\ clog' = [clog EXCEPT ![d] = {}]
    /\ UNCHANGED << cpv, diskv, ghostv >>
    /\ UNCHANGED << run, token, lastSeq, tseq, ans, retSeen, mk, registry, pend, copying,
                    msg, lastClean >>

\* Only without the fence: the counter is read before the exclusive lock.
CenCheck(d) ==
    /\ ~Has("counter_under_exclusive")
    /\ cen[d].ph = "walk"
    /\ cen[d].todo = {}
    /\ clog[d] = {}
    /\ cen' = [cen EXCEPT ![d].ph = "checked"]
    /\ UNCHANGED << cpv, diskv, ghostv >>
    /\ UNCHANGED << run, token, lastSeq, tseq, ans, retSeen, mk, registry, clog, pend,
                    copying, msg, lastClean >>

\* Takes the creation lock exclusively, reads the counter and the registry,
\* and lets the lock go.
CenFinal(d) ==
    /\ IF Has("counter_under_exclusive")
       THEN cen[d].ph = "walk" /\ cen[d].todo = {} /\ clog[d] = {}
       ELSE cen[d].ph = "checked"
    /\ Fixed("in_flight_wait") => pend[d] = {}
    /\ Has("creation_lock") => Holders(d) = {}
    /\ LET seen == cen[d].seen \cup {p[2] : p \in registry[d]}
           older == IF Has("current_filter") THEN seen ELSE seen \ ViewVers(view[d])
           \* An entry naming no version may need any version of its tenant.
           base == IF Has("salvage_after_retire") THEN cen[d].retAt ELSE retSeen[d]
           drop == {v \in base \ seen :
                       Has("salvage_keeps_unsure") => v[1] \notin cen[d].unsure}
       IN /\ msg' = [msg EXCEPT ![d] = {[n |-> nid[d], tok |-> token[d], sid |-> sid[d],
                                         ks |-> cen[d].ks, seqT |-> cen[d].seqT,
                                         older |-> older, unsure |-> cen[d].unsure]}]
          /\ keys' = [keys EXCEPT ![d] = @ \ drop]
          /\ lastClean' = IF Has("salvage_after_retire") THEN lastClean
                          ELSE [lastClean EXCEPT ![d] = {seen}]
    /\ cen' = [cen EXCEPT ![d] = CenIdle]
    /\ clog' = [clog EXCEPT ![d] = {}]
    /\ UNCHANGED << cpv, dir, kept, build, view, sid, rotFrom, nid, off, dbak, ghostv >>
    /\ UNCHANGED << run, token, lastSeq, tseq, ans, retSeen, mk, registry, pend, copying >>

-----------------------------------------------------------------------------

Next ==
    \/ \E t \in Tenants : Rotate(t)
    \/ \E t \in Tenants : \E i \in 1..MaxIdx(t) : Retire(t, i)
    \/ RaiseLevel
    \/ \E n \in NodeIds : DeclareDead(n) \/ DeleteRecord(n)
    \/ TakeCPBackup
    \/ Import
    \/ \E d \in Disks :
        \/ Start(d) \/ Stop(d) \/ Register(d) \/ Refresh(d) \/ Send(d)
        \/ \E n \in NodeIds : StartAs(d, n)
        \/ \E rot \in BOOLEAN : Restore(d, rot)
        \/ TakeDiskBackup(d)
        \/ CenStart(d) \/ CenReread(d) \/ CenGiveUp(d) \/ CenWaitOut(d)
        \/ CenCheck(d) \/ CenFinal(d)
        \/ \E l \in Locs : CenVisit(d, l)
        \/ FlushPend(d)
        \/ \E s \in Shards :
            \/ MkPin(d, s) \/ MkKey(d, s) \/ MkStore(d, s) \/ MkRecord(d, s) \/ MkDrop(d, s)
            \/ RewrapDir(d, s) \/ MoveToKept(d, s) \/ CopyWrite(d, s) \/ CopyRename(d, s)
            \/ Offload(d, s) \/ Retention(d, s)
            \/ \E v \in V : RewrapKept(d, s, v) \/ CopyBack(d, s, v)

Spec == Init /\ [][Next]_vars

-----------------------------------------------------------------------------

Reg(d) == Up(d)

KeysKept ==
    \A d \in Disks : Reg(d) =>
        Stored(d) \cup Making(d) \cup OffVers(d) \subseteq keys[d] \cup Sealed

RetireSafe ==
    \A d \in Disks : Reg(d) =>
        (Stored(d) \cup Making(d) \cup OffVers(d)) \cap retired \subseteq excused[d]

\* Witnesses: each is violated in a run that does what it names.
NeverRetires == retired = {}
NeverSalvages == \A d \in Disks : Reg(d) => Stored(d) \cap retired = {}
NeverRetiresAfterImport == "import" \notin after
NeverRetiresAfterDelete == "delete" \notin after
NeverRetiresAfterDeclare == "declare" \notin after
NeverRetiresAfterCreate == "create" \notin after
NeverRetiresAfterKept == "kept" \notin after
NeverRetiresAfterCopy == "copy" \notin after
NeverRetiresAfterOffload == "offload" \notin after
NeverRetiresAfterRestore == "restore" \notin after
NeverRetiresAfterRestoreImport == ~({"restore", "import"} \subseteq after)
NeverRetiresAfterCreateImport == ~({"create", "import"} \subseteq after)
\* A registered broker holds an offloaded entry under a retired version.
NeverOffRetired == \A d \in Disks : Reg(d) => OffVers(d) \cap retired = {}

=============================================================================
