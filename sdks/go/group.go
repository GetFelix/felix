package felix

import (
	"context"
	"fmt"
	"time"

	"github.com/GetFelix/felix/sdks/go/internal/native"
)

// Group is a consumer group on a [Stream]: a work queue whose members share the
// stream's records. Each record is claimed by one member, which settles it with
// [Group.Ack] or one of the others. A record not settled before its claim
// lapses is handed out again, so a record can be delivered more than once.
//
// Creating, seeking and deleting a group, and discarding or redriving a dead
// letter, need the group.manage permission.
type Group struct {
	client *native.Client
	name   native.GroupName
	label  string
	err    error
}

// Group names a consumer group. It does not contact the broker, creates
// nothing and holds no resources.
func (s *Stream) Group(name string) *Group {
	err := s.err
	if err == nil {
		err = native.CheckText("group", name)
	}
	return &Group{
		client: s.client,
		name:   native.GroupName{Stream: s.name, Group: name},
		label:  "group " + name + " on " + s.label,
		err:    err,
	}
}

// GroupRecord is a record claimed by a group member.
type GroupRecord struct {
	// Payload is the record's bytes, exactly as published.
	Payload []byte
	// Shard and Offset are the record's place in the stream.
	Shard  uint32
	Offset uint64
	// Attempts is how many times the record has been handed out, this time
	// included, or 0 from a broker that does not say.
	Attempts uint32
	// SkippedBefore is how many offsets just below this one were passed over
	// without a delivery, and SkipReason why.
	SkippedBefore uint64
	SkipReason    SkipReason
	// Publisher and Timestamp are as in [Event].
	Publisher string
	Timestamp time.Time
}

func groupRecords(in []native.GroupRecord) []GroupRecord {
	out := make([]GroupRecord, len(in))
	for i, r := range in {
		out[i] = GroupRecord{
			Payload: r.Payload, Shard: r.Shard, Offset: r.Offset, Attempts: r.Attempts,
			SkippedBefore: r.SkippedBefore, SkipReason: SkipReason(r.SkipReason), Publisher: r.Publisher,
		}
		if r.HasTimestamp {
			out[i].Timestamp = time.UnixMicro(int64(r.TimestampMicros))
		}
	}
	return out
}

// GroupPosition is where a group resumes on one shard.
type GroupPosition struct {
	Offset uint64
	// Moved is false when Create found the group already there and left it
	// alone.
	Moved bool
}

// Create makes the group on every shard, starting at start, and returns its
// position on each by shard number. A shard that already has the group is left
// alone. After an error some shards may have it: call Create again.
func (g *Group) Create(ctx context.Context, start Start) ([]GroupPosition, error) {
	return g.place(ctx, "create ", false, start)
}

// Seek moves the group on every shard to start.
func (g *Group) Seek(ctx context.Context, start Start) ([]GroupPosition, error) {
	return g.place(ctx, "seek ", true, start)
}

func (g *Group) place(ctx context.Context, verb string, seek bool, start Start) ([]GroupPosition, error) {
	op := verb + g.label
	if g.err != nil {
		return nil, invalid(op, g.err.Error())
	}
	positions, failure := g.client.Place(ctx, &g.name, seek, start.kind)
	if failure != nil {
		return nil, newError(op, failure)
	}
	out := make([]GroupPosition, len(positions))
	for i, p := range positions {
		out[i] = GroupPosition(p)
	}
	return out, nil
}

// CreateShard makes the group on one shard, which can start at an offset.
func (g *Group) CreateShard(ctx context.Context, shard uint32, start ShardStart) (GroupPosition, error) {
	return g.placeShard(ctx, "create ", false, shard, start)
}

// SeekShard moves the group on one shard.
func (g *Group) SeekShard(ctx context.Context, shard uint32, start ShardStart) (GroupPosition, error) {
	return g.placeShard(ctx, "seek ", true, shard, start)
}

func (g *Group) placeShard(ctx context.Context, verb string, seek bool, shard uint32, start ShardStart) (GroupPosition, error) {
	op := g.onShard(verb, shard)
	if g.err != nil {
		return GroupPosition{}, invalid(op, g.err.Error())
	}
	kind, offset := start.shardStart()
	position, failure := g.client.PlaceShard(ctx, &g.name, seek, shard, kind, offset)
	if failure != nil {
		return GroupPosition{}, newError(op, failure)
	}
	return GroupPosition(position), nil
}

func (g *Group) onShard(verb string, shard uint32) string {
	return fmt.Sprintf("%s%s, shard %d", verb, g.label, shard)
}

// GroupInfo is where a group stands on one shard.
type GroupInfo struct {
	// Tail is the shard's next offset.
	Tail uint64
	// InFlight is how many records are claimed and not settled, and Owed how
	// many wait to be handed out again. The shard's leader counts both in
	// memory, from zero when the leader changes.
	InFlight, Owed uint64
	// DeadLetters is how many records the group gave up on.
	DeadLetters uint64

	committed native.Offset
}

// Committed is the offset below which every record is settled. ok is false for
// a group with no position on the shard, which would begin at its start.
func (i GroupInfo) Committed() (offset uint64, ok bool) { return i.committed.N, i.committed.Valid }

// Describe reports where the group stands, by shard number. It fails when one
// shard cannot answer. [Group.DescribeShard] asks a single one. It needs the
// permission to consume the stream: group.manage alone is not enough.
func (g *Group) Describe(ctx context.Context) ([]GroupInfo, error) {
	return g.describe(ctx, "describe "+g.label, nil)
}

// DescribeShard reports where the group stands on one shard.
func (g *Group) DescribeShard(ctx context.Context, shard uint32) (GroupInfo, error) {
	infos, err := g.describe(ctx, g.onShard("describe ", shard), &shard)
	if err != nil {
		return GroupInfo{}, err
	}
	return infos[0], nil
}

func (g *Group) describe(ctx context.Context, op string, shard *uint32) ([]GroupInfo, error) {
	if g.err != nil {
		return nil, invalid(op, g.err.Error())
	}
	infos, failure := g.client.DescribeGroup(ctx, &g.name, shard)
	if failure != nil {
		return nil, newError(op, failure)
	}
	out := make([]GroupInfo, len(infos))
	for i, info := range infos {
		out[i] = GroupInfo{
			Tail: info.Tail, InFlight: info.InFlight, Owed: info.Owed, DeadLetters: info.DeadLetters,
			committed: info.Committed,
		}
	}
	return out, nil
}

// Delete deletes the group on every shard and reports whether any had it. After
// an error some shards may still have it: call Delete again.
func (g *Group) Delete(ctx context.Context) (existed bool, err error) {
	return g.remove(ctx, "delete "+g.label, nil)
}

// DeleteShard deletes the group on one shard and reports whether it was there.
func (g *Group) DeleteShard(ctx context.Context, shard uint32) (existed bool, err error) {
	return g.remove(ctx, g.onShard("delete ", shard), &shard)
}

func (g *Group) remove(ctx context.Context, op string, shard *uint32) (existed bool, err error) {
	if g.err != nil {
		return false, invalid(op, g.err.Error())
	}
	existed, failure := g.client.DeleteGroup(ctx, &g.name, shard)
	if failure != nil {
		return false, newError(op, failure)
	}
	return existed, nil
}

// PollOptions says what a [Group.PollShard] asks for.
type PollOptions struct {
	// MaxRecords is the most records to claim. 0 is 1.
	MaxRecords uint32
	// Wait is how long the broker may hold the poll open when there is
	// nothing to claim. The broker caps it. 0 answers at once.
	Wait time.Duration
	// Visibility is how long the claims stand. 0 is the broker's timeout.
	Visibility time.Duration
	// Consumer names this member, in 1 to 128 bytes. A member that keeps its
	// name across restarts can set Reclaim to take back at once what it held
	// before.
	Consumer string
	Reclaim  bool
}

// PollShard claims records of one shard. It returns none when there is nothing
// to claim. A lost stream returns a connection error rather than
// [ErrOutcomeUnknown], because a consumer loop always recovers by polling
// again. What a poll claimed as its context ended or its stream dropped is
// handed out again once the claims lapse (or at once to a named member with
// Reclaim), with Attempts incremented.
func (g *Group) PollShard(ctx context.Context, shard uint32, opts PollOptions) ([]GroupRecord, error) {
	op := g.onShard("poll ", shard)
	if g.err != nil {
		return nil, invalid(op, g.err.Error())
	}
	poll := native.Poll{MaxRecords: max(opts.MaxRecords, 1), Consumer: opts.Consumer, Reclaim: opts.Reclaim}
	err := native.CheckText("consumer", opts.Consumer)
	if err == nil {
		poll.WaitMS, err = millis("PollOptions.Wait", opts.Wait)
	}
	if err == nil {
		poll.VisibilityMS, err = millis("PollOptions.Visibility", opts.Visibility)
	}
	if err != nil {
		return nil, invalid(op, err.Error())
	}
	records, failure := g.client.PollShard(ctx, &g.name, shard, poll)
	if failure != nil {
		return nil, newError(op, failure)
	}
	return groupRecords(records), nil
}

// Ack finishes a record.
//
// Ack and the other group writes (settle, extend, create, seek, delete) match
// [ErrOutcomeUnknown] when the context ends after sending or the broker's
// answer is lost. Settling again is harmless or refused; for DeadLetter and
// Redrive, check [Group.DeadLetters] if you need to know whether it landed.
func (g *Group) Ack(ctx context.Context, r GroupRecord) error {
	return g.settle(ctx, "ack", native.Ack, r.Shard, r.Offset, 0, 0)
}

// Nack hands a record back, to be claimed again after delay. It is refused once
// this claim has lapsed.
func (g *Group) Nack(ctx context.Context, r GroupRecord, delay time.Duration) error {
	return g.settle(ctx, "nack", native.Nack, r.Shard, r.Offset, r.Attempts, delay)
}

// DeadLetter gives up on a record: it is listed by [Group.DeadLetters] and not
// handed out again.
func (g *Group) DeadLetter(ctx context.Context, r GroupRecord) error {
	return g.settle(ctx, "dead-letter", native.DeadLetter, r.Shard, r.Offset, 0, 0)
}

// Discard drops a dead letter from the list.
func (g *Group) Discard(ctx context.Context, shard uint32, offset uint64) error {
	return g.settle(ctx, "discard", native.Discard, shard, offset, 0, 0)
}

// Redrive puts a dead letter back, to be claimed again.
func (g *Group) Redrive(ctx context.Context, shard uint32, offset uint64) error {
	return g.settle(ctx, "redrive", native.Redrive, shard, offset, 0, 0)
}

func (g *Group) settle(ctx context.Context, verb string, how native.Settle, shard uint32, offset uint64, attempts uint32, delay time.Duration) error {
	op := g.onOffset(verb, shard, offset)
	if g.err != nil {
		return invalid(op, g.err.Error())
	}
	delayMS, err := millis("the delay", delay)
	if err != nil {
		return invalid(op, err.Error())
	}
	if failure := g.client.Settle(ctx, &g.name, how, shard, offset, attempts, delayMS); failure != nil {
		return newError(op, failure)
	}
	return nil
}

func (g *Group) onOffset(verb string, shard uint32, offset uint64) string {
	return fmt.Sprintf("%s offset %d of %s, shard %d", verb, offset, g.label, shard)
}

// Extend lengthens the claim on a record by d, for work that takes longer than
// the visibility timeout, and returns how long the claim now stands. It is
// refused once the claim has lapsed.
func (g *Group) Extend(ctx context.Context, r GroupRecord, d time.Duration) (time.Duration, error) {
	op := g.onOffset("extend", r.Shard, r.Offset)
	if g.err != nil {
		return 0, invalid(op, g.err.Error())
	}
	extendMS, err := millis("the extension", d)
	if err != nil {
		return 0, invalid(op, err.Error())
	}
	visibleMS, failure := g.client.Extend(ctx, &g.name, r.Shard, r.Offset, r.Attempts, extendMS)
	if failure != nil {
		return 0, newError(op, failure)
	}
	return time.Duration(visibleMS) * time.Millisecond, nil
}

// DeadLetters lists the offsets of one shard that the group gave up on.
func (g *Group) DeadLetters(ctx context.Context, shard uint32) ([]uint64, error) {
	op := g.onShard("list dead letters of ", shard)
	if g.err != nil {
		return nil, invalid(op, g.err.Error())
	}
	offsets, failure := g.client.DeadLetters(ctx, &g.name, shard)
	if failure != nil {
		return nil, newError(op, failure)
	}
	return offsets, nil
}

// GroupReader polls a group on every shard of its stream. It is safe for
// concurrent use.
type GroupReader struct {
	native *native.ShardedGroup
	op     string
	shards uint32
}

// Open opens a reader over every shard. Close it when done. It does not create
// the group: see [Group.Create].
func (g *Group) Open(ctx context.Context) (*GroupReader, error) {
	op := "open " + g.label
	if g.err != nil {
		return nil, invalid(op, g.err.Error())
	}
	reader, failure := g.client.OpenGroup(ctx, &g.name)
	if failure != nil {
		return nil, newError(op, failure)
	}
	shards, failure := reader.Shards()
	if failure != nil {
		reader.Close()
		return nil, newError(op, failure)
	}
	return &GroupReader{native: reader, op: "poll " + g.label, shards: shards}, nil
}

// Shards is how many shards the reader polls.
func (r *GroupReader) Shards() uint32 { return r.shards }

// Poll claims up to maxRecords (0 is 1), all from the next shard that has any. Settle
// them with the [Group]. It fails if a shard cannot be polled. A lost stream
// returns a connection error rather than [ErrOutcomeUnknown], because a
// consumer loop always recovers by polling again.
//
// Poll does not wait: it returns no records when no shard has any, so pause
// before polling again. [Group.PollShard] can wait, on one shard.
func (r *GroupReader) Poll(ctx context.Context, maxRecords uint32) ([]GroupRecord, error) {
	records, failure := r.native.Poll(ctx, max(maxRecords, 1))
	if failure != nil {
		return nil, newError(r.op, failure)
	}
	return groupRecords(records), nil
}

// Close closes the reader. A poll in progress returns an error that matches
// [ErrClosed], and what it claimed is handed out again once the claims lapse.
// It always returns nil.
func (r *GroupReader) Close() error {
	r.native.Close()
	return nil
}
