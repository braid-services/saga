// Package sagatest checks a saga.Store: what every implementation must do
// for an engine to be right on it.
package sagatest

import (
	"context"
	"errors"
	"slices"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"braid.services/saga"
)

// Store runs the checks, each a subtest, on stores that open returns, a new
// and empty one each time. Its leases are under half a second, on the clock
// the store reads.
func Store(t *testing.T, open func(t *testing.T) saga.Store) {
	t.Run("create is if absent", func(t *testing.T) {
		s, ctx := open(t), t.Context()
		r, created, err := s.Create(ctx, saga.Record{Saga: "a", ID: "1", State: "x", Data: []byte("d"), Wake: time.Now()})
		if err != nil || !created || r.Revision == 0 || r.CreatedAt.IsZero() {
			t.Fatalf("create: %+v %v %v", r, created, err)
		}
		again, created, err := s.Create(ctx, saga.Record{Saga: "a", ID: "1", State: "y"})
		if err != nil || created || again.State != "x" {
			t.Fatalf("create again: %+v %v %v", again, created, err)
		}
		if _, created, _ := s.Create(ctx, saga.Record{Saga: "b", ID: "1", State: "x"}); !created {
			t.Fatal("an id is per saga")
		}
		got, ok, err := s.Get(ctx, "a", "1")
		if err != nil || !ok || got.State != "x" || string(got.Data) != "d" {
			t.Fatalf("get: %+v %v %v", got, ok, err)
		}
		if _, ok, err := s.Get(ctx, "a", "none"); ok || err != nil {
			t.Fatalf("get none: %v %v", ok, err)
		}
		if _, _, err := s.Create(ctx, saga.Record{Saga: "a", ID: "0"}); err != nil {
			t.Fatal(err)
		}
		list, err := s.List(ctx, "a")
		if err != nil || len(list) != 2 || list[0].ID != "0" || list[1].ID != "1" {
			t.Fatalf("list: %+v %v", list, err)
		}
		// By ID as Go orders strings, byte by byte: a collation would have
		// these the other way round.
		for _, id := range []string{"b", "B"} {
			if _, _, err := s.Create(ctx, saga.Record{Saga: "c", ID: id}); err != nil {
				t.Fatal(err)
			}
		}
		if list, err := s.List(ctx, "c"); err != nil || len(list) != 2 || list[0].ID != "B" || list[1].ID != "b" {
			t.Fatalf("list in byte order: %+v %v", list, err)
		}
		// A new run has no owner, lease, epoch or signals, whatever it says.
		r, _, err = s.Create(ctx, saga.Record{Saga: "a", ID: "new", Owner: "e1", LeaseUntil: time.Now().Add(time.Hour),
			Epoch: 7, Inbox: []saga.Signal{{Seq: 1, Event: "x"}}, Seen: 1, Consumed: []uint64{1}})
		for _, r := range []saga.Record{r, stored(t, s, "new")} {
			if err != nil || r.Owner != "" || !r.LeaseUntil.IsZero() || r.Epoch != 0 || len(r.Inbox) != 0 || r.Seen != 0 || r.Consumed != nil {
				t.Fatalf("create of a run with an owner, a lease and signals: %+v %v", r, err)
			}
		}
		if err := s.Renew(ctx, "a", "new", 0, time.Minute); !errors.Is(err, saga.ErrLost) {
			t.Fatalf("renew of a new run: %v", err)
		}
	})

	t.Run("claim takes what is due, once", func(t *testing.T) {
		s, ctx := open(t), t.Context()
		now := time.Now()
		for _, r := range []saga.Record{
			{Saga: "a", ID: "later", Wake: now.Add(time.Hour)},
			{Saga: "a", ID: "never"},
			{Saga: "a", ID: "second", Wake: now},
			{Saga: "a", ID: "first", Wake: now.Add(-time.Second)},
			{Saga: "a", ID: "done", Wake: now, Status: saga.Done},
			{Saga: "a", ID: "stuck", Wake: now, Status: saga.Stuck},
			{Saga: "other", ID: "x", Wake: now},
		} {
			if _, _, err := s.Create(ctx, r); err != nil {
				t.Fatal(err)
			}
		}
		if got, err := claim(ctx, s, "e1", map[string]uint64{"a": 0}, time.Minute, 0); err != nil || len(got) != 0 {
			t.Fatalf("claim none: %+v %v", got, err)
		}
		before := stored(t, s, "first").Revision
		got, err := claim(ctx, s, "e1", map[string]uint64{"a": 0}, time.Minute, 1)
		if err != nil || len(got) != 1 || got[0].ID != "first" || got[0].Owner != "e1" || got[0].Epoch != 1 {
			t.Fatalf("claim one: %+v %v", got, err)
		}
		if got[0].Revision <= before || stored(t, s, "first").Revision != got[0].Revision {
			t.Fatalf("a claim is a write: revision %d, then %d", before, got[0].Revision)
		}
		got, err = claim(ctx, s, "e2", map[string]uint64{"a": 0}, time.Minute, 10)
		if err != nil || len(got) != 1 || got[0].ID != "second" {
			t.Fatalf("claim the rest: %+v %v", got, err)
		}
		if got, _ := claim(ctx, s, "e2", map[string]uint64{"a": 0}, time.Minute, 10); len(got) != 0 {
			t.Fatalf("claimed twice: %+v", got)
		}
	})

	t.Run("claim leaves a newer version's runs", func(t *testing.T) {
		s, ctx := open(t), t.Context()
		now := time.Now()
		for _, r := range []saga.Record{{Saga: "a", ID: "v1", SagaVersion: 1, Wake: now}, {Saga: "a", ID: "v3", SagaVersion: 3, Wake: now}} {
			if _, _, err := s.Create(ctx, r); err != nil {
				t.Fatal(err)
			}
		}
		got, err := claim(ctx, s, "e1", map[string]uint64{"a": 2}, time.Minute, 10)
		if err != nil || len(got) != 1 || got[0].ID != "v1" {
			t.Fatalf("claim at version 2: %+v %v", got, err)
		}
		// A signal from a newer program makes the run that program's.
		got[0].Owner = ""
		if _, err := s.Save(ctx, got[0]); err != nil {
			t.Fatal(err)
		}
		if err := s.Signal(ctx, "a", "v1", saga.Signal{Event: "x", Version: 3}); err != nil {
			t.Fatal(err)
		}
		if got, _ := claim(ctx, s, "e1", map[string]uint64{"a": 2}, time.Minute, 10); len(got) != 0 {
			t.Fatalf("claimed a run a newer version signalled: %+v", got)
		}
		got, _ = claim(ctx, s, "e1", map[string]uint64{"a": 3}, time.Minute, 10)
		if len(got) != 2 || got[0].SagaVersion != 3 || got[1].SagaVersion != 3 {
			t.Fatalf("claim at version 3: %+v", got)
		}
		// Nor does a save by an owner that read the run before the signal.
		older := got[0]
		older.SagaVersion = 1
		if kept, err := s.Save(ctx, older); err != nil || kept.SagaVersion != 3 {
			t.Fatalf("a save lowered the version: %+v %v", kept, err)
		}
		// An older signal does not lower it.
		if err := s.Signal(ctx, "a", "v3", saga.Signal{Event: "x", Version: 1}); err != nil {
			t.Fatal(err)
		}
		if r, _, _ := s.Get(ctx, "a", "v3"); r.SagaVersion != 3 {
			t.Fatalf("version lowered: %+v", r)
		}
	})

	t.Run("a save is fenced, and a release frees", func(t *testing.T) {
		s, ctx := open(t), t.Context()
		if _, _, err := s.Create(ctx, saga.Record{Saga: "a", ID: "1", State: "x", Wake: time.Now()}); err != nil {
			t.Fatal(err)
		}
		mine := claimOne(t, s, "e1")
		mine.State, mine.Data, mine.Attempts, mine.Wake = "y", []byte("new"), 2, time.Now()
		mine.LeaseUntil = time.Time{} // a save leaves the lease as it is
		mine.Consumed = []uint64{1}   // of no signal there: nothing is removed
		kept, err := s.Save(ctx, mine)
		if err != nil || kept.State != "y" || kept.Revision <= mine.Revision || kept.CreatedAt.IsZero() || kept.Owner != "e1" || kept.LeaseUntil.IsZero() || kept.Consumed != nil {
			t.Fatalf("save: %+v %v", kept, err)
		}
		stale := kept
		stale.Epoch--
		if _, err := s.Save(ctx, stale); !errors.Is(err, saga.ErrLost) {
			t.Fatalf("stale save: %v", err)
		}
		if _, err := s.Save(ctx, saga.Record{Saga: "a", ID: "none"}); !errors.Is(err, saga.ErrLost) {
			t.Fatalf("save of no run: %v", err)
		}
		// Owned, so not claimed, though it is due.
		if got, _ := claim(ctx, s, "e2", map[string]uint64{"a": 0}, time.Minute, 1); len(got) != 0 {
			t.Fatalf("claimed an owned run: %+v", got)
		}
		kept.Owner = ""
		if _, err := s.Save(ctx, kept); err != nil {
			t.Fatal(err)
		}
		// Let go: its lease is no more, though its epoch is the same.
		if err := s.Renew(ctx, "a", "1", kept.Epoch, time.Minute); !errors.Is(err, saga.ErrLost) {
			t.Fatalf("renew of a run let go: %v", err)
		}
		next := claimOne(t, s, "e2")
		if next.Epoch != kept.Epoch+1 || next.State != "y" || string(next.Data) != "new" || next.Attempts != 2 {
			t.Fatalf("after release: %+v", next)
		}
		// The first owner's epoch is gone for good.
		if _, err := s.Save(ctx, kept); !errors.Is(err, saga.ErrLost) {
			t.Fatalf("old owner's save: %v", err)
		}
	})

	t.Run("a lease ends, unless renewed", func(t *testing.T) {
		s, ctx := open(t), t.Context()
		if _, _, err := s.Create(ctx, saga.Record{Saga: "a", ID: "1", Wake: time.Now()}); err != nil {
			t.Fatal(err)
		}
		// Renewed late in the lease and tried just past its first end, so a
		// slow store has most of the renewed lease to answer in.
		mine := claimOne(t, s, "e1")
		time.Sleep(lease * 3 / 4)
		if err := s.Renew(ctx, "a", "1", mine.Epoch, lease); err != nil {
			t.Fatal(err)
		}
		time.Sleep(lease/4 + lease/10) // past the first lease, within the renewed one
		if got, _ := claim(ctx, s, "e2", map[string]uint64{"a": 0}, time.Minute, 1); len(got) != 0 {
			t.Fatalf("claimed under a renewed lease: %+v", got)
		}
		time.Sleep(lease) // past the renewed lease
		// It is the owner's still, as no one else has taken it.
		for _, ttl := range []time.Duration{time.Minute, 0} {
			if err := s.Renew(ctx, "a", "1", mine.Epoch, ttl); err != nil {
				t.Fatalf("renewed after its end: %v", err)
			}
		}
		theirs := claimOne(t, s, "e2")
		if theirs.Epoch != mine.Epoch+1 {
			t.Fatalf("epoch %d after %d", theirs.Epoch, mine.Epoch)
		}
		if err := s.Renew(ctx, "a", "1", mine.Epoch, time.Minute); !errors.Is(err, saga.ErrLost) {
			t.Fatalf("old owner's renew: %v", err)
		}
		if err := s.Renew(ctx, "a", "none", 1, time.Minute); !errors.Is(err, saga.ErrLost) {
			t.Fatalf("renew of no run: %v", err)
		}
		// A lease renewed to nothing is free at once.
		if err := s.Renew(ctx, "a", "1", theirs.Epoch, 0); err != nil {
			t.Fatal(err)
		}
		claimOne(t, s, "e3")
	})

	t.Run("signals are kept in order, and wake", func(t *testing.T) {
		s, ctx := open(t), t.Context()
		later := time.Now().Add(time.Hour).Truncate(time.Millisecond)
		if _, _, err := s.Create(ctx, saga.Record{Saga: "a", ID: "1", Wake: later}); err != nil { // not due
			t.Fatal(err)
		}
		if got, _ := claim(ctx, s, "e1", map[string]uint64{"a": 0}, lease, 1); len(got) != 0 {
			t.Fatalf("claimed a run that waits: %+v", got)
		}
		for _, ev := range []string{"one", "two"} {
			before := stored(t, s, "1")
			time.Sleep(time.Millisecond)
			if err := s.Signal(ctx, "a", "1", saga.Signal{Event: ev, Payload: []byte(ev)}); err != nil {
				t.Fatal(err)
			}
			if after := stored(t, s, "1"); after.Revision <= before.Revision || !after.UpdatedAt.After(before.UpdatedAt) {
				t.Fatalf("a signal is a write: %+v, then %+v", before, after)
			}
		}
		// The signals make it due, and leave its Wake as it was.
		mine := claimOne(t, s, "e1")
		if len(mine.Inbox) != 2 || mine.Inbox[0].Event != "one" || mine.Inbox[1].Seq <= mine.Inbox[0].Seq || string(mine.Inbox[1].Payload) != "two" || !mine.Wake.Equal(later) {
			t.Fatalf("inbox: %+v, wake %v", mine.Inbox, mine.Wake)
		}
		// A third comes while the owner works: it has seen two, takes the first.
		if err := s.Signal(ctx, "a", "1", saga.Signal{Event: "three"}); err != nil {
			t.Fatal(err)
		}
		mine.Consumed, mine.Seen = []uint64{mine.Inbox[0].Seq}, mine.Inbox[1].Seq
		mine.Owner, mine.Wake = "", time.Time{} // let go, to wait
		kept, err := s.Save(ctx, mine)
		if err != nil || len(kept.Inbox) != 2 || kept.Inbox[0].Event != "two" || kept.Inbox[1].Event != "three" {
			t.Fatalf("after save: %+v %v", kept.Inbox, err)
		}
		// The unseen signal keeps it due.
		again := claimOne(t, s, "e1")
		again.Seen = again.Inbox[1].Seq
		again.Owner = ""
		if _, err := s.Save(ctx, again); err != nil {
			t.Fatal(err)
		}
		// Seen, and not taken: it waits again.
		if got, _ := claim(ctx, s, "e1", map[string]uint64{"a": 0}, time.Minute, 1); len(got) != 0 {
			t.Fatalf("claimed with nothing unseen: %+v", got)
		}
		// A new one is numbered past those seen.
		if err := s.Signal(ctx, "a", "1", saga.Signal{Event: "four"}); err != nil {
			t.Fatal(err)
		}
		last := claimOne(t, s, "e1")
		if n := len(last.Inbox); n != 3 || last.Inbox[2].Seq <= again.Seen {
			t.Fatalf("inbox: %+v", last.Inbox)
		}

		if err := s.Signal(ctx, "a", "none", saga.Signal{Event: "x"}); !errors.Is(err, saga.ErrNoRun) {
			t.Fatalf("signal to no run: %v", err)
		}
	})

	t.Run("signals to a full or ended run are refused", func(t *testing.T) {
		s, ctx := open(t), t.Context()
		for _, r := range []saga.Record{{Saga: "a", ID: "full"}, {Saga: "a", ID: "done", Status: saga.Done}, {Saga: "a", ID: "stuck", Status: saga.Stuck}} {
			if _, _, err := s.Create(ctx, r); err != nil {
				t.Fatal(err)
			}
		}
		for range saga.MaxInbox {
			if err := s.Signal(ctx, "a", "full", saga.Signal{Event: "x"}); err != nil {
				t.Fatal(err)
			}
		}
		if err := s.Signal(ctx, "a", "full", saga.Signal{Event: "x"}); !errors.Is(err, saga.ErrInboxFull) {
			t.Fatalf("signal to a full inbox: %v", err)
		}
		if err := s.Signal(ctx, "a", "done", saga.Signal{Event: "x"}); !errors.Is(err, saga.ErrEnded) {
			t.Fatalf("signal to a done run: %v", err)
		}
		// A stuck run keeps its signals, and is not made due by them.
		if err := s.Signal(ctx, "a", "stuck", saga.Signal{Event: "x"}); err != nil {
			t.Fatal(err)
		}
		if got, _ := claim(ctx, s, "e1", map[string]uint64{"a": 0}, time.Minute, 10); len(got) != 1 || got[0].ID != "full" {
			t.Fatalf("claim: %+v", got)
		}
	})

	t.Run("resume makes a stuck run due", func(t *testing.T) {
		s, ctx := open(t), t.Context()
		for _, r := range []saga.Record{{Saga: "a", ID: "stuck", Status: saga.Stuck, Attempts: 3, RetryAt: time.Now().Add(time.Hour)}, {Saga: "a", ID: "waits"}} {
			if _, _, err := s.Create(ctx, r); err != nil {
				t.Fatal(err)
			}
		}
		before := stored(t, s, "waits").Revision
		if err := s.Resume(ctx, "a", "waits"); err != nil || stored(t, s, "waits").Revision != before { // not stuck: left as it is
			t.Fatalf("resume of a run that is not stuck: %v", err)
		}
		if err := s.Resume(ctx, "a", "none"); !errors.Is(err, saga.ErrNoRun) {
			t.Fatalf("resume of no run: %v", err)
		}
		stuck := stored(t, s, "stuck")
		time.Sleep(time.Millisecond)
		if err := s.Resume(ctx, "a", "stuck"); err != nil {
			t.Fatal(err)
		}
		if after := stored(t, s, "stuck"); after.Revision <= stuck.Revision || !after.UpdatedAt.After(stuck.UpdatedAt) {
			t.Fatalf("resume of a stuck run is a write: %+v, then %+v", stuck, after)
		}
		got, _ := claim(ctx, s, "e1", map[string]uint64{"a": 0}, time.Minute, 10)
		if len(got) != 1 || got[0].ID != "stuck" || got[0].Status != saga.Active || got[0].Attempts != 0 || !got[0].RetryAt.IsZero() {
			t.Fatalf("after resume: %+v", got)
		}
	})

	t.Run("claim takes the highest priority, then the earliest", func(t *testing.T) {
		s, ctx := open(t), t.Context()
		at := func(ago time.Duration) time.Time { return time.Now().Add(-ago) }
		create(t, s,
			saga.Record{Saga: "a", ID: "normal, old", Wake: at(time.Hour)},
			saga.Record{Saga: "a", ID: "lowest, oldest", Priority: saga.Lowest, Wake: at(2 * time.Hour)},
			saga.Record{Saga: "a", ID: "high", Priority: saga.High, Wake: at(time.Second)},
			saga.Record{Saga: "b", ID: "high, older", Priority: saga.High, Wake: at(time.Minute)},
			saga.Record{Saga: "a", ID: "highest, later", Priority: saga.Highest, Wake: at(-time.Hour)},
			saga.Record{Saga: "b", ID: "low", Priority: saga.Low, Wake: at(time.Hour)},
			// Its place is its Since, not its Wake.
			saga.Record{Saga: "b", ID: "normal, older", Wake: at(time.Second), Since: at(2 * time.Hour)},
			saga.Record{Saga: "a", ID: "normal, same", Wake: at(time.Second), Since: at(3 * time.Hour).Truncate(time.Hour)},
			saga.Record{Saga: "b", ID: "normal, same", Wake: at(time.Second), Since: at(3 * time.Hour).Truncate(time.Hour)},
		)
		want := []string{"b/high, older", "a/high", "a/normal, same", "b/normal, same", "b/normal, older", "a/normal, old", "b/low", "a/lowest, oldest"}
		both := map[string]uint64{"a": 0, "b": 0}
		var got []string
		for _, n := range []int{1, 2, 10} { // taken in order, and returned in it
			runs, err := claim(ctx, s, "e1", both, time.Minute, n)
			if err != nil {
				t.Fatal(err)
			}
			got = append(got, names(runs)...)
		}
		if !slices.Equal(got, want) {
			t.Fatalf("claimed %q, want %q", got, want)
		}
		// A save leaves the priority as it was begun.
		r := stored(t, s, "high")
		r.Priority = saga.Lowest
		if kept, err := s.Save(ctx, r); err != nil || kept.Priority != saga.High {
			t.Fatalf("after a save: %+v %v", kept, err)
		}
	})

	t.Run("a run keeps its place", func(t *testing.T) {
		s, ctx := open(t), t.Context()
		soon := time.Now().Add(-time.Minute).Truncate(time.Millisecond)
		create(t, s, saga.Record{Saga: "b", ID: "past its wake", Wake: soon, Since: soon.Add(time.Hour)})
		if r, _, err := s.Get(ctx, "b", "past its wake"); err != nil || !r.Since.Equal(soon) {
			t.Fatalf("since after its wake: %+v %v", r, err)
		}
		old := time.Now().Add(-time.Hour).Truncate(time.Millisecond)
		create(t, s, saga.Record{Saga: "a", ID: "first", Wake: old}, saga.Record{Saga: "a", ID: "next", Wake: old.Add(time.Minute)})
		if r := stored(t, s, "first"); !r.Since.Equal(old) {
			t.Fatalf("a run created with no Since: %+v", r)
		}
		one := func(want string) saga.Record {
			t.Helper()
			got, err := claim(ctx, s, "e1", map[string]uint64{"a": 0}, time.Minute, 1)
			if err != nil || len(got) != 1 || got[0].ID != want {
				t.Fatalf("claimed %q %v, want %s", names(got), err, want)
			}
			return got[0]
		}
		// Its owner lets it go, with its lease or by a save: it is first again,
		// though its Wake is now.
		r := one("first")
		if err := s.Renew(ctx, "a", "first", r.Epoch, 0); err != nil {
			t.Fatal(err)
		}
		r = one("first")
		r.Owner, r.Wake = "", time.Now()
		if kept, err := s.Save(ctx, r); err != nil || !kept.Since.Equal(old) {
			t.Fatalf("after a save: %+v %v", kept, err)
		}
		r = one("first")
		// One that waits for a timer has its place from then on, and a signal
		// before that gives it one now.
		later := time.Now().Add(time.Hour).Truncate(time.Millisecond)
		r.Owner, r.Wake, r.Since = "", later, time.Time{}
		if kept, err := s.Save(ctx, r); err != nil || !kept.Since.Equal(later) {
			t.Fatalf("waiting for a timer: %+v %v", kept, err)
		}
		signalled(t, s, "first")
		// It is behind the one that has waited.
		one("next")
		r = one("first")
		// With nothing to wake it but a signal, it has none until one comes, or
		// if one came while it was worked on.
		r.Owner, r.Wake, r.Since, r.Seen = "", time.Time{}, time.Time{}, r.Inbox[0].Seq
		kept, err := s.Save(ctx, r)
		if err != nil || !kept.Since.IsZero() {
			t.Fatalf("waiting for a signal: %+v %v", kept, err)
		}
		signalled(t, s, "first")
		since := stored(t, s, "first").Since
		if since.Before(time.Now().Add(-time.Minute)) {
			t.Fatalf("signalled now, since %v", since)
		}
		signalled(t, s, "first") // a second leaves its place
		if again := stored(t, s, "first").Since; !again.Equal(since) {
			t.Fatalf("since %v, then %v", since, again)
		}
		r = one("first")
		before := time.Now().Add(-time.Millisecond)
		r.Owner, r.Wake, r.Since, r.Seen = "", later, later, r.Inbox[0].Seq
		if kept, err := s.Save(ctx, r); err != nil || kept.Since.Before(before.Add(-time.Minute)) || kept.Since.After(time.Now().Add(time.Minute)) {
			t.Fatalf("let go with a signal unseen: %+v %v", kept, err)
		}
		// A run resumed is the last to be ready.
		create(t, s, saga.Record{Saga: "a", ID: "stuck", Status: saga.Stuck, Since: old})
		if err := s.Resume(ctx, "a", "stuck"); err != nil {
			t.Fatal(err)
		}
		if r := stored(t, s, "stuck"); r.Since.Before(before.Add(-time.Minute)) {
			t.Fatalf("resumed: %+v", r)
		}
	})

	t.Run("a limit gives its slots, and no more", func(t *testing.T) {
		s, ctx := open(t), t.Context()
		now := time.Now()
		two := saga.Limit{Name: "two", Slots: 2}
		other := saga.Limit{Name: "other", Slots: 1}
		create(t, s,
			saga.Record{Saga: "a", ID: "1", Limit: "two", Since: now.Add(-5 * time.Minute)},
			saga.Record{Saga: "b", ID: "2", Limit: "two", Since: now.Add(-4 * time.Minute)},
			saga.Record{Saga: "a", ID: "3", Limit: "two", Since: now.Add(-3 * time.Minute)},
			saga.Record{Saga: "b", ID: "high", Limit: "two", Since: now.Add(-time.Minute), Priority: saga.High},
			saga.Record{Saga: "a", ID: "retries", Limit: "two", Since: now.Add(-time.Hour), RetryAt: now.Add(time.Hour), Priority: saga.Highest},
			saga.Record{Saga: "a", ID: "other", Limit: "other", Since: now.Add(-time.Second)},
			saga.Record{Saga: "a", ID: "free", Wake: now.Add(-2 * time.Second)},
		)
		both := map[string]uint64{"a": 0, "b": 0}
		got, err := claim(ctx, s, "e1", both, time.Minute, 10, two, other)
		if want := []string{"b/high", "a/1", "a/free", "a/other"}; err != nil || !slices.Equal(names(got), want) {
			t.Fatalf("claimed %q %v, want %q", names(got), err, want)
		}
		for i, want := range []string{"two", "two", "", "other"} {
			if got[i].Limit != want {
				t.Fatalf("claimed %s with limit %q, want %q", got[i].ID, got[i].Limit, want)
			}
		}
		none := func(why string) {
			t.Helper()
			if got, err := claim(ctx, s, "e2", both, time.Minute, 10, two, other); err != nil || len(got) != 0 {
				t.Fatalf("%s: claimed %q %v", why, names(got), err)
			}
		}
		next := func(why, want string) saga.Record {
			t.Helper()
			got, err := claim(ctx, s, "e2", both, time.Minute, 10, two, other)
			if err != nil || len(got) != 1 || got[0].ID != want || got[0].Limit != "two" || got[0].Owner != "e2" {
				t.Fatalf("%s: claimed %q %v, want %s", why, names(got), err, want)
			}
			return got[0]
		}
		none("both slots held")
		// A save that keeps the limit keeps the slot; one without it frees it,
		// though the run goes on.
		high, first := got[0], got[1]
		if high, err = s.Save(ctx, high); err != nil || high.Limit != "two" {
			t.Fatalf("save: %+v %v", high, err)
		}
		none("after a save")
		high.Limit = ""
		if high, err = s.Save(ctx, high); err != nil || high.Limit != "" || high.Owner != "e1" {
			t.Fatalf("save with no limit: %+v %v", high, err)
		}
		second := next("a slot given back", "2")
		// Letting the run go frees it too.
		first.Owner, first.Limit, first.Status = "", "", saga.Done
		if _, err := s.Save(ctx, first); err != nil {
			t.Fatal(err)
		}
		next("a run let go", "3")
		none("both held again")
		// And so does its lease: the run it was of is the next, as it has kept
		// its place.
		if err := s.Renew(ctx, "b", "2", second.Epoch, 0); err != nil {
			t.Fatal(err)
		}
		if r := next("a lease given up", "2"); r.Epoch != second.Epoch+1 {
			t.Fatalf("epoch %d after %d", r.Epoch, second.Epoch)
		}
		// A program that has fewer slots waits for them all.
		two.Slots = 1
		if err := s.Renew(ctx, "b", "2", second.Epoch+1, 0); err != nil {
			t.Fatal(err)
		}
		none("as many held as the claimer has slots")
	})

	t.Run("a slot is lost with its lease", func(t *testing.T) {
		s, ctx := open(t), t.Context()
		one := saga.Limit{Name: "one", Slots: 1}
		create(t, s, saga.Record{Saga: "a", ID: "1", Limit: "one", Since: time.Now().Add(-time.Minute)},
			saga.Record{Saga: "b", ID: "2", Limit: "one", Since: time.Now()})
		mine, err := claim(ctx, s, "e1", map[string]uint64{"a": 0}, lease/4, 1, one)
		if err != nil || len(mine) != 1 {
			t.Fatalf("%q %v", names(mine), err)
		}
		time.Sleep(lease / 2)
		theirs, err := claim(ctx, s, "e2", map[string]uint64{"b": 0}, time.Minute, 1, one)
		if err != nil || len(theirs) != 1 {
			t.Fatalf("the slot of a lease that ended: %q %v", names(theirs), err)
		}
		// Its run is no one else's, but the slot is.
		if err := s.Renew(ctx, "a", "1", mine[0].Epoch, time.Minute); !errors.Is(err, saga.ErrLost) {
			t.Fatalf("a slot taken back by a late renewal: %v", err)
		}
	})

	t.Run("a signal and a timer need no slot", func(t *testing.T) {
		s, ctx := open(t), t.Context()
		now := time.Now()
		one := saga.Limit{Name: "one", Slots: 1}
		old := now.Add(-time.Hour).Truncate(time.Millisecond)
		create(t, s,
			saga.Record{Saga: "a", ID: "holds", Limit: "one", Since: old.Add(-time.Hour)},
			saga.Record{Saga: "a", ID: "signalled", Limit: "one", Since: old},
			saga.Record{Saga: "a", ID: "timed", Limit: "one", Since: old, Wake: now, RetryAt: now.Add(time.Hour)},
			saga.Record{Saga: "a", ID: "waits", Limit: "one", Since: old, Wake: now.Add(time.Hour)},
		)
		sagas := map[string]uint64{"a": 0}
		if got, err := claim(ctx, s, "e1", sagas, time.Minute, 1, one); err != nil || !slices.Equal(names(got), []string{"a/holds"}) {
			t.Fatalf("claimed %q %v", names(got), err)
		}
		signalled(t, s, "signalled")
		got, err := claim(ctx, s, "e1", sagas, time.Minute, 10, one)
		if err != nil || !slices.Equal(names(got), []string{"a/signalled", "a/timed"}) {
			t.Fatalf("claimed %q %v", names(got), err)
		}
		for _, r := range got {
			// It has no slot, and its place; and it is due if its owner dies.
			if r.Limit != "" || !r.Since.Equal(old) || r.Wake.IsZero() || r.Wake.After(time.Now().Add(time.Second)) {
				t.Fatalf("claimed with no slot: %+v", r)
			}
			if err := s.Renew(ctx, "a", r.ID, r.Epoch, 0); err != nil {
				t.Fatal(err)
			}
		}
		if got, err := claim(ctx, s, "e2", sagas, time.Minute, 10, one); err != nil || len(got) != 2 {
			t.Fatalf("after their owner: %q %v", names(got), err)
		}
	})

	t.Run("a limit the claimer does not know is none", func(t *testing.T) {
		s, ctx := open(t), t.Context()
		now := time.Now()
		create(t, s,
			saga.Record{Saga: "a", ID: "1", Limit: "gone", Since: now.Add(-time.Minute)},
			saga.Record{Saga: "a", ID: "2", Limit: "gone", Since: now},
			saga.Record{Saga: "a", ID: "retries", Limit: "gone", RetryAt: now.Add(time.Hour), Since: now},
			saga.Record{Saga: "b", ID: "theirs", Limit: "gone", Since: now},
			saga.Record{Saga: "a", ID: "high", Wake: now, Priority: saga.High},
		)
		got, err := claim(ctx, s, "e1", map[string]uint64{"a": 0}, time.Minute, 10, saga.Limit{Name: "new", Slots: 1})
		if err != nil || !slices.Equal(names(got), []string{"a/high", "a/1", "a/2"}) {
			t.Fatalf("claimed %q %v", names(got), err)
		}
		if r := got[1]; r.Limit != "" || r.Wake.IsZero() {
			t.Fatalf("claimed with a limit its saga has not: %+v", r)
		}
	})

	t.Run("a saga under a limit is taken from older programs", func(t *testing.T) {
		s, ctx := open(t), t.Context()
		now := time.Now()
		one := saga.Limit{Name: "one", Slots: 1}
		older := func(owner string, n int) []saga.Record { // that know of no limit
			t.Helper()
			got, err := claim(ctx, s, owner, map[string]uint64{"a": 1, "b": 1}, time.Minute, n)
			if err != nil {
				t.Fatal(err)
			}
			return got
		}
		newer := func() []saga.Record {
			t.Helper()
			got, err := s.Claim(ctx, saga.ClaimSpec{Owner: "new", Lease: time.Minute, N: 10, Sagas: map[string]uint64{"a": 2}, Limits: []saga.Limit{one},
				Limited: map[string]map[string]string{"a": {"spends": "one"}}})
			if err != nil {
				t.Fatal(err)
			}
			return got.Runs
		}
		create(t, s,
			saga.Record{Saga: "a", ID: "spending", State: "spends", SagaVersion: 1, Wake: now.Add(-time.Hour)},
			saga.Record{Saga: "a", ID: "elsewhere", State: "rests", SagaVersion: 1, Wake: now.Add(-time.Minute)},
		)
		held := older("old", 2)
		if len(held) != 2 {
			t.Fatalf("the older program claimed %q", names(held))
		}
		create(t, s,
			saga.Record{Saga: "a", ID: "waits", State: "spends", SagaVersion: 2, Limit: "one", Since: now},
			saga.Record{Saga: "a", ID: "stuck", State: "spends", SagaVersion: 1, Status: saga.Stuck},
			saga.Record{Saga: "a", ID: "done", SagaVersion: 1, Status: saga.Done},
			saga.Record{Saga: "a", ID: "untouched", State: "rests", SagaVersion: 1, Wake: now.Add(time.Hour)},
		)
		// The older program is at the effect, which is under the limit now.
		if got := newer(); len(got) != 0 {
			t.Fatalf("claimed %q beside an older program at the effect", names(got))
		}
		create(t, s, saga.Record{Saga: "a", ID: "begun after", State: "spends", SagaVersion: 1, Wake: now.Add(time.Hour)},
			saga.Record{Saga: "b", ID: "another saga", SagaVersion: 1, Wake: now})
		for id, want := range map[string]uint64{"spending": 2, "elsewhere": 2, "waits": 2, "stuck": 2, "done": 1, "untouched": 2, "begun after": 2} {
			if r := stored(t, s, id); r.SagaVersion != want {
				t.Errorf("%s has version %d, want %d", id, r.SagaVersion, want)
			}
		}
		// An older program that has a limit of its own takes nothing back.
		if got, err := s.Claim(ctx, saga.ClaimSpec{Owner: "old", Lease: time.Minute, N: 10, Sagas: map[string]uint64{"a": 1}, Limits: []saga.Limit{one},
			Limited: map[string]map[string]string{"a": {"spends": "one"}}}); err != nil || len(got.Runs) != 0 {
			t.Fatalf("the older program claimed %q %v", names(got.Runs), err)
		}
		create(t, s, saga.Record{Saga: "a", ID: "begun last", State: "rests", SagaVersion: 1, Wake: now.Add(time.Hour)})
		if r := stored(t, s, "begun last"); r.SagaVersion != 2 {
			t.Errorf("begun after the older program's claim, at version %d", r.SagaVersion)
		}
		if err := s.Resume(ctx, "a", "stuck"); err != nil {
			t.Fatal(err)
		}
		if got := older("old", 10); !slices.Equal(names(got), []string{"b/another saga"}) {
			t.Fatalf("the older program claimed %q", names(got))
		}
		// Its save tells it that the run is no longer its to go on with; let
		// go, it frees the slot.
		spending := held[0]
		spending.Owner, spending.Wake = "", now.Add(time.Hour)
		if kept, err := s.Save(ctx, spending); err != nil || kept.SagaVersion != 2 {
			t.Fatalf("the older program's save: %+v %v", kept, err)
		}
		if got := newer(); !slices.Equal(names(got), []string{"a/waits", "a/stuck"}) || got[0].Limit != "one" || got[1].Limit != "" {
			t.Fatalf("claimed %q after the older program let go", names(got))
		}
		// A run that a newer program claimed with no slot has none, though its
		// state is under the limit: its owner will have it wait for one.
		waits := stored(t, s, "waits")
		waits.Owner, waits.Limit, waits.Status = "", "", saga.Done
		if _, err := s.Save(ctx, waits); err != nil {
			t.Fatal(err)
		}
		create(t, s, saga.Record{Saga: "a", ID: "next", State: "spends", SagaVersion: 2, Limit: "one", Since: now})
		if got := newer(); !slices.Equal(names(got), []string{"a/next"}) || got[0].Limit != "one" {
			t.Fatalf("claimed %+v beside a run with no slot", got)
		}
	})

	t.Run("a saga is left to older programs that keep its limits", func(t *testing.T) {
		s, ctx := open(t), t.Context()
		one, two := saga.Limit{Name: "one", Slots: 1}, saga.Limit{Name: "two", Slots: 1}
		many := map[string]string{"spends": "two"}
		for i := range 8 {
			many[strconv.Itoa(i)] = "one"
		}
		for i, at := range []struct {
			version uint64
			states  map[string]string
			least   uint64 // of the runs begun since
		}{
			{0, map[string]string{"spends": "one"}, 0},
			{1, map[string]string{"spends": "one"}, 0},
			{2, map[string]string{"spends": "one"}, 0},
			{1, map[string]string{"spends": "one"}, 0},
			{3, map[string]string{"spends": "two"}, 3}, // another limit
			{4, many, 4}, // and more of them
			{5, many, 4},
			{6, many, 4},
			{8, many, 8}, // what 7 has is not known
			{9, map[string]string{"spends": "two"}, 9},
		} {
			if _, err := s.Claim(ctx, saga.ClaimSpec{Owner: "e", Lease: time.Minute, N: 1, Sagas: map[string]uint64{"a": at.version},
				Limits: []saga.Limit{one, two}, Limited: map[string]map[string]string{"a": at.states}}); err != nil {
				t.Fatal(err)
			}
			id := strconv.Itoa(i)
			create(t, s, saga.Record{Saga: "a", ID: id})
			if r := stored(t, s, id); r.SagaVersion != at.least {
				t.Fatalf("after a claim at %d, under %v, a run begun has version %d, want %d", at.version, at.states, r.SagaVersion, at.least)
			}
		}
		for _, id := range []string{"0", "8"} {
			if r := stored(t, s, id); r.SagaVersion != 9 {
				t.Fatalf("run %s was left at version %d", id, r.SagaVersion)
			}
		}
	})

	t.Run("a run counted under a limit waits for another as its older program says", func(t *testing.T) {
		s, ctx := open(t), t.Context()
		one, two := saga.Limit{Name: "one", Slots: 1}, saga.Limit{Name: "two", Slots: 1}
		create(t, s, saga.Record{Saga: "a", ID: "1", State: "spends", SagaVersion: 1, Wake: time.Now()})
		held, err := claim(ctx, s, "old", map[string]uint64{"a": 1}, time.Minute, 1, two)
		if err != nil || len(held) != 1 {
			t.Fatalf("claimed %q %v", names(held), err)
		}
		newer := func() ([]saga.Record, error) {
			got, err := s.Claim(ctx, saga.ClaimSpec{Owner: "new", Lease: time.Minute, N: 1, Sagas: map[string]uint64{"a": 2}, Limits: []saga.Limit{one, two},
				Limited: map[string]map[string]string{"a": {"spends": "one", "sends": "two"}}})
			return got.Runs, err
		}
		if got, err := newer(); err != nil || len(got) != 0 {
			t.Fatalf("claimed %q %v from its owner", names(got), err)
		}
		if r := stored(t, s, "1"); r.Limit != "one" {
			t.Fatalf("an older program at the effect has %+v", r)
		}
		r := held[0]
		r.State, r.Owner, r.Wake, r.Limit, r.Since = "sends", "", time.Time{}, "two", time.Now()
		if _, err := s.Save(ctx, r); err != nil {
			t.Fatal(err)
		}
		if got, err := newer(); err != nil || len(got) != 1 || got[0].Limit != "two" {
			t.Fatalf("claimed %+v %v", got, err)
		}
	})

	t.Run("a run at work keeps its slot as its step moves to another limit", func(t *testing.T) {
		s, ctx := open(t), t.Context()
		one, two := saga.Limit{Name: "one", Slots: 1}, saga.Limit{Name: "two", Slots: 1}
		create(t, s,
			saga.Record{Saga: "a", ID: "spending", State: "spends", SagaVersion: 1, Limit: "one", Since: time.Now().Add(-time.Hour)},
			saga.Record{Saga: "b", ID: "waits", State: "spends", Limit: "one", Since: time.Now().Add(-time.Minute)},
		)
		held, err := claim(ctx, s, "old", map[string]uint64{"a": 1, "b": 0}, time.Minute, 10, one)
		if err != nil || !slices.Equal(names(held), []string{"a/spending"}) {
			t.Fatalf("claimed %q %v", names(held), err)
		}
		newer := func() []string {
			t.Helper()
			got, err := s.Claim(ctx, saga.ClaimSpec{Owner: "new", Lease: time.Minute, N: 10, Sagas: map[string]uint64{"a": 2, "b": 0},
				Limits: []saga.Limit{one, two}, Limited: map[string]map[string]string{"a": {"spends": "two"}, "b": {"spends": "one"}}})
			if err != nil {
				t.Fatal(err)
			}
			return names(got.Runs)
		}
		if got := newer(); len(got) != 0 {
			t.Fatalf("claimed %q with the slot held", got)
		}
		held[0].Owner, held[0].Limit = "", ""
		if _, err := s.Save(ctx, held[0]); err != nil {
			t.Fatal(err)
		}
		if got := newer(); !slices.Equal(got, []string{"b/waits"}) {
			t.Fatalf("claimed %q once the slot was let go", got)
		}
	})

	t.Run("slots are given apart", func(t *testing.T) {
		s, ctx := open(t), t.Context()
		spaced := saga.Limit{Name: "spaced", Slots: 2, Spacing: lease / 2}
		ask := func(n int) saga.Claimed {
			t.Helper()
			got, err := s.Claim(ctx, saga.ClaimSpec{Owner: "e1", Lease: time.Minute, N: n, Sagas: map[string]uint64{"a": 0}, Limits: []saga.Limit{spaced}})
			if err != nil {
				t.Fatal(err)
			}
			return got
		}
		if got := ask(10); len(got.Runs) != 0 || got.Again != 0 {
			t.Fatalf("with no run: %+v", got)
		}
		now := time.Now()
		create(t, s,
			saga.Record{Saga: "a", ID: "1", Limit: "spaced", Since: now.Add(-3 * time.Minute)},
			saga.Record{Saga: "a", ID: "2", Limit: "spaced", Since: now.Add(-2 * time.Minute)},
			saga.Record{Saga: "a", ID: "3", Limit: "spaced", Since: now.Add(-time.Minute)},
		)
		start := time.Now()
		got := ask(10)
		if !slices.Equal(names(got.Runs), []string{"a/1"}) || got.Again <= 0 || got.Again > spaced.Spacing {
			t.Fatalf("the first: %q, again in %v", names(got.Runs), got.Again)
		}
		if got := ask(10); time.Since(start) < spaced.Spacing && (len(got.Runs) != 0 || got.Again <= 0 || got.Again > spaced.Spacing) {
			t.Fatalf("too soon: %q, again in %v", names(got.Runs), got.Again)
		}
		for got = ask(10); len(got.Runs) == 0; got = ask(10) {
			if got.Again <= 0 {
				t.Fatalf("a slot is free, and a run waits for it: %+v", got)
			}
			time.Sleep(got.Again)
		}
		if took := time.Since(start); !slices.Equal(names(got.Runs), []string{"a/2"}) || took < spaced.Spacing-time.Millisecond {
			t.Fatalf("the second: %q, after %v", names(got.Runs), took)
		}
		// With both held, there is nothing to ask again for.
		if got.Again != 0 {
			t.Fatalf("no slot is free, and again in %v", got.Again)
		}
	})

	t.Run("claims at once share the slots", func(t *testing.T) {
		s, ctx := open(t), t.Context()
		const runs, slots, sagas = 24, 2, 3
		// Engines of different sagas find different runs for the same slot.
		for i := range runs {
			create(t, s, saga.Record{Saga: strconv.Itoa(i % sagas), ID: strconv.Itoa(i), Limit: "l", Since: time.Now().Add(-time.Minute)})
		}
		var held, done atomic.Int32
		var wg sync.WaitGroup
		deadline := time.Now().Add(time.Minute)
		for e := range 6 {
			wg.Go(func() {
				for done.Load() < runs && time.Now().Before(deadline) {
					got, err := claim(ctx, s, strconv.Itoa(e), map[string]uint64{strconv.Itoa(e % sagas): 0}, time.Minute, 2, saga.Limit{Name: "l", Slots: slots})
					if err != nil {
						t.Error(err)
						return
					}
					if n := held.Add(int32(len(got))); n > slots {
						t.Errorf("%d slots of %d given", n, slots)
					}
					time.Sleep(time.Millisecond)
					for _, r := range got {
						held.Add(-1) // before the save that gives it back
						r.Owner, r.Limit, r.Status = "", "", saga.Done
						if _, err := s.Save(ctx, r); err != nil {
							t.Error(err)
						}
						done.Add(1)
					}
				}
			})
		}
		wg.Wait()
		if done.Load() != runs {
			t.Fatalf("%d runs of %d claimed", done.Load(), runs)
		}
	})

	t.Run("what it returns is a copy", func(t *testing.T) {
		s, ctx := open(t), t.Context()
		data := []byte("abc")
		r, _, err := s.Create(ctx, saga.Record{Saga: "a", ID: "1", Data: data})
		if err != nil {
			t.Fatal(err)
		}
		data[0], r.Data[1] = 'X', 'Y'
		if got, _, _ := s.Get(ctx, "a", "1"); string(got.Data) != "abc" {
			t.Fatalf("data shared with the store: %q", got.Data)
		}
	})
}

// lease is how long claimOne's claims hold.
const lease = time.Second

// create adds runs to s.
func create(t *testing.T, s saga.Store, runs ...saga.Record) {
	t.Helper()
	for _, r := range runs {
		if kept, created, err := s.Create(t.Context(), r); err != nil || !created || kept.Priority != r.Priority || kept.Limit != r.Limit {
			t.Fatalf("create %s: %+v %v %v", r.ID, kept, created, err)
		}
	}
}

// signalled sends a signal to run id of saga "a".
func signalled(t *testing.T, s saga.Store, id string) {
	t.Helper()
	if err := s.Signal(t.Context(), "a", id, saga.Signal{Event: "x"}); err != nil {
		t.Fatal(err)
	}
}

// names are the runs' sagas and IDs.
func names(runs []saga.Record) []string {
	out := make([]string, len(runs))
	for i, r := range runs {
		out[i] = r.Saga + "/" + r.ID
	}
	return out
}

// claimOne claims the one run that is due, of saga "a".
func claimOne(t *testing.T, s saga.Store, owner string) saga.Record {
	t.Helper()
	got, err := claim(t.Context(), s, owner, map[string]uint64{"a": 0}, lease, 10)
	if err != nil || len(got) != 1 {
		t.Fatalf("claim by %s: %+v %v", owner, got, err)
	}
	return got[0]
}

// stored is run id of saga "a", as s keeps it.
func stored(t *testing.T, s saga.Store, id string) saga.Record {
	t.Helper()
	r, ok, err := s.Get(t.Context(), "a", id)
	if err != nil || !ok {
		t.Fatalf("get %s: %v %v", id, ok, err)
	}
	return r
}

// claim asks s for up to n runs of sagas, under limits, each for ttl.
func claim(ctx context.Context, s saga.Store, owner string, sagas map[string]uint64, ttl time.Duration, n int, limits ...saga.Limit) ([]saga.Record, error) {
	got, err := s.Claim(ctx, saga.ClaimSpec{Owner: owner, Lease: ttl, N: n, Sagas: sagas, Limits: limits})
	return got.Runs, err
}
