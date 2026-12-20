package saga

import (
	"cmp"
	"context"
	"maps"
	"slices"
	"sync"
	"time"
)

// Memory returns a Store that keeps the runs in memory: for tests, and for
// sagas that need not outlast their program. Engines on several nodes of one
// program may share it.
func Memory() Store {
	return &memory{runs: map[runKey]*Record{}, given: map[string]time.Time{}, taken: map[string]taken{}}
}

type runKey struct{ saga, id string }

type memory struct {
	mu   sync.Mutex
	runs map[runKey]*Record
	// given is when a slot of each limit was last given.
	given map[string]time.Time
	// taken are the sagas that came under a limit.
	taken map[string]taken
}

// taken is a saga that came under a limit: the least version of its runs
// since, the last that claimed, and the limits of its states there, the same
// at each version from the least on.
type taken struct {
	floor, version uint64
	states         map[string]string
}

// due reports whether the run has something to do that needs no slot.
func (r *Record) due(now time.Time) bool {
	return !r.Wake.IsZero() && !r.Wake.After(now) || r.unseen()
}

// readyBy has the run's place be t at the latest, if t is set.
func (r *Record) readyBy(t time.Time) {
	if !t.IsZero() {
		r.Since = soonest(r.Since, t)
	}
}

// clone copies r with slices of its own: what a store hands out is not what
// it keeps.
func clone(r *Record) Record {
	c := *r
	c.Data = slices.Clone(r.Data)
	c.Inbox = slices.Clone(r.Inbox)
	c.Consumed = nil
	return c
}

func (m *memory) Create(_ context.Context, r Record) (Record, bool, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	k := runKey{r.Saga, r.ID}
	if have, ok := m.runs[k]; ok {
		return clone(have), false, nil
	}
	now := time.Now()
	kept := clone(&r)
	kept.Inbox, kept.Seen, kept.Epoch, kept.Owner, kept.LeaseUntil = nil, 0, 0, "", time.Time{}
	kept.Revision, kept.CreatedAt, kept.UpdatedAt = 1, now, now
	kept.SagaVersion = max(kept.SagaVersion, m.taken[r.Saga].floor)
	kept.readyBy(kept.Wake)
	m.runs[k] = &kept
	return clone(&kept), true, nil
}

func (m *memory) Claim(_ context.Context, c ClaimSpec) (Claimed, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	now := time.Now()
	for saga, states := range c.Limited {
		m.raise(saga, c.Sagas[saga], states, now)
	}
	limits := map[string]Limit{}
	for _, l := range c.Limits {
		limits[l.Name] = l
	}
	held := map[string]int{}
	var ready []*Record
	for _, r := range m.runs {
		if r.LeaseUntil.After(now) { // a run with no owner has no lease
			held[r.Limit]++
			continue
		}
		version, runs := c.Sagas[r.Saga]
		if r.Status == Active && runs && r.SagaVersion <= version && (r.due(now) || r.Limit != "" && !r.RetryAt.After(now)) {
			ready = append(ready, r)
		}
	}
	slices.SortFunc(ready, func(a, b *Record) int {
		return cmp.Or(cmp.Compare(b.Priority, a.Priority), a.Since.Compare(b.Since), cmp.Compare(a.Saga, b.Saga), cmp.Compare(a.ID, b.ID))
	})
	var out Claimed
	for _, r := range ready {
		if len(out.Runs) >= c.N {
			break
		}
		if l, known := limits[r.Limit]; known && !r.due(now) {
			wait := m.given[l.Name].Add(l.Spacing).Sub(now)
			switch {
			case held[l.Name] >= l.Slots:
				continue
			case wait > 0:
				out.Again = min(cmp.Or(out.Again, wait), wait)
				continue
			}
			held[l.Name]++
			m.given[l.Name] = now
		} else if r.Limit != "" {
			r.Limit, r.Wake = "", now
		}
		r.Owner, r.LeaseUntil = c.Owner, now.Add(c.Lease)
		r.Epoch++
		r.Revision++
		out.Runs = append(out.Runs, clone(r))
	}
	return out, nil
}

// raise takes a saga that is under limits at version, by state, from the
// programs of lower versions, unless they keep the same limits.
func (m *memory) raise(saga string, version uint64, states map[string]string, now time.Time) {
	at, ok := m.taken[saga]
	if ok && version <= at.version {
		return
	}
	if ok && version == at.version+1 && maps.Equal(states, at.states) {
		at.version = version
		m.taken[saga] = at
		return
	}
	m.taken[saga] = taken{version, version, maps.Clone(states)}
	for k, r := range m.runs {
		if k.saga != saga || r.Status == Done {
			continue
		}
		r.SagaVersion = max(r.SagaVersion, version)
		if r.LeaseUntil.After(now) {
			r.Limit = cmp.Or(r.Limit, states[r.State])
		}
	}
}

func (m *memory) Save(_ context.Context, r Record) (Record, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	have, ok := m.runs[runKey{r.Saga, r.ID}]
	if !ok || have.Epoch != r.Epoch {
		return Record{}, ErrLost
	}
	now := time.Now()
	inbox := slices.DeleteFunc(have.Inbox, func(s Signal) bool { return slices.Contains(r.Consumed, s.Seq) })
	created, version, owner, until := have.CreatedAt, have.Revision, have.Owner, have.LeaseUntil
	r.Priority = have.Priority
	r.SagaVersion = max(r.SagaVersion, have.SagaVersion)
	*have = clone(&r)
	have.Inbox, have.CreatedAt, have.Revision, have.UpdatedAt = inbox, created, version+1, now
	have.Owner, have.LeaseUntil = owner, until
	if r.Owner == "" {
		have.Owner, have.LeaseUntil = "", time.Time{}
	}
	have.readyBy(have.Wake)
	if have.unseen() {
		have.readyBy(now)
	}
	return clone(have), nil
}

func (m *memory) Renew(_ context.Context, saga, id string, epoch uint64, ttl time.Duration) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	have, ok := m.runs[runKey{saga, id}]
	now := time.Now()
	if !ok || have.Epoch != epoch || have.Owner == "" || have.Limit != "" && !have.LeaseUntil.After(now) {
		return ErrLost
	}
	have.LeaseUntil = now.Add(ttl)
	return nil
}

func (m *memory) Signal(_ context.Context, saga, id string, s Signal) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	have, ok := m.runs[runKey{saga, id}]
	switch {
	case !ok:
		return ErrNoRun
	case have.Status == Done:
		return ErrEnded
	case len(have.Inbox) >= MaxInbox:
		return ErrInboxFull
	}
	now := time.Now()
	s.Seq = have.Seen + 1
	if n := len(have.Inbox); n > 0 {
		s.Seq = max(s.Seq, have.Inbox[n-1].Seq+1)
	}
	s.Payload = slices.Clone(s.Payload)
	have.Inbox = append(have.Inbox, s)
	have.readyBy(now)
	have.SagaVersion = max(have.SagaVersion, s.Version)
	have.Revision++
	have.UpdatedAt = now
	return nil
}

func (m *memory) Resume(_ context.Context, saga, id string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	have, ok := m.runs[runKey{saga, id}]
	if !ok {
		return ErrNoRun
	}
	if have.Status == Stuck {
		now := time.Now()
		have.Status, have.Attempts, have.Wake, have.Since, have.RetryAt = Active, 0, now, now, time.Time{}
		have.Revision++
		have.UpdatedAt = now
	}
	return nil
}

func (m *memory) Get(_ context.Context, saga, id string) (Record, bool, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	have, ok := m.runs[runKey{saga, id}]
	if !ok {
		return Record{}, false, nil
	}
	return clone(have), true, nil
}

func (m *memory) List(_ context.Context, saga string) ([]Record, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	var out []Record
	for k, r := range m.runs {
		if k.saga == saga {
			out = append(out, clone(r))
		}
	}
	slices.SortFunc(out, func(a, b Record) int { return cmp.Compare(a.ID, b.ID) })
	return out, nil
}
