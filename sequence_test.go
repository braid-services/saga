package saga_test

import (
	"context"
	"errors"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"google.golang.org/protobuf/types/known/wrapperspb"

	"braid.services/proc/proctest"
	"braid.services/saga"
)

type stage = saga.Run[saga.Stage, text]

// note is a step, or an undo, that notes its name in the run's data, and
// fails for good if the data, as the run began, names it.
func note(name string) saga.Effect[saga.Stage, text] {
	return func(_ context.Context, r *stage) error {
		if strings.Contains(r.Data.Value, "!"+name+" ") {
			return saga.Permanent(errors.New(name + " refused"))
		}
		r.Data.Value += name + " "
		return nil
	}
}

func order(t *testing.T) *saga.Definition[saga.Stage, text] {
	t.Helper()
	d, err := saga.Sequence("order",
		saga.Step("reserve", note("reserve")).Undo(note("release")),
		saga.Step("check", note("check")), // nothing to undo
		saga.Step("charge", note("charge"), saga.Attempts(2), saga.Backoff(time.Second, time.Second)).Undo(note("refund"), saga.Attempts(1)).Pivot(),
		saga.Step("ship", note("ship")).Undo(note("never")), // past the pivot: not undone
	)
	if err != nil {
		t.Fatal(err)
	}
	return d
}

// Guards I08.
func TestSequence(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		d := order(t)
		e, _ := start(t, d)
		for id, tc := range map[string]struct {
			data   string // what refuses, as "!name "
			stage  saga.Stage
			status saga.Status
			did    string
			cause  string
		}{
			"done":               {"", saga.StageDone, saga.Done, "reserve check charge ship ", ""},
			"first refused":      {"!reserve ", saga.StageFailed, saga.Done, "release ", "reserve refused"},
			"second refused":     {"!check ", saga.StageFailed, saga.Done, "reserve release ", "check refused"},
			"pivot refused":      {"!charge ", saga.StageFailed, saga.Done, "reserve check refund release ", "charge refused"},
			"after the pivot":    {"!ship ", "ship", saga.Stuck, "reserve check charge ", ""},
			"an undo that fails": {"!charge !refund ", "undo charge", saga.Stuck, "reserve check ", "charge refused"},
		} {
			if _, err := d.Begin(t.Context(), e, id, wrapperspb.String(tc.data)); err != nil {
				t.Fatal(err)
			}
			s, err := d.Wait(bounded(t), e, id)
			if err != nil {
				t.Fatal(err)
			}
			if did := strings.TrimPrefix(s.Data.Value, tc.data); s.State != tc.stage || s.Status != tc.status || did != tc.did || s.Cause != tc.cause {
				t.Errorf("%s: %+v, did %q", id, s, did)
			}
		}
	})
}

// A Sequence's events are its own: an event of the same name that NewEvent
// makes is another, which no transition of it takes.
// Guards I08.
func TestASequencesEventsAreItsOwn(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		n := proctest.New(t, "a").Node("a")
		for _, d := range []saga.Saga{
			order(t).AcceptSignal(saga.NewEvent[saga.Unit]("done")),
			order(t).After("reserve", time.Second, saga.NewEvent[saga.Unit]("failed")),
		} {
			if _, err := saga.Start(n, saga.Config{Store: saga.Memory()}, d); err == nil || !strings.Contains(err.Error(), "which no transition takes") {
				t.Errorf("a Sequence that takes a caller's event: %v", err)
			}
		}
		// A step that fires one fails for good, and is undone.
		d, err := saga.Sequence("forged",
			saga.Step("a", func(_ context.Context, r *stage) error {
				return r.Fire(saga.NewEvent[saga.Unit]("done"))
			}).Undo(note("undo-a")),
			saga.Step("b", note("b")))
		if err != nil {
			t.Fatal(err)
		}
		e := engine(t, n, saga.Memory(), d)
		if _, err := d.Begin(t.Context(), e, "1", wrapperspb.String("")); err != nil {
			t.Fatal(err)
		}
		s, err := d.Wait(bounded(t), e, "1")
		if err != nil || s.State != saga.StageFailed || s.Data.Value != "undo-a " || !strings.Contains(s.Cause, `no transition from a on "done"`) {
			t.Fatalf("%+v %v", s, err)
		}
	})
}

func TestSequenceRefuses(t *testing.T) {
	ok := note("x")
	for want, steps := range map[string][]*saga.StepSpec[text]{
		"needs a step":          nil,
		`"" cannot name a step`: {saga.Step("", ok)},
		`"done" cannot name`:    {saga.Step("done", ok)},
		`"failed" cannot name`:  {saga.Step("failed", ok)},
		`"undo x" cannot name`:  {saga.Step("undo x", ok)},
		`two steps named "a"`:   {saga.Step("a", ok), saga.Step("a", ok)},
		"Backoff needs":         {saga.Step("a", ok, saga.Backoff(0, 0))},
	} {
		if _, err := saga.Sequence("bad", steps...); err == nil || !strings.Contains(err.Error(), want) {
			t.Errorf("want %q, got %v", want, err)
		}
	}
}
