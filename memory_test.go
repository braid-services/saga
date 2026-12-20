package saga_test

import (
	"testing"

	"braid.services/saga"
	"braid.services/saga/sagatest"
)

// Guards I01, I05, I07, I13, I14, I15.
func TestMemoryStore(t *testing.T) {
	sagatest.Store(t, func(*testing.T) saga.Store { return saga.Memory() })
}

// A signal's payload is the store's own: its sender may use the buffer again.
func TestMemoryKeepsItsOwnPayload(t *testing.T) {
	s, ctx := saga.Memory(), t.Context()
	if _, _, err := s.Create(ctx, saga.Record{Saga: "a", ID: "1"}); err != nil {
		t.Fatal(err)
	}
	b := []byte("paid")
	if err := s.Signal(ctx, "a", "1", saga.Signal{Event: "ev", Payload: b}); err != nil {
		t.Fatal(err)
	}
	clear(b)
	if r, _, err := s.Get(ctx, "a", "1"); err != nil || len(r.Inbox) != 1 || string(r.Inbox[0].Payload) != "paid" {
		t.Fatalf("inbox %+v, %v", r.Inbox, err)
	}
}
