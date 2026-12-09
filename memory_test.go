package saga_test

import (
	"testing"

	"braid.services/saga"
	"braid.services/saga/sagatest"
)

// Guards I01, I05, I07.
func TestMemoryStore(t *testing.T) {
	sagatest.Store(t, func(*testing.T) saga.Store { return saga.Memory() })
}
