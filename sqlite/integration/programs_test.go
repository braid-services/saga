package integration

import (
	"bytes"
	"context"
	"database/sql"
	"fmt"
	"os"
	"os/exec"
	"sync"
	"testing"
	"time"

	"braid.services/saga"
	"braid.services/saga/sqlite"
)

const programRuns, programSignals = 10, 5

// program is what TestPrograms runs several of on one file: it creates the
// runs, if another has not, sends each its signals, and then claims what is
// due, taking the signals, until nothing is. It prints a line for each
// signal it took.
func program(ctx context.Context, path string) error {
	db, err := sql.Open(modernc.name, modernc.dsn(path))
	if err != nil {
		return err
	}
	s, err := sqlite.NewStore(db, "sagas")
	if err != nil {
		return err
	}
	if err := s.Migrate(ctx); err != nil {
		return err
	}
	for i := range programRuns {
		id := fmt.Sprint(i)
		if _, _, err := s.Create(ctx, saga.Record{Saga: "a", ID: id}); err != nil {
			return err
		}
		for range programSignals {
			if err := s.Signal(ctx, "a", id, saga.Signal{Event: "x"}); err != nil {
				return err
			}
		}
	}
	for {
		got, err := claim(ctx, s, fmt.Sprint(os.Getpid()), map[string]uint64{"a": 0}, time.Minute, 3)
		if err != nil || len(got) == 0 {
			return err
		}
		for _, r := range got {
			for _, sig := range r.Inbox {
				fmt.Printf("%s/%d\n", r.ID, sig.Seq)
				r.Consumed, r.Seen = append(r.Consumed, sig.Seq), sig.Seq
			}
			r.Owner = ""
			if _, err := s.Save(ctx, r); err != nil {
				return err
			}
		}
	}
}

// Programs that start at once on one file, with no busy_timeout, make its
// tables once, and share its runs: none of them fails for a lock, and each
// signal is taken once, by one of them.
func TestPrograms(t *testing.T) {
	const programs = 4
	path := file(t)
	must(t, modernc.open(t, path).PingContext(t.Context())) // makes the file one with a WAL
	var mu sync.Mutex
	taken := map[string]int{}
	var wg sync.WaitGroup
	for range programs {
		wg.Go(func() {
			cmd := exec.CommandContext(t.Context(), os.Args[0])
			cmd.Env = append(os.Environ(), "SAGA_SQLITE_PROGRAM="+path)
			var stderr bytes.Buffer
			cmd.Stderr = &stderr
			out, err := cmd.Output()
			if err != nil {
				t.Errorf("%v: %s", err, &stderr)
			}
			mu.Lock()
			defer mu.Unlock()
			for line := range bytes.Lines(out) {
				taken[string(line)]++
			}
		})
	}
	wg.Wait()
	if len(taken) != programs*programRuns*programSignals {
		t.Errorf("%d signals taken, of %d", len(taken), programs*programRuns*programSignals)
	}
	for sig, n := range taken {
		if n != 1 {
			t.Errorf("signal %q taken %d times", sig, n)
		}
	}
}
