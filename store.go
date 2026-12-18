package fabrica

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"time"
)

const maxPersistedStateBytes = 64 << 20

// Store wraps a Scheduler state file with per-operation advisory file locking
// and atomic write-rename persistence so multiple processes on one host can
// share one durable inventory and recover safely across restarts.
type Store struct {
	mu       sync.Mutex
	path     string
	lockPath string
	opts     []Option
}

// OpenStore opens an existing durable scheduler state file at path or
// initializes it atomically from initial when absent. Existing files are
// validated and never silently overwritten.
func OpenStore(path string, initial Inventory, opts ...Option) (*Store, error) {
	st, err := newStoreHandle(path, opts...)
	if err != nil {
		return nil, err
	}
	if err := os.MkdirAll(filepath.Dir(st.path), 0o700); err != nil {
		return nil, err
	}
	err = st.withLock(func() error {
		if err := ensureRegularOrAbsent(st.path); err != nil {
			return err
		}
		if _, statErr := os.Lstat(st.path); errors.Is(statErr, os.ErrNotExist) {
			sched, err := NewScheduler(initial, st.opts...)
			if err != nil {
				return err
			}
			return writeStateAtomic(st.path, sched.ExportState())
		} else if statErr != nil {
			return statErr
		}
		_, err := st.loadLocked()
		return err
	})
	if err != nil {
		return nil, err
	}
	return st, nil
}

// OpenExistingStore opens and validates an existing durable scheduler state file.
func OpenExistingStore(path string, opts ...Option) (*Store, error) {
	st, err := newStoreHandle(path, opts...)
	if err != nil {
		return nil, err
	}
	err = st.withLock(func() error {
		_, err := st.loadLocked()
		return err
	})
	if err != nil {
		return nil, err
	}
	return st, nil
}

func newStoreHandle(path string, opts ...Option) (*Store, error) {
	trimmed := strings.TrimSpace(path)
	if trimmed == "" || trimmed != path || strings.IndexByte(path, 0) >= 0 {
		return nil, fmt.Errorf("%w: invalid store path %q", ErrInvalidInventory, path)
	}
	clean := filepath.Clean(path)
	return &Store{
		path:     clean,
		lockPath: clean + ".lock",
		opts:     slices.Clone(opts),
	}, nil
}

// Path returns the cleaned path to the persisted state file.
func (st *Store) Path() string { return st.path }

// Read executes fn against the latest persisted state under the store lock
// without modifying disk.
func (st *Store) Read(fn func(*Scheduler) error) error {
	if fn == nil {
		return nil
	}
	return st.withLock(func() error {
		s, err := st.loadLocked()
		if err != nil {
			return err
		}
		return fn(s)
	})
}

// Update loads the latest persisted state under the store lock, runs fn, and
// atomically persists the resulting state only if fn returns nil.
func (st *Store) Update(fn func(*Scheduler) error) error {
	if fn == nil {
		return nil
	}
	return st.withLock(func() error {
		s, err := st.loadLocked()
		if err != nil {
			return err
		}
		if err := fn(s); err != nil {
			return err
		}
		return writeStateAtomic(st.path, s.ExportState())
	})
}

func (st *Store) Reserve(req ReserveRequest) (Reservation, error) {
	var out Reservation
	err := st.Update(func(s *Scheduler) error {
		var rErr error
		out, rErr = s.Reserve(req)
		return rErr
	})
	return out, err
}

func (st *Store) ReserveWithPreemption(req ReserveRequest) (Reservation, []Reservation, error) {
	var (
		out     Reservation
		victims []Reservation
	)
	err := st.Update(func(s *Scheduler) error {
		var rErr error
		out, victims, rErr = s.ReserveWithPreemption(req)
		return rErr
	})
	return out, victims, err
}

func (st *Store) ReserveGroup(groupID string, reqs []ReserveRequest, opts GroupOptions) ([]Reservation, error) {
	var out []Reservation
	err := st.Update(func(s *Scheduler) error {
		var rErr error
		out, rErr = s.ReserveGroup(groupID, reqs, opts)
		return rErr
	})
	return out, err
}

func (st *Store) Extend(reservationID string, extra time.Duration) (Reservation, error) {
	var out Reservation
	err := st.Update(func(s *Scheduler) error {
		var rErr error
		out, rErr = s.Extend(reservationID, extra)
		return rErr
	})
	return out, err
}

func (st *Store) ExtendFenced(reservationID string, fenceToken uint64, extra time.Duration) (Reservation, error) {
	var out Reservation
	err := st.Update(func(s *Scheduler) error {
		var rErr error
		out, rErr = s.ExtendFenced(reservationID, fenceToken, extra)
		return rErr
	})
	return out, err
}

func (st *Store) Release(reservationID string) (Reservation, error) {
	var out Reservation
	err := st.Update(func(s *Scheduler) error {
		var rErr error
		out, rErr = s.Release(reservationID)
		return rErr
	})
	return out, err
}

func (st *Store) ReleaseFenced(reservationID string, fenceToken uint64) (Reservation, error) {
	var out Reservation
	err := st.Update(func(s *Scheduler) error {
		var rErr error
		out, rErr = s.ReleaseFenced(reservationID, fenceToken)
		return rErr
	})
	return out, err
}

func (st *Store) CheckCurrent(reservationID string, fenceToken uint64) (Reservation, error) {
	var out Reservation
	err := st.Read(func(s *Scheduler) error {
		var rErr error
		out, rErr = s.CheckCurrent(reservationID, fenceToken)
		return rErr
	})
	return out, err
}

func (st *Store) Expire() ([]Reservation, error) {
	var out []Reservation
	err := st.Update(func(s *Scheduler) error {
		out = s.Expire()
		return nil
	})
	return out, err
}

func (st *Store) Snapshot() (Snapshot, error) {
	var out Snapshot
	err := st.Read(func(s *Scheduler) error {
		out = s.Snapshot()
		return nil
	})
	return out, err
}

func (st *Store) UpsertMachine(m Machine) error {
	return st.Update(func(s *Scheduler) error { return s.UpsertMachine(m) })
}

func (st *Store) RemoveMachine(id string) error {
	return st.Update(func(s *Scheduler) error { return s.RemoveMachine(id) })
}

func (st *Store) SetCordoned(id string, cordoned bool) error {
	return st.Update(func(s *Scheduler) error { return s.SetCordoned(id, cordoned) })
}

func (st *Store) withLock(fn func() error) error {
	st.mu.Lock()
	defer st.mu.Unlock()
	if err := ensureRegularOrAbsent(st.lockPath); err != nil {
		return err
	}
	lf, err := os.OpenFile(st.lockPath, os.O_CREATE|os.O_RDWR, 0o600)
	if err != nil {
		return err
	}
	defer lf.Close()
	if err := flockExclusive(lf); err != nil {
		return err
	}
	defer func() { _ = funlock(lf) }()
	return fn()
}

func (st *Store) loadLocked() (*Scheduler, error) {
	info, err := os.Lstat(st.path)
	if err != nil {
		return nil, err
	}
	if !info.Mode().IsRegular() {
		return nil, fmt.Errorf("%w: state path %q is not a regular file", ErrCorruptState, st.path)
	}
	if info.Size() > maxPersistedStateBytes {
		return nil, fmt.Errorf("%w: state file %q exceeds %d bytes", ErrCorruptState, st.path, maxPersistedStateBytes)
	}
	f, err := os.Open(st.path)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	var parsed State
	if err := decodeStrictJSON(io.LimitReader(f, maxPersistedStateBytes+1), &parsed); err != nil {
		return nil, fmt.Errorf("%w: %v", ErrCorruptState, err)
	}
	return RestoreScheduler(parsed, st.opts...)
}

func ensureRegularOrAbsent(path string) error {
	info, err := os.Lstat(path)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	if !info.Mode().IsRegular() {
		return fmt.Errorf("%w: %q is not a regular file", ErrCorruptState, path)
	}
	return nil
}

func writeStateAtomic(path string, state State) error {
	data, err := json.Marshal(state)
	if err != nil {
		return err
	}
	data = append(data, '\n')
	if len(data) > maxPersistedStateBytes {
		return fmt.Errorf("%w: update would exceed %d-byte state limit", ErrOverflow, maxPersistedStateBytes)
	}
	dir := filepath.Dir(path)
	tmp, err := os.CreateTemp(dir, "."+filepath.Base(path)+".tmp-*")
	if err != nil {
		return err
	}
	tmpName := tmp.Name()
	cleanup := true
	defer func() {
		if cleanup {
			_ = os.Remove(tmpName)
		}
	}()
	if err := tmp.Chmod(0o600); err != nil {
		_ = tmp.Close()
		return err
	}
	if _, err := tmp.Write(data); err != nil {
		_ = tmp.Close()
		return err
	}
	if err := tmp.Sync(); err != nil {
		_ = tmp.Close()
		return err
	}
	if err := tmp.Close(); err != nil {
		return err
	}
	if err := ensureRegularOrAbsent(path); err != nil {
		return err
	}
	if err := os.Rename(tmpName, path); err != nil {
		return err
	}
	cleanup = false
	if df, err := os.Open(dir); err == nil {
		_ = df.Sync()
		_ = df.Close()
	}
	return nil
}
