package planstore

import (
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"sync"
)

// liveState is what Sortie writes about stories while it runs them: the
// workflow states it moves an approved story through, its comments and its
// labels. None of it is a decision. It is kept in a file of its own so that
// it survives a restart, and it can be thrown away: the store says again
// which stories may run.
type liveState struct {
	Version int                   `json:"version"`
	Issues  map[string]*liveIssue `json:"issues"`
	NextID  int                   `json:"next_comment_id"`
}

type liveIssue struct {
	State    string        `json:"state,omitempty"`
	Comments []liveComment `json:"comments,omitempty"`
	Labels   []liveLabel   `json:"labels,omitempty"`
}

type liveComment struct {
	ID        string `json:"id"`
	Author    string `json:"author"`
	Body      string `json:"body"`
	CreatedAt string `json:"created_at"`
}

// liveLabel is one label write: the label's latest spelling and whether the
// issue carries it.
type liveLabel struct {
	Label   string `json:"label"`
	Present bool   `json:"present"`
}

const liveStateVersion = 1

// liveFile reads and writes the live state file. Each write replaces the
// file whole, through a temporary file in the same directory.
type liveFile struct {
	path string
	mu   sync.Mutex
	st   *liveState
}

func newLiveFile(path string) *liveFile { return &liveFile{path: path} }

// with runs fn on the loaded state under the lock, and writes the state
// back when fn reports a change.
func (f *liveFile) with(fn func(*liveState) (bool, error)) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.st == nil {
		st, err := readLive(f.path)
		if err != nil {
			return err
		}
		f.st = st
	}
	changed, err := fn(f.st)
	if err != nil || !changed {
		return err
	}
	return writeLive(f.path, f.st)
}

func readLive(path string) (*liveState, error) {
	raw, err := os.ReadFile(path) //nolint:gosec // G304: the workflow's own state file
	if errors.Is(err, fs.ErrNotExist) {
		return &liveState{Version: liveStateVersion, Issues: map[string]*liveIssue{}}, nil
	}
	if err != nil {
		return nil, fmt.Errorf("reading the plan-store live state %s: %w", path, err)
	}
	var st liveState
	if err := json.Unmarshal(raw, &st); err != nil {
		return nil, fmt.Errorf("the plan-store live state %s is not valid JSON: %w", path, err)
	}
	if st.Version != liveStateVersion {
		return nil, fmt.Errorf("the plan-store live state %s has version %d; this Sortie reads version %d", path, st.Version, liveStateVersion)
	}
	if st.Issues == nil {
		st.Issues = map[string]*liveIssue{}
	}
	return &st, nil
}

func writeLive(path string, st *liveState) error {
	raw, err := json.MarshalIndent(st, "", "  ")
	if err != nil {
		return err
	}
	dir := filepath.Dir(path)
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return err
	}
	tmp, err := os.CreateTemp(dir, ".plan-store-*.json")
	if err != nil {
		return err
	}
	if _, err := tmp.Write(append(raw, '\n')); err != nil {
		_ = tmp.Close()
		_ = os.Remove(tmp.Name())
		return err
	}
	if err := tmp.Sync(); err != nil {
		_ = tmp.Close()
		_ = os.Remove(tmp.Name())
		return err
	}
	if err := tmp.Close(); err != nil {
		_ = os.Remove(tmp.Name())
		return err
	}
	return os.Rename(tmp.Name(), path)
}

func (st *liveState) issue(id string) *liveIssue {
	if st.Issues[id] == nil {
		st.Issues[id] = &liveIssue{}
	}
	return st.Issues[id]
}
