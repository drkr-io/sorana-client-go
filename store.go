package sorana

import (
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"maps"
	"os"
	"path/filepath"
	"sync"
)

// Store persists, per Session, the last seq the Agent processed, so a
// restarted Agent resumes its Sessions without losing or repeating a
// message. Implementations must be safe for concurrent use.
type Store interface {
	// Load returns every Session's last processed seq.
	Load() (map[string]uint64, error)
	// Save records that the Agent processed the Session's messages up to
	// and including lastSeq.
	Save(sessionID string, lastSeq uint64) error
	// Delete forgets a Session that has ended.
	Delete(sessionID string) error
}

// MemoryStore is a Store that lives only as long as the process: it
// resumes Sessions across reconnects but not across restarts.
type MemoryStore struct {
	mu   sync.Mutex
	seqs map[string]uint64
}

// Load implements Store.
func (s *MemoryStore) Load() (map[string]uint64, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return maps.Clone(s.seqs), nil
}

// Save implements Store.
func (s *MemoryStore) Save(sessionID string, lastSeq uint64) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.seqs == nil {
		s.seqs = map[string]uint64{}
	}
	s.seqs[sessionID] = lastSeq
	return nil
}

// Delete implements Store.
func (s *MemoryStore) Delete(sessionID string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	delete(s.seqs, sessionID)
	return nil
}

// FileStore is a Store kept in a JSON file. Every change rewrites the
// file atomically and syncs it before the rename, so a crash leaves
// either the old or the new state, never a torn one. Agent traffic is
// low-rate text, so a write per message is cheap.
type FileStore struct {
	path string
	mu   sync.Mutex
	seqs map[string]uint64
}

// NewFileStore opens the store at path, reading it if it exists. Its
// directory must exist.
func NewFileStore(path string) (*FileStore, error) {
	s := &FileStore{path: path, seqs: map[string]uint64{}}
	b, err := os.ReadFile(path)
	switch {
	case errors.Is(err, fs.ErrNotExist):
		return s, nil
	case err != nil:
		return nil, fmt.Errorf("sorana: read store: %w", err)
	}
	if err := json.Unmarshal(b, &s.seqs); err != nil {
		return nil, fmt.Errorf("sorana: store %s: %w", path, err)
	}
	return s, nil
}

// Load implements Store.
func (s *FileStore) Load() (map[string]uint64, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return maps.Clone(s.seqs), nil
}

// Save implements Store.
func (s *FileStore) Save(sessionID string, lastSeq uint64) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if old, ok := s.seqs[sessionID]; ok && old == lastSeq {
		return nil
	}
	s.seqs[sessionID] = lastSeq
	return s.write()
}

// Delete implements Store.
func (s *FileStore) Delete(sessionID string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, ok := s.seqs[sessionID]; !ok {
		return nil
	}
	delete(s.seqs, sessionID)
	return s.write()
}

// write replaces the file with the current state. Call it with s.mu held.
func (s *FileStore) write() error {
	b, err := json.Marshal(s.seqs)
	if err != nil {
		return err
	}
	f, err := os.CreateTemp(filepath.Dir(s.path), filepath.Base(s.path)+".*.tmp")
	if err != nil {
		return fmt.Errorf("sorana: write store: %w", err)
	}
	tmp := f.Name()
	_, err = f.Write(b)
	if err == nil {
		err = f.Sync()
	}
	if cerr := f.Close(); err == nil {
		err = cerr
	}
	if err == nil {
		err = os.Rename(tmp, s.path)
	}
	if err != nil {
		_ = os.Remove(tmp)
		return fmt.Errorf("sorana: write store: %w", err)
	}
	return nil
}
