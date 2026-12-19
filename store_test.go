package sorana_test

import (
	"maps"
	"os"
	"path/filepath"
	"testing"

	sorana "drkr.io/sorana-client-go"
)

// A FileStore reopened from its file has the saved seqs, without the
// Sessions it forgot.
func TestFileStorePersists(t *testing.T) {
	path := filepath.Join(t.TempDir(), "state.json")
	s, err := sorana.NewFileStore(path)
	if err != nil {
		t.Fatal(err)
	}
	for _, step := range []error{s.Save("a", 3), s.Save("b", 9), s.Save("a", 4), s.Delete("b"), s.Save("c", 1)} {
		if step != nil {
			t.Fatal(step)
		}
	}
	reopened, err := sorana.NewFileStore(path)
	if err != nil {
		t.Fatal(err)
	}
	got, err := reopened.Load()
	if err != nil {
		t.Fatal(err)
	}
	if want := map[string]uint64{"a": 4, "c": 1}; !maps.Equal(got, want) {
		t.Errorf("reopened store %v, want %v", got, want)
	}
	entries, err := os.ReadDir(filepath.Dir(path))
	if err != nil {
		t.Fatal(err)
	}
	if len(entries) != 1 {
		t.Errorf("store directory holds %d files, want only the store", len(entries))
	}
}

func TestFileStoreRejectsCorruptFile(t *testing.T) {
	path := filepath.Join(t.TempDir(), "state.json")
	if err := os.WriteFile(path, []byte("{not json"), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := sorana.NewFileStore(path); err == nil {
		t.Error("NewFileStore accepted a corrupt file")
	}
}
