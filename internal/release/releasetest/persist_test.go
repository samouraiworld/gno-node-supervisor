package releasetest

import (
	"bytes"
	"os"
	"path/filepath"
	"testing"
)

func TestSaveLoadCA(t *testing.T) {
	dir := t.TempDir()
	s, err := NewSigner()
	if err != nil {
		t.Fatal(err)
	}
	if err := s.SaveCA(dir); err != nil {
		t.Fatal(err)
	}
	for _, f := range []string{CACertFile, CAKeyFile} {
		fi, err := os.Stat(filepath.Join(dir, f))
		if err != nil {
			t.Fatal(err)
		}
		if fi.Mode().Perm() != 0o600 {
			t.Errorf("%s has mode %v, want 0600", f, fi.Mode().Perm())
		}
	}
	loaded, err := LoadSigner(dir)
	if err != nil {
		t.Fatal(err)
	}
	want, _ := s.TrustedRootJSON()
	got, _ := loaded.TrustedRootJSON()
	if !bytes.Equal(want, got) {
		t.Error("the loaded authority has another trusted root")
	}

	// A key of another authority is refused.
	other, _ := NewSigner()
	otherDir := t.TempDir()
	if err := other.SaveCA(otherDir); err != nil {
		t.Fatal(err)
	}
	key, _ := os.ReadFile(filepath.Join(otherDir, CAKeyFile))
	if err := os.WriteFile(filepath.Join(dir, CAKeyFile), key, 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := LoadSigner(dir); err == nil {
		t.Error("a mismatched key was accepted")
	}
}
