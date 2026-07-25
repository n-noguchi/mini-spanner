package store

import (
	"archive/tar"
	"io"
	"os"
	"path/filepath"
	"strings"
)

// SnapshotTo writes a tarball of the data directory (SQLite files) into w.
// It is used by the Raft FSM to ship snapshots to followers.
func (s *Store) SnapshotTo(w io.Writer) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	// Flush is best-effort; modernc/sqlite WAL checkpoints happen automatically.
	tw := tar.NewWriter(w)
	defer tw.Close()
	return filepath.Walk(s.rootDir, func(path string, info os.FileInfo, err error) error {
		if err != nil {
			return err
		}
		if info.IsDir() {
			return nil
		}
		// Only include .db / .db-* files. Skip raft.db and snapshots dir.
		base := filepath.Base(path)
		if strings.Contains(path, string(filepath.Separator)+"snapshots"+string(filepath.Separator)) {
			return nil
		}
		if strings.HasSuffix(base, "raft.db") {
			return nil
		}
		if !strings.HasSuffix(base, ".db") && !strings.Contains(base, ".db-") && base != "_meta.db" {
			// include *.db, *_meta.db, and WAL/shm sidecar files (modernc uses .db-* prefix).
			return nil
		}
		rel, err := filepath.Rel(s.rootDir, path)
		if err != nil {
			return err
		}
		hdr := &tar.Header{
			Name: rel,
			Mode: 0o644,
			Size: info.Size(),
		}
		if err := tw.WriteHeader(hdr); err != nil {
			return err
		}
		f, err := os.Open(path)
		if err != nil {
			return err
		}
		_, err = io.Copy(tw, f)
		f.Close()
		return err
	})
}

// RestoreFrom replaces the data directory content with the provided tarball.
func (s *Store) RestoreFrom(r io.Reader) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	// Close all open databases so files can be overwritten.
	for name, d := range s.dbs {
		_ = d.db.Close()
		delete(s.dbs, name)
	}
	if s.meta != nil {
		_ = s.meta.Close()
	}
	// Wipe existing data files (keep raft dir).
	entries, _ := os.ReadDir(s.rootDir)
	for _, e := range entries {
		if e.Name() == "snapshots" || strings.HasSuffix(e.Name(), "raft.db") {
			continue
		}
		_ = os.RemoveAll(filepath.Join(s.rootDir, e.Name()))
	}
	tr := tar.NewReader(r)
	for {
		hdr, err := tr.Next()
		if err == io.EOF {
			break
		}
		if err != nil {
			return err
		}
		dst := filepath.Join(s.rootDir, hdr.Name)
		if err := os.MkdirAll(filepath.Dir(dst), 0o755); err != nil {
			return err
		}
		f, err := os.Create(dst)
		if err != nil {
			return err
		}
		if _, err := io.Copy(f, tr); err != nil {
			f.Close()
			return err
		}
		f.Close()
	}
	// Re-open the meta database.
	metaPath := filepath.Join(s.rootDir, "_meta.db")
	meta, err := openSQLite(metaPath)
	if err != nil {
		return err
	}
	s.meta = meta
	return nil
}
