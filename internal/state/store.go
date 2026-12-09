package state

import (
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"time"

)

var ErrNotFound = errors.New("upgrade state not found")

type Store struct{ dir string }

type CurrentRecord struct {
	Cluster         string      `json:"cluster"`
	CurrentVersion  string      `json:"currentVersion,omitempty"`
	TargetVersion   string      `json:"targetVersion"`
	Status          StageStatus `json:"status"`
	StagePath       string      `json:"stagePath"`
	UpdatedAt       time.Time   `json:"updatedAt"`
}

func NewStore(dir string) *Store { return &Store{dir: dir} }

func safePart(s string) (string, error) {
	if s == "" || s == "." || s == ".." || filepath.Base(s) != s || strings.ContainsAny(s, "/\\\\") {
		return "", fmt.Errorf("invalid state path component %q", s)
	}
	for i, r := range s {
		allowed := r >= 'a' && r <= 'z' || r >= 'A' && r <= 'Z' ||
			r >= '0' && r <= '9' || r == '.' || r == '_' || r == '-'
		if !allowed || (i == 0 && !(r >= 'a' && r <= 'z' || r >= 'A' && r <= 'Z' || r >= '0' && r <= '9')) {
			return "", fmt.Errorf("invalid state path component %q", s)
		}
	}
	return s, nil
}

func (s *Store) clusterDir(cluster string) (string, error) {
	c, err := safePart(cluster)
	if err != nil { return "", err }
	if strings.TrimSpace(s.dir) == "" { return "", fmt.Errorf("state directory is empty") }
	return filepath.Join(s.dir, c), nil
}


 // StagePath returns the persisted path for a stage. It returns an empty
 // string for invalid cluster or target components; callers performing
 // operational reads/writes should use Load or Save to retain the error.
 func (s *Store) StagePath(cluster, target string) string {
	path, err := s.stagePath(cluster, target)
	if err != nil {
		return ""
	}
	return path
 }

func (s *Store) stagePath(cluster, target string) (string, error) {
	dir, err := s.clusterDir(cluster)
	if err != nil { return "", err }
	t, err := safePart(target)
	if err != nil { return "", err }
	return filepath.Join(dir, "stages", t+".json"), nil
}

func (s *Store) LockPath(cluster string) string {
	dir, err := s.clusterDir(cluster)
	if err != nil { return filepath.Join(s.dir, "invalid-cluster", "upgrade.lock") }
	return filepath.Join(dir, "upgrade.lock")
}

func (s *Store) Save(st *StageState) error {
	if st == nil { return fmt.Errorf("cannot save nil stage state") }
	path, err := s.stagePath(st.Cluster, st.TargetVersion)
	if err != nil { return err }
	st.SchemaVersion = 1
	st.UpdatedAt = time.Now().UTC()
	for i := range st.Nodes { st.Nodes[i].ensureSteps() }
	data, err := json.MarshalIndent(st, "", "  ")
	if err != nil { return fmt.Errorf("marshal stage state: %w", err) }
	if err := atomicWrite(path, data, 0o600); err != nil { return fmt.Errorf("save stage state: %w", err) }

	dir, _ := s.clusterDir(st.Cluster)
	cur := CurrentRecord{
		Cluster: st.Cluster, CurrentVersion: st.FromVersion,
		TargetVersion: st.TargetVersion, Status: st.Status,
		StagePath: filepath.Join("stages", st.TargetVersion+".json"),
		UpdatedAt: st.UpdatedAt,
	}
	curData, err := json.MarshalIndent(cur, "", "  ")
	if err != nil { return err }
	if err := atomicWrite(filepath.Join(dir, "current.json"), curData, 0o600); err != nil {
		return fmt.Errorf("save current stage pointer: %w", err)
	}
	return nil
}

func (s *Store) Load(cluster, target string) (*StageState, bool, error) {
	path, err := s.stagePath(cluster, target)
	if err != nil { return nil, false, err }
	data, err := os.ReadFile(path)
	if err == nil {
		var st StageState
		if uerr := json.Unmarshal(data, &st); uerr == nil && st.Cluster == cluster && st.TargetVersion == target && supportedSchema(st.SchemaVersion) {
			normalizeStage(&st)
			return &st, false, nil
		}
		// Recover only from the last atomically preserved version.
	}
	bak, berr := os.ReadFile(path+".bak")
	if berr == nil {
		var st StageState
		if uerr := json.Unmarshal(bak, &st); uerr == nil && st.Cluster == cluster && st.TargetVersion == target && supportedSchema(st.SchemaVersion) {
			normalizeStage(&st)
			// Restore the primary file without rotating the corrupt primary
			// over the only known-good backup.
			if rerr := writeOne(path, bak, 0o600); rerr != nil {
				return nil, false, fmt.Errorf("restore stage state from backup: %w", rerr)
			}
			return &st, true, nil
		}
	}
	if errors.Is(err, os.ErrNotExist) && errors.Is(berr, os.ErrNotExist) {
		return nil, false, ErrNotFound
	}
	if err != nil && !errors.Is(err, os.ErrNotExist) {
		return nil, false, fmt.Errorf("read stage state: %w", err)
	}
	if berr != nil && !errors.Is(berr, os.ErrNotExist) {
		return nil, false, fmt.Errorf("read stage backup: %w", berr)
	}
	return nil, false, fmt.Errorf("stage state %s and its backup are invalid", target)
}

func (s *Store) LoadCurrent(cluster string) (*CurrentRecord, error) {
	dir, err := s.clusterDir(cluster)
	if err != nil { return nil, err }
	path := filepath.Join(dir, "current.json")
	data, err := os.ReadFile(path)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) { return nil, ErrNotFound }
		return nil, err
	}
	var cur CurrentRecord
	if err := json.Unmarshal(data, &cur); err != nil {
		return nil, fmt.Errorf("parse current state pointer: %w", err)
	}
	if cur.Cluster != cluster || cur.TargetVersion == "" {
		return nil, fmt.Errorf("current state pointer is incomplete or belongs to another cluster")
	}
	return &cur, nil
}

func (s *Store) ListStages(cluster string) ([]*StageState, []error) {
	dir, err := s.clusterDir(cluster)
	if err != nil { return nil, []error{err} }
	entries, err := os.ReadDir(filepath.Join(dir, "stages"))
	if err != nil {
		if errors.Is(err, os.ErrNotExist) { return nil, nil }
		return nil, []error{err}
	}
	var stages []*StageState
	var errs []error
	for _, entry := range entries {
		if entry.IsDir() || !strings.HasSuffix(entry.Name(), ".json") { continue }
		target := strings.TrimSuffix(entry.Name(), ".json")
		st, _, lerr := s.Load(cluster, target)
		if lerr != nil { errs = append(errs, fmt.Errorf("%s: %w", entry.Name(), lerr)); continue }
		stages = append(stages, st)
	}
	return stages, errs
}

func supportedSchema(v int) bool { return v == 0 || v == 1 }

func normalizeStage(st *StageState) {
	if st.SchemaVersion == 0 { st.SchemaVersion = 1 }
	for i := range st.Nodes { st.Nodes[i].ensureSteps() }
}

func atomicWrite(path string, data []byte, mode os.FileMode) error {
	dir := filepath.Dir(path)
	if err := os.MkdirAll(dir, 0o700); err != nil { return err }
	if old, err := os.ReadFile(path); err == nil {
		if err := writeOne(path+".bak", old, mode); err != nil { return fmt.Errorf("preserve backup: %w", err) }
	} else if !errors.Is(err, os.ErrNotExist) {
		return err
	}
	return writeOne(path, data, mode)
}

func writeOne(path string, data []byte, mode os.FileMode) error {
	dir := filepath.Dir(path)
	f, err := os.CreateTemp(dir, ".state-*.tmp")
	if err != nil { return err }
	tmp := f.Name()
	defer os.Remove(tmp)
	if err := f.Chmod(mode); err != nil { f.Close(); return err }
	if _, err := f.Write(data); err != nil { f.Close(); return err }
	if err := f.Sync(); err != nil { f.Close(); return err }
	if err := f.Close(); err != nil { return err }
	if err := os.Rename(tmp, path); err != nil { return err }
	d, err := os.Open(dir)
	if err != nil { return err }
	defer d.Close()
	return d.Sync()
}
