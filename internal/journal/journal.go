// Package journal owns a local database on a single management host.
package journal

import (
	"crypto/sha256"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"net/url"
	"os"
	"path/filepath"
	"syscall"

	"github.com/vprashar2929/kubectl-turnaround/internal/run"
	_ "modernc.org/sqlite"
)

type Store struct {
	db   *sql.DB
	path string
}

func (s *Store) Close() error { return s.db.Close() }

func Open(path string, readOnly bool) (*Store, error) {
	path, err := filepath.Abs(path)
	if err != nil {
		return nil, err
	}
	mode := "ro"
	fresh := false
	if !readOnly {
		mode = "rw"
		if err = os.MkdirAll(filepath.Dir(path), 0700); err != nil {
			return nil, err
		}
		f, e := os.OpenFile(path, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0600)
		if e == nil {
			fresh = true
			if err = f.Close(); err != nil {
				return nil, err
			}
		} else if !errors.Is(e, os.ErrExist) {
			return nil, e
		}
	}
	info, err := os.Lstat(path)
	if err != nil {
		return nil, err
	}
	if !info.Mode().IsRegular() || info.Mode().Perm()&0007 != 0 {
		return nil, errors.New("journal must be a private regular file")
	}
	u := url.URL{Scheme: "file", Path: path, RawQuery: "mode=" + mode + "&_pragma=busy_timeout(3000)&_pragma=synchronous(FULL)"}
	db, err := sql.Open("sqlite", u.String())
	if err != nil {
		return nil, err
	}
	db.SetMaxOpenConns(1)
	ok := false
	defer func() {
		if !ok {
			_ = db.Close()
		}
	}()
	if fresh {
		_, err = db.Exec("BEGIN; CREATE TABLE runs(id TEXT PRIMARY KEY,identity TEXT NOT NULL,stamp TEXT NOT NULL,body BLOB NOT NULL,checksum BLOB NOT NULL); PRAGMA user_version=1; COMMIT")
		if err != nil {
			return nil, err
		}
	}
	var v int
	if err = db.QueryRow("PRAGMA user_version").Scan(&v); err != nil {
		return nil, fmt.Errorf("unreadable journal: %w", err)
	}
	if v != 1 {
		return nil, fmt.Errorf("unsupported journal version %d", v)
	}
	var check string
	if e := db.QueryRow("PRAGMA quick_check").Scan(&check); e != nil || check != "ok" {
		return nil, errors.New("journal integrity check failed")
	}
	ok = true
	return &Store{db, path}, nil
}

// Lock uses the trusted cluster UID, never a context alias. Hold it across
// remote operations, without holding an open SQLite transaction.
func (s *Store) Lock(uid string) (func(), error) {
	if uid == "" {
		return nil, errors.New("missing cluster identity")
	}
	f, err := os.OpenFile(fmt.Sprintf("%s.%x.lock", s.path, sha256.Sum256([]byte(uid))), os.O_CREATE|os.O_RDWR, 0600)
	if err != nil {
		return nil, err
	}
	if err = syscall.Flock(int(f.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); err != nil {
		_ = f.Close()
		return nil, fmt.Errorf("cluster writer lock unavailable: %w", err)
	}
	return func() { _ = f.Close() }, nil
}

// The index must agree with the checksummed record, even for a blocked
// inspection that could not discover the cluster identity.
func index(r run.Record) (string, string, error) {
	uid := r.Report.Plan.ClusterUID
	if uid == "" {
		if len(r.Report.Blockers) == 0 {
			return "", "", errors.New("unidentified plan")
		}
		uid = "unknown"
	}
	return uid, r.Observed.UTC().Format("2006-01-02T15:04:05.000000000Z"), nil
}

// Save inserts a new observation without replacing an existing run.
func (s *Store) Save(r run.Record) error {
	uid, stamp, err := index(r)
	if err != nil {
		return err
	}
	release, err := s.Lock(uid)
	if err != nil {
		return err
	}
	defer release()
	b, err := json.Marshal(r)
	if err != nil {
		return err
	}
	sum := sha256.Sum256(b)
	_, err = s.db.Exec("INSERT INTO runs VALUES (?,?,?,?,?)", r.ID, uid, stamp, b, sum[:])
	return err
}

func (s *Store) Read(id string) ([]run.Record, error) {
	rows, err := s.db.Query("SELECT id,identity,stamp,body,checksum FROM runs WHERE ?='' OR id=? ORDER BY stamp DESC", id, id)
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()
	all := []run.Record{}
	for rows.Next() {
		var b, checksum []byte
		var key, uid, stamp string
		if err = rows.Scan(&key, &uid, &stamp, &b, &checksum); err != nil {
			return nil, err
		}
		var r run.Record
		sum := sha256.Sum256(b)
		if string(sum[:]) != string(checksum) || json.Unmarshal(b, &r) != nil || key != r.ID {
			return nil, errors.New("corrupt run record")
		}
		if expectedUID, expectedStamp, e := index(r); e != nil || expectedUID != uid || expectedStamp != stamp {
			return nil, errors.New("corrupt run index")
		}
		if id != "" || !r.Verified() && r.Phase != "Aborted" {
			all = append(all, r)
		}
	}
	if err = rows.Err(); err != nil {
		return nil, err
	}
	if id != "" && len(all) == 0 {
		return nil, fmt.Errorf("unknown run %q", id)
	}
	return all, nil
}

// Begin takes the cluster lock before re-reading the record. A crashed
// process releases its lock, but its unfinished run still blocks other runs.
func (s *Store) Begin(id string) (*run.Record, func(), error) {
	if id == "" {
		return nil, nil, errors.New("run ID required")
	}
	rows, err := s.Read(id)
	if err != nil {
		return nil, nil, err
	}
	uid := rows[0].Report.Plan.ClusterUID
	unlock, err := s.Lock(uid)
	if err != nil {
		return nil, nil, err
	}
	active, err := s.Read("")
	if err != nil {
		unlock()
		return nil, nil, err
	}
	var current *run.Record
	for i := range active {
		other := &active[i]
		if other.Report.Plan.ClusterUID != uid {
			continue
		}
		if other.ID == id {
			current = other
			continue
		}
		if other.Phase != "Planned" && other.Phase != "Blocked" {
			unlock()
			return nil, nil, fmt.Errorf("cluster has unfinished run %s", other.ID)
		}
	}
	if current == nil {
		// A fresh verification may inspect a finished outage. The runner
		// permits no further remote changes in either terminal phase.
		rows, err = s.Read(id)
		if err == nil && rows[0].Verified() {
			return &rows[0], unlock, nil
		}
		unlock()
		return nil, nil, errors.New("run is terminal or missing")
	}
	return current, unlock, nil
}

// Checkpoint commits a single durable update under the lock held by Begin.
// The saved report and original inspection timestamp stay unchanged.
func (s *Store) Checkpoint(r *run.Record) error {
	b, err := json.Marshal(r)
	if err != nil {
		return err
	}
	sum := sha256.Sum256(b)
	res, err := s.db.Exec("UPDATE runs SET body=?,checksum=? WHERE id=? AND identity=?", b, sum[:], r.ID, r.Report.Plan.ClusterUID)
	if err != nil {
		return err
	}
	if n, err := res.RowsAffected(); err != nil || n != 1 {
		return errors.New("journal checkpoint lost")
	}
	return nil
}
