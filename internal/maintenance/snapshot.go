package maintenance

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"syscall"
	"time"

	"github.com/vprashar2929/kubectl-turnaround/internal/discover"
	"github.com/vprashar2929/kubectl-turnaround/internal/run"
)

// Encryption is a property of the provisioned volume. Require the operator's
// confirmation and independently catch an absent mount or shared filesystem.
func checkStore(journal, store string) error {
	dir, err := os.Stat(store)
	if err != nil || !dir.IsDir() || dir.Mode().Perm()&0077 != 0 {
		return errors.New("snapshot store must be a private directory")
	}
	db, err := os.Stat(journal)
	if err != nil {
		return err
	}
	if db.Sys().(*syscall.Stat_t).Dev == dir.Sys().(*syscall.Stat_t).Dev {
		return errors.New("mount the separate encrypted snapshot volume before preparation")
	}
	return nil
}

func verifySnapshot(ctx context.Context, path, digest string) (int64, error) {
	info, err := os.Lstat(path)
	if err != nil || !info.Mode().IsRegular() || info.Size() == 0 || info.Mode().Perm()&0077 != 0 {
		return 0, errors.New("missing or unprotected etcd artifact")
	}
	f, err := os.Open(path)
	if err != nil {
		return 0, err
	}
	defer func() { _ = f.Close() }()
	hash := sha256.New()
	if _, err = io.Copy(hash, f); err != nil || fmt.Sprintf("%x", hash.Sum(nil)) != digest {
		return 0, errors.New("snapshot SHA-256 mismatch")
	}
	out, err := exec.CommandContext(ctx, "etcdutl", "snapshot", "status", path, "-w", "json").Output()
	var status struct{ Revision int64 }
	if err != nil || json.Unmarshal(out, &status) != nil || status.Revision <= 0 {
		return 0, errors.New("etcdutl snapshot status failed or missing revision")
	}
	return status.Revision, nil
}

func (m *maintenance) snapshotPath() string {
	return filepath.Join(m.plan.Inventory.SnapshotStore, m.record.ID+".db")
}

func (m *maintenance) snapshot(ctx context.Context) error {
	if err := checkStore(m.opts.Journal, m.plan.Inventory.SnapshotStore); err != nil {
		return err
	}
	final := m.snapshotPath()
	temp := final + ".partial"
	x := m.record.Execution
	if x.Snapshot == nil {
		if _, err := os.Lstat(final); !os.IsNotExist(err) {
			return errors.New("unrecognized snapshot already exists")
		}
		// Only remove an unverified partial for this run under the cluster lock.
		if err := os.Remove(temp); err != nil && !os.IsNotExist(err) {
			return err
		}
		var src run.Node
		for _, node := range m.plan.Nodes {
			if node.ControlPlane {
				src = node
				break
			}
		}
		if src.MemberID == "" {
			return errors.New("no approved snapshot source")
		}
		m.record.Pending = "snapshot " + src.Name
		if err := m.save(); err != nil {
			return err
		}
		f, err := os.OpenFile(temp, os.O_CREATE|os.O_WRONLY|os.O_EXCL, 0600)
		if err != nil {
			return err
		}
		defer func() {
			if x.Snapshot == nil {
				_ = os.Remove(temp)
			}
		}()
		start := time.Now().UTC()
		digest, err := discover.Export(ctx, m.plan, src, m.opts.SnapshotKey, f)
		if err == nil {
			err = f.Sync()
		}
		closeErr := f.Close()
		if err != nil || closeErr != nil {
			return errors.New("snapshot transfer failed, check snapshot identity, access and free space")
		}
		sha := fmt.Sprintf("%x", digest)
		rev, err := verifySnapshot(ctx, temp, sha)
		if err != nil {
			return err
		}
		x.Snapshot = &run.Snapshot{Source: src.Name, Path: final, SHA256: sha, Revision: rev, At: start}
		// Persist the source checksum before publishing so a crash on either
		// side of rename never requires trusting or replacing an unknown file.
		if err = m.save(); err != nil {
			return err
		}
	}
	snap := x.Snapshot
	if snap.Path != final {
		return errors.New("unexpected snapshot path")
	}
	if _, err := os.Lstat(final); os.IsNotExist(err) {
		if m.record.Pending != "snapshot "+snap.Source {
			return errors.New("verified snapshot missing")
		}
		if err = os.Rename(temp, final); err != nil {
			return err
		}
		dir, e := os.Open(filepath.Dir(final))
		if e != nil {
			return e
		}
		defer func() { _ = dir.Close() }()
		if err = dir.Sync(); err != nil {
			return err
		}
	}
	rev, err := verifySnapshot(ctx, final, snap.SHA256)
	if err != nil {
		return err
	}
	if rev != snap.Revision {
		return errors.New("snapshot revision changed")
	}
	if m.record.Pending == "snapshot "+snap.Source {
		m.record.Pending = ""
		m.record.Checkpoint = "verified etcd snapshot"
		return m.save()
	}
	return nil
}
