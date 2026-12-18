package main

import (
	"bufio"
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/vprashar2929/kubectl-turnaround/internal/host"
)

func mounts() ([]string, bool) {
	f, err := os.Open("/proc/1/mountinfo")
	if err != nil {
		return nil, false
	}
	defer func() { _ = f.Close() }()
	var out []string
	seen := false
	scan := bufio.NewScanner(f)
	for scan.Scan() {
		seen = true
		mount, fs, ok := strings.Cut(scan.Text(), " - ")
		fields := strings.Fields(fs)
		if !ok || len(fields) < 3 {
			return nil, false
		}
		if fields[0] == "nfs" || fields[0] == "nfs4" {
			info := strings.Fields(mount)
			if len(info) < 5 {
				return nil, false
			}
			out = append(out, host.MountID(fields[1], info[4]))
		}
	}
	return out, seen && scan.Err() == nil
}

// The snapshot key is forced to this operation. No path, endpoint or
// certificate material crosses stdin. Only one export may use the spool.
func exportSnapshot(h host.Observation) (result error) {
	var req host.SnapshotRequest
	if json.NewDecoder(io.LimitReader(os.Stdin, 1024)).Decode(&req) != nil || req.MachineID == "" || req.BootID == "" || h.MachineID != req.MachineID || h.BootID != req.BootID {
		return errors.New("host mismatch")
	}
	e := etcd()
	if e == nil || !e.Healthy || req.Cluster != fmt.Sprintf("%x", e.Cluster) || req.Member != fmt.Sprintf("%x", e.Member) {
		return errors.New("member mismatch")
	}
	const dir = "/run/kubectl-turnaround"
	const path = dir + "/snapshot.db"
	if err := os.MkdirAll(dir, 0700); err != nil {
		return err
	}
	d, err := os.Open(dir)
	if err != nil {
		return err
	}
	defer func() { _ = d.Close() }()
	if err = syscall.Flock(int(d.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); err != nil {
		return err
	}
	// Reconcile a previous killed helper as well as normal failures.
	for _, name := range []string{path, path + ".part"} {
		if err = os.Remove(name); err != nil && !os.IsNotExist(err) {
			return err
		}
		defer func() {
			if err := os.Remove(name); err != nil && !os.IsNotExist(err) {
				result = errors.Join(result, err)
			}
		}()
	}
	ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, "/usr/local/bin/etcdctl", append(etcdArgs(), "--command-timeout=80s", "snapshot", "save", path)...)
	cmd.Env = []string{"PATH=/usr/bin:/bin", "LANG=C"}
	if err = cmd.Run(); err != nil {
		return err
	}
	file, err := os.Open(path)
	if err != nil {
		return err
	}
	defer func() { _ = file.Close() }()
	hash := sha256.New()
	if _, err = io.Copy(hash, file); err != nil {
		return err
	}
	if _, err = file.Seek(0, io.SeekStart); err != nil {
		return err
	}
	// A disconnected SSH client must still run the spool cleanup.
	signal.Ignore(syscall.SIGPIPE)
	if _, err = os.Stdout.Write(hash.Sum(nil)); err != nil {
		return err
	}
	_, err = io.Copy(os.Stdout, file)
	return err
}
