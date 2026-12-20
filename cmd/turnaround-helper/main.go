// Run through a forced SSH command and exact sudoers entry. No shell,
// client-selected paths or arbitrary subcommands.
package main

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"syscall"
	"time"

	"github.com/vprashar2929/kubectl-turnaround/internal/host"
	"go.yaml.in/yaml/v3"
)

func main() {
	if len(os.Args) != 2 || os.Geteuid() != 0 {
		os.Exit(2)
	}
	h := host.Observation{MachineID: read("/etc/machine-id"), BootID: read("/proc/sys/kernel/random/boot_id")}
	switch os.Args[1] {
	case "poweroff-v1":
		if !powerRequest(os.Stdin, os.Stdout, h) {
			os.Exit(1)
		}
		// Never trust the identity read before waiting for the request.
		if h.MachineID != read("/etc/machine-id") || h.BootID != read("/proc/sys/kernel/random/boot_id") {
			os.Exit(1)
		}
		if _, ok := command("/usr/bin/systemctl", "poweroff"); !ok {
			os.Exit(1)
		}
		return
	case "snapshot-v1":
		if err := exportSnapshot(h); err != nil {
			os.Exit(1)
		}
		return
	case "inspect-v1":
		h.NFSMounts, h.MountsChecked = mounts()
	default:
		os.Exit(2)
	}
	if strings.Contains(read("/etc/os-release"), "Ubuntu 24.04") {
		h.OS = "ubuntu-24.04"
	}
	if strings.Contains(read("/var/lib/kubelet/instance-config.yaml"), "containerd.sock") {
		h.Runtime = "containerd"
	}
	h.Services = true
	for _, unit := range []string{"kubelet", "containerd"} {
		for _, check := range []string{"is-active", "is-enabled"} {
			if _, ok := command("/usr/bin/systemctl", check, "--quiet", unit); !ok {
				h.Services = false
			}
		}
	}
	var config struct {
		Grace    time.Duration `yaml:"shutdownGracePeriod"`
		Critical time.Duration `yaml:"shutdownGracePeriodCriticalPods"`
	}
	if yaml.Unmarshal([]byte(read("/var/lib/kubelet/config.yaml")), &config) == nil {
		h.Grace = config.Grace
		h.Critical = config.Critical
	}
	if b, ok := command("/usr/bin/busctl", "get-property", "org.freedesktop.login1", "/org/freedesktop/login1", "org.freedesktop.login1.Manager", "InhibitDelayMaxUSec"); ok {
		var us int64
		if _, err := fmt.Sscanf(string(b), "t %d", &us); err == nil {
			h.Delay = time.Duration(us) * time.Microsecond
		}
	}
	files := []string{"/var/lib/kubelet/pki/kubelet-client-current.pem"}
	h.StaticPods, h.ManifestsChecked = checkManifests("/etc/kubernetes/manifests")
	var kubeconfigs []string
	if h.StaticPods && h.ManifestsChecked {
		kubeconfigs = []string{"/etc/kubernetes/controller-manager.conf", "/etc/kubernetes/scheduler.conf"}
		for _, name := range []string{"ca", "apiserver", "apiserver-kubelet-client", "apiserver-etcd-client", "front-proxy-client", "front-proxy-ca", "etcd/ca", "etcd/server", "etcd/peer", "etcd/healthcheck-client"} {
			files = append(files, "/etc/kubernetes/pki/"+name+".crt")
		}
		h.Etcd = etcd()
	}
	h.ValidUntil = expiry(files, kubeconfigs)
	var stat syscall.Statfs_t
	if syscall.Statfs("/run", &stat) == nil {
		h.FreeBytes = uint64(stat.Bsize) * uint64(stat.Bavail)
	}
	if json.NewEncoder(os.Stdout).Encode(h) != nil {
		os.Exit(1)
	}
}

// No command string, paths or systemctl options come from the client.
func powerRequest(in io.Reader, out io.Writer, h host.Observation) bool {
	if h.MachineID == "" || h.BootID == "" {
		return false
	}
	if _, err := fmt.Fprintf(out, "poweroff-v1 %s %s\n", h.MachineID, h.BootID); err != nil {
		return false
	}
	var req host.PowerRequest
	dec := json.NewDecoder(io.LimitReader(in, 512))
	dec.DisallowUnknownFields()
	return dec.Decode(&req) == nil && dec.Decode(new(any)) == io.EOF && req.MachineID == h.MachineID && req.BootID == h.BootID
}

func read(path string) string {
	b, _ := os.ReadFile(filepath.Clean(path))
	return strings.TrimSpace(string(b))
}

func command(path string, args ...string) ([]byte, bool) {
	ctx, cancel := context.WithTimeout(context.Background(), 4*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, path, args...)
	cmd.Env = []string{"PATH=/usr/sbin:/usr/bin:/sbin:/bin", "LANG=C"}
	b, e := cmd.Output()
	return b, e == nil
}

func etcd() *host.Etcd {
	get := func(a, b string, dst any) bool {
		out, ok := command("/usr/local/bin/etcdctl", append(etcdArgs(), "--command-timeout=3s", "-w", "json", a, b)...)
		return ok && json.Unmarshal(out, dst) == nil
	}
	var status []struct {
		Status struct {
			Header struct {
				Cluster uint64 `json:"cluster_id"`
				Member  uint64 `json:"member_id"`
			}
			Leader uint64
			DBSize int64
			Errors []string
		}
	}
	var members struct {
		Members []struct {
			ID        uint64
			Name      string
			IsLearner bool
		}
	}
	var health []struct{ Health bool }
	if !get("endpoint", "status", &status) || len(status) != 1 || !get("member", "list", &members) || !get("endpoint", "health", &health) || len(health) != 1 {
		return nil
	}
	s := status[0].Status
	e := &host.Etcd{Cluster: s.Header.Cluster, Member: s.Header.Member, Leader: s.Leader, DBBytes: s.DBSize, Members: map[uint64]string{}, Healthy: health[0].Health && len(s.Errors) == 0}
	for _, m := range members.Members {
		if m.IsLearner || m.Name == "" {
			e.Healthy = false
		}
		e.Members[m.ID] = m.Name
	}
	return e
}

func etcdArgs() []string {
	return []string{"--endpoints=https://127.0.0.1:2379", "--cacert=/etc/kubernetes/pki/etcd/ca.crt", "--cert=/etc/kubernetes/pki/etcd/healthcheck-client.crt", "--key=/etc/kubernetes/pki/etcd/healthcheck-client.key"}
}
