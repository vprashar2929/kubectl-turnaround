// Package inventory defines the narrow v1 lab profile.
package inventory

import (
	"errors"
	"fmt"
	"io"
	"net/netip"
	"net/url"
	"os"
	"path/filepath"
	"time"

	"go.yaml.in/yaml/v3"
	"k8s.io/apimachinery/pkg/util/validation"
)

type Workload struct{ Namespace, Kind, Name, Action string }

func (w Workload) Key() string { return w.Namespace + "/" + w.Kind + "/" + w.Name }

type Inventory struct {
	Version    int
	Cluster    string
	Kubernetes struct {
		Context     string
		APIEndpoint string `yaml:"apiEndpoint"`
	}
	Datastore struct{ Type string }
	Machine   struct {
		Type, User     string
		KnownHostsFile string `yaml:"knownHostsFile"`
	}
	ControlPlanes    map[string]string `yaml:"controlPlanes"`
	Workers          map[string]string
	SnapshotStore    string        `yaml:"snapshotStore"`
	MaxDataBackupAge time.Duration `yaml:"maxDataBackupAge"`
	Workloads        []Workload
	HealthCheck      string `yaml:"healthCheck"`
}

func (i Inventory) Hosts() map[string]string {
	hosts := map[string]string{}
	for _, set := range []map[string]string{i.ControlPlanes, i.Workers} {
		for n, ip := range set {
			hosts[n] = ip
		}
	}
	return hosts
}

func Read(path string) (Inventory, error) {
	var i Inventory
	f, err := os.Open(path)
	if err != nil {
		return i, err
	}
	defer func() { _ = f.Close() }()
	d := yaml.NewDecoder(f)
	d.KnownFields(true)
	if err = d.Decode(&i); err != nil {
		return i, fmt.Errorf("inventory: %w", err)
	}
	if d.Decode(new(any)) != io.EOF {
		return i, errors.New("expected a single inventory document")
	}
	return i, i.Validate()
}

func (i Inventory) Validate() error {
	if i.Version != 1 || len(validation.IsDNS1123Subdomain(i.Cluster)) != 0 || i.Kubernetes.Context == "" || i.Datastore.Type != "stacked-etcd" || i.Machine.Type != "ssh-systemd" {
		return errors.New("expected v1, a DNS cluster name, explicit context, stacked-etcd and ssh-systemd")
	}
	if i.Machine.User == "" || i.Machine.User == "root" || !filepath.IsAbs(i.Machine.KnownHostsFile) || !filepath.IsAbs(i.SnapshotStore) || i.MaxDataBackupAge <= 0 {
		return errors.New("need non-root SSH user, absolute known hosts and snapshot paths and positive maxDataBackupAge")
	}
	for _, raw := range []string{i.Kubernetes.APIEndpoint, i.HealthCheck} {
		if raw == "" && i.Kubernetes.APIEndpoint != "" {
			continue
		}
		u, e := url.Parse(raw)
		if e != nil || u.Scheme != "https" || u.Hostname() == "" || u.User != nil || u.RawQuery != "" || u.Fragment != "" {
			return errors.New("endpoints must use HTTPS without credentials, query or fragment")
		}
	}
	if len(i.ControlPlanes) != 3 || len(i.Workers) != 2 || len(i.Hosts()) != 5 {
		return errors.New("need three control planes and two distinct workers")
	}
	ips := map[netip.Addr]bool{}
	for n, ip := range i.Hosts() {
		a, e := netip.ParseAddr(ip)
		a = a.Unmap()
		if len(validation.IsDNS1123Subdomain(n)) > 0 || e != nil || !a.IsGlobalUnicast() || ips[a] {
			return fmt.Errorf("invalid node or duplicate address for %q", n)
		}
		ips[a] = true
	}
	seen := map[string]bool{}
	for _, w := range i.Workloads {
		supported := (w.Kind == "Deployment" && w.Action == "scaleToZero") || (w.Kind == "CronJob" && w.Action == "suspend")
		if len(validation.IsDNS1123Label(w.Namespace)) > 0 || len(validation.IsDNS1123Subdomain(w.Name)) > 0 || seen[w.Key()] || !supported {
			return fmt.Errorf("unsupported or duplicate workload %q", w.Key())
		}
		seen[w.Key()] = true
	}
	return nil
}
