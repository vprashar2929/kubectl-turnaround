package main

import (
	"crypto/x509"
	"encoding/base64"
	"encoding/pem"
	"io"
	"os"
	"path/filepath"
	"strings"
	"time"

	"go.yaml.in/yaml/v3"
)

// Only the kubeadm layout is supported. An empty directory is valid on a
// worker. A partial control plane, an unreadable directory or an unexpected
// manifest cannot be treated as an empty worker.
func checkManifests(dir string) (controlPlane, checked bool) {
	entries, err := os.ReadDir(dir)
	if err != nil {
		return false, false
	}
	expected := map[string]bool{"etcd": true, "kube-apiserver": true, "kube-controller-manager": true, "kube-scheduler": true}
	for _, entry := range entries {
		file := entry.Name()
		if strings.HasPrefix(file, ".") {
			continue
		}
		name, ok := strings.CutSuffix(file, ".yaml")
		if !ok || !expected[name] || !entry.Type().IsRegular() {
			return false, false
		}
		var pod struct {
			APIVersion string `yaml:"apiVersion"`
			Kind       string
			Metadata   struct{ Name, Namespace string }
			Spec       struct{ Containers []struct{ Name string } }
		}
		decoder := yaml.NewDecoder(strings.NewReader(read(filepath.Join(dir, file))))
		if decoder.Decode(&pod) != nil || decoder.Decode(new(any)) != io.EOF ||
			pod.APIVersion != "v1" || pod.Kind != "Pod" || pod.Metadata.Name != name ||
			pod.Metadata.Namespace != "kube-system" || len(pod.Spec.Containers) != 1 ||
			pod.Spec.Containers[0].Name != name {
			return false, false
		}
		delete(expected, name)
	}
	return len(expected) == 0, len(expected) == 0 || len(expected) == 4
}

// The kubeadm-generated component kubeconfigs have one context and one user.
// Read the embedded certificate only. Never follow external paths or execute
// a credential plugin from a root inspection process.
func clientCertificate(path string) []byte {
	var config struct {
		Current  string `yaml:"current-context"`
		Contexts []struct {
			Name    string
			Context struct{ User string }
		}
		Users []struct {
			Name string
			User struct {
				Certificate string `yaml:"client-certificate-data"`
			}
		}
	}
	if yaml.Unmarshal([]byte(read(path)), &config) != nil || len(config.Contexts) != 1 ||
		len(config.Users) != 1 || config.Current == "" || config.Current != config.Contexts[0].Name ||
		config.Users[0].Name == "" || config.Contexts[0].Context.User != config.Users[0].Name {
		return nil
	}
	data, err := base64.StdEncoding.DecodeString(config.Users[0].User.Certificate)
	if err != nil {
		return nil
	}
	return data
}

func expiry(paths, kubeconfigs []string) time.Time {
	var first time.Time
	now := time.Now()
	observe := func(data []byte) bool {
		b, _ := pem.Decode(data)
		if b == nil || b.Type != "CERTIFICATE" {
			return false
		}
		cert, err := x509.ParseCertificate(b.Bytes)
		if err != nil || cert.NotBefore.After(now) {
			return false
		}
		if first.IsZero() || cert.NotAfter.Before(first) {
			first = cert.NotAfter
		}
		return true
	}
	for _, path := range paths {
		if !observe([]byte(read(path))) {
			return time.Time{}
		}
	}
	for _, path := range kubeconfigs {
		if !observe(clientCertificate(path)) {
			return time.Time{}
		}
	}
	return first
}
