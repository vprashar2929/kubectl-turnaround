package main

import (
	"crypto/ed25519"
	"crypto/rand"
	"crypto/x509"
	"encoding/base64"
	"encoding/pem"
	"fmt"
	"math/big"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestKubeadmManifestSet(t *testing.T) {
	dir := t.TempDir()
	check := func(cp, ok bool) {
		t.Helper()
		if actual, valid := checkManifests(dir); actual != cp || valid != ok {
			t.Fatalf("got (%t,%t), want (%t,%t)", actual, valid, cp, ok)
		}
	}
	write := func(name, data string) {
		t.Helper()
		if err := os.WriteFile(filepath.Join(dir, name), []byte(data), 0600); err != nil {
			t.Fatal(err)
		}
	}
	write(".kubelet-keep", "")
	check(false, true)
	pod := "apiVersion: v1\nkind: Pod\nmetadata: {name: %[1]s, namespace: kube-system}\nspec:\n  containers:\n  - name: %[1]s\n"
	write("etcd.yaml", fmt.Sprintf(pod, "etcd"))
	check(false, false)
	for _, name := range []string{"kube-controller-manager", "kube-scheduler", "kube-apiserver"} {
		write(name+".yaml", fmt.Sprintf(pod, name))
	}
	check(true, true)
	// A matching container name is insufficient when metadata conflicts.
	write("etcd.yaml", strings.Replace(fmt.Sprintf(pod, "etcd"), "name: etcd", "name: different", 1))
	check(false, false)
	write("etcd.yaml", fmt.Sprintf(pod, "etcd")+"---\nkind: Pod\n")
	check(false, false)
	write("etcd.yaml", fmt.Sprintf(pod, "etcd"))
	write("unexpected.yaml", fmt.Sprintf(pod, "unexpected"))
	check(false, false)
}

func TestEarliestKubeadmCertificate(t *testing.T) {
	pub, key, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	now := time.Now().UTC().Truncate(time.Second)
	certificate := func(from, to time.Duration) []byte {
		template := x509.Certificate{SerialNumber: big.NewInt(1), NotBefore: now.Add(from), NotAfter: now.Add(to)}
		der, err := x509.CreateCertificate(rand.Reader, &template, &template, pub, key)
		if err != nil {
			t.Fatal(err)
		}
		return pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der})
	}
	dir := t.TempDir()
	path := filepath.Join(dir, "kubelet.pem")
	if err := os.WriteFile(path, certificate(-time.Hour, 24*time.Hour), 0600); err != nil {
		t.Fatal(err)
	}
	config := filepath.Join(dir, "scheduler.conf")
	write := func(user string, data []byte) {
		body := fmt.Sprintf("current-context: kubeadm\ncontexts: [{name: kubeadm, context: {user: scheduler}}]\nusers: [{name: %s, user: {client-certificate-data: %s}}]\n", user, base64.StdEncoding.EncodeToString(data))
		if err := os.WriteFile(config, []byte(body), 0600); err != nil {
			t.Fatal(err)
		}
	}
	check := func(want time.Time) {
		t.Helper()
		if got := expiry([]string{path}, []string{config}); !got.Equal(want) {
			t.Fatalf("got %v, want %v", got, want)
		}
	}
	check(time.Time{})
	valid := certificate(-time.Hour, time.Hour)
	write("scheduler", valid)
	check(now.Add(time.Hour))
	write("other", valid)
	check(time.Time{})
	write("scheduler", []byte("broken"))
	check(time.Time{})
	write("scheduler", certificate(time.Hour, 2*time.Hour))
	check(time.Time{})
}
