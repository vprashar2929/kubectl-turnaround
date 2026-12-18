package host

import (
	"crypto/sha256"
	"fmt"
	"time"
)

// Observation is the complete inspect-v1 wire response. No key material,
// manifests, tokens or command output may cross the helper boundary.
type Observation struct {
	MachineID, BootID      string
	OS, Runtime            string
	Services, StaticPods   bool
	ManifestsChecked       bool
	Grace, Critical, Delay time.Duration
	ValidUntil             time.Time
	Etcd                   *Etcd
	FreeBytes              uint64
	MountsChecked          bool
	NFSMounts              []string
}

type Etcd struct {
	Cluster, Member, Leader uint64
	Members                 map[uint64]string
	Healthy                 bool
	DBBytes                 int64
}

// Keep export paths out of the helper response.
func MountID(source, target string) string {
	return fmt.Sprintf("%x", sha256.Sum256([]byte(source+"\x00"+target)))
}

type SnapshotRequest struct {
	MachineID, BootID, Cluster, Member string
}

type PowerRequest struct {
	MachineID, BootID string
}
