package main

import (
	"io"
	"strings"
	"testing"

	"github.com/vprashar2929/kubectl-turnaround/internal/host"
)

func TestPowerRequestBoundToBoot(t *testing.T) {
	h := host.Observation{MachineID: "original", BootID: "now"}
	for _, tc := range []struct {
		input string
		ok    bool
	}{
		{`{"MachineID":"original","BootID":"now"}`, true},
		{`{"MachineID":"original","BootID":"previous"}`, false},
		{`{"MachineID":"other","BootID":"now"}`, false},
		{`{"MachineID":"original","BootID":"now","force":true}`, false},
	} {
		if powerRequest(strings.NewReader(tc.input), io.Discard, h) != tc.ok {
			t.Errorf("unexpected result for %s", tc.input)
		}
	}
}
