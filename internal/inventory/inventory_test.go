package inventory

import (
	"os"
	"strings"
	"testing"
)

func TestPublishedInventory(t *testing.T) {
	b, e := os.ReadFile("../../examples/inventory.yaml")
	if e != nil {
		t.Fatal(e)
	}
	example := string(b)
	p := t.TempDir() + "/lab.yaml"
	load := func(src string) error {
		if e := os.WriteFile(p, []byte(src), 0600); e != nil {
			t.Fatal(e)
		}
		_, e := Read(p)
		return e
	}
	if e = load(example); e != nil {
		t.Fatal(e)
	}
	for _, bad := range []string{example + "typo: true\n", example + "---\nversion: 1", example + "cluster: duplicate", strings.Replace(example, "192.0.2.12", "192.0.2.11", 1), strings.Replace(example, "scaleToZero", "delete", 1), strings.Replace(example, "https://", "http://", 1)} {
		if load(bad) == nil {
			t.Error("accepted invalid inventory", bad)
		}
	}
}
