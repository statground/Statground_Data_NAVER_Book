package main

import (
	"bytes"
	"compress/gzip"
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

const line = "/type/edition\t/books/OL%dM\t1\t2026-01-01\t{\"key\":\"/books/OL%dM\",\"revision\":1,\"isbn_10\":[\"1491910399\"],\"isbn_13\":[\"9781491910399\"],\"works\":[{\"key\":\"/works/OL2W\"}]}\n"

func fixture(t *testing.T, rows string, corrupt bool) string {
	t.Helper()
	dir := t.TempDir()
	var b bytes.Buffer
	z := gzip.NewWriter(&b)
	z.Write([]byte(rows))
	z.Close()
	data := b.Bytes()
	if corrupt {
		data[len(data)-1] ^= 1
	}
	m := manifest{"2026-01-31", fmt.Sprintf("%x", sha256.Sum256(data)), int64(len(data)), []string{"1491910399"}, ""}
	if err := persist(dir, "manifest.json", m); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "ol_dump_editions_2026-01-31.txt.gz"), data, 0600); err != nil {
		t.Fatal(err)
	}
	return dir
}

func TestBoundedResume(t *testing.T) {
	dir := fixture(t, fmt.Sprintf(line, 1, 1)+fmt.Sprintf(line, 2, 2), false)
	n := 0
	err := resumeDump(context.Background(), dir, 1, func(string) error {
		n++
		if n > 1 {
			return errors.New("disk_reserve")
		}
		return nil
	})
	if err == nil || err.Error() != "disk_reserve" {
		t.Fatal(err)
	}
	if _, e := os.Stat(filepath.Join(dir, "receipt.json")); !os.IsNotExist(e) {
		t.Fatal("premature completion")
	}
	if err = localDump(dir); err != nil {
		t.Fatal(err)
	}
	if err = localDump(dir); err != nil {
		t.Fatal(err)
	}
	data, _ := os.ReadFile(filepath.Join(dir, "editions.jsonl"))
	if bytes.Count(data, []byte("\n")) != 2 || bytes.Count(data, []byte(`"work_keys":["/works/OL2W"]`)) != 2 {
		t.Fatal("duplicate or lost work")
	}
	var m manifest
	path := filepath.Join(dir, "manifest.json")
	raw, _ := os.ReadFile(path)
	json.Unmarshal(raw, &m)
	m.Snapshot = "2026-02-28"
	persist(dir, "manifest.json", m)
	if err = localDump(dir); err == nil || err.Error() != "checkpoint_mismatch" {
		t.Fatal(err)
	}
}
func TestNoPartialAcceptance(t *testing.T) {
	for _, d := range []string{fixture(t, fmt.Sprintf(line, 1, 1), true), fixture(t, "bad", false), fixture(t, strings.Repeat("x", 17<<20), false)} {
		if err := localDump(d); err == nil {
			t.Fatal("accepted")
		}
		if _, e := os.Stat(filepath.Join(d, "receipt.json")); !os.IsNotExist(e) {
			t.Fatal("receipt")
		}
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if err := resumeDump(ctx, fixture(t, fmt.Sprintf(line, 1, 1), false), 1, space); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
}
func TestStreaming(t *testing.T) {
	dir := fixture(t, strings.Repeat(strings.ReplaceAll(fmt.Sprintf(line, 1, 1), "1491910399", "1491910398"), 100000)+fmt.Sprintf(line, 2, 2), false)
	if err := localDump(dir); err != nil {
		t.Fatal(err)
	}
	var r receipt
	data, _ := os.ReadFile(filepath.Join(dir, "receipt.json"))
	json.Unmarshal(data, &r)
	if r.RowsScanned != 100001 || r.Editions != 1 {
		t.Fatal(r)
	}
}
