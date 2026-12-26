package main

import (
	"bytes"
	"compress/gzip"
	"context"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"regexp"
	"runtime/debug"
	"sort"
	"syscall"
	"time"
)

type manifest struct {
	Snapshot  string
	SHA256    string
	Bytes     int64
	ISBNs     []string
	SourceURL string
}

type progress struct {
	Identity string
	Report   receipt
	Keys     map[string]bool
	Seen     map[string]bool
	Offset   int64
	Prefix   string
}

func persist(dir, name string, value any) error {
	f, err := os.CreateTemp(dir, ".intake-")
	if err != nil {
		return err
	}
	defer os.Remove(f.Name())
	if err = json.NewEncoder(f).Encode(value); err == nil {
		err = f.Sync()
	}
	if e := f.Close(); err == nil {
		err = e
	}
	if err != nil {
		return err
	}
	if err = os.Rename(f.Name(), filepath.Join(dir, name)); err != nil {
		return err
	}
	d, err := os.Open(dir)
	if err != nil {
		return err
	}
	defer d.Close()
	return d.Sync()
}

func space(dir string) error {
	var st syscall.Statfs_t
	if err := syscall.Statfs(dir, &st); err != nil {
		return err
	}
	if st.Bavail*uint64(st.Bsize) < 512<<20 {
		return fmt.Errorf("disk_reserve")
	}
	return nil
}

type boundedWriter struct {
	w    io.Writer
	left int64
}

func (b *boundedWriter) Write(data []byte) (int, error) {
	if int64(len(data)) > b.left {
		return 0, fmt.Errorf("output_budget")
	}
	n, err := b.w.Write(data)
	b.left -= int64(n)
	return n, err
}

func localDump(dir string) error {
	ctx, cancel := context.WithTimeout(context.Background(), 165*time.Minute)
	defer cancel()
	old := debug.SetMemoryLimit(384 << 20)
	defer debug.SetMemoryLimit(old)
	return resumeDump(ctx, dir, 100000, space)
}

// Gzip is sequential. Recheck the compressed object and skip the committed line
// prefix without parsing it again. Only a verified receipt makes output eligible.
func resumeDump(ctx context.Context, dir string, batch int, check func(string) error) error {
	if err := check(dir); err != nil {
		return err
	}
	lock, err := os.Open(dir)
	if err != nil {
		return err
	}
	defer lock.Close()
	if err = syscall.Flock(int(lock.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); err != nil {
		return err
	}
	read := func(name string, max int64) ([]byte, error) {
		f, e := os.Open(filepath.Join(dir, name))
		if e != nil {
			return nil, e
		}
		defer f.Close()
		b, e := io.ReadAll(io.LimitReader(f, max+1))
		if int64(len(b)) > max {
			return nil, fmt.Errorf("state_limit")
		}
		return b, e
	}
	raw, err := read("manifest.json", 128<<10)
	if err != nil {
		return err
	}
	var m manifest
	if err = json.Unmarshal(raw, &m); err != nil {
		return err
	}
	if _, err = time.Parse(time.DateOnly, m.Snapshot); err != nil || m.Bytes < 1 || m.Bytes > maxArchive || !regexp.MustCompile("^[a-f0-9]{64}$").MatchString(m.SHA256) {
		return fmt.Errorf("manifest_invalid")
	}
	if m.SourceURL != "" && m.SourceURL != "https://archive.org/download/ol_dump_"+m.Snapshot+"/ol_dump_editions_"+m.Snapshot+".txt.gz" {
		return fmt.Errorf("source_url_mismatch")
	}
	seen := map[string]bool{}
	for _, isbn := range m.ISBNs {
		candidate, e := candidates(isbn)
		if e != nil || len(candidate) != 1 {
			return fmt.Errorf("candidate_invalid")
		}
		for code := range candidate {
			seen[code] = false
		}
	}
	if len(seen) == 0 || len(seen) > maxCandidates {
		return fmt.Errorf("candidate_count")
	}
	identity := fmt.Sprintf("%x", sha256.Sum256(raw))
	state := progress{Identity: identity, Keys: map[string]bool{}, Seen: seen, Report: receipt{
		Schema: "statground.book.open-library-editions-receipt.v1", Provider: "open-library", SnapshotDate: m.Snapshot,
		SourceURL: m.SourceURL, ArchiveBytes: m.Bytes, ArchiveSHA256: m.SHA256, CatalogSample: "owner_supplied", CatalogISBNs: len(seen)}}
	if b, e := read("checkpoint.json", 2<<20); e == nil {
		state = progress{}
		if json.Unmarshal(b, &state) != nil || state.Identity != identity || state.Keys == nil || state.Seen == nil ||
			state.Report.ArchiveSHA256 != m.SHA256 || state.Report.SnapshotDate != m.Snapshot || state.Report.RowsScanned < state.Report.Editions ||
			state.Report.Editions != len(state.Keys) || state.Offset < 0 || state.Prefix == "" || state.Offset > 1<<30 {
			return fmt.Errorf("checkpoint_mismatch")
		}
		if len(state.Seen) != len(seen) {
			return fmt.Errorf("candidate_mismatch")
		}
		for key := range seen {
			if _, ok := state.Seen[key]; !ok {
				return fmt.Errorf("candidate_mismatch")
			}
		}
	} else if !os.IsNotExist(e) {
		return e
	}
	f, err := os.Open(filepath.Join(dir, "ol_dump_editions_"+m.Snapshot+".txt.gz"))
	if err != nil {
		return err
	}
	defer f.Close()
	st, err := f.Stat()
	if err != nil || !st.Mode().IsRegular() || st.Size() != m.Bytes {
		return fmt.Errorf("archive_size")
	}
	// Never checkpoint rows from an unverified version. Verify again on
	// decompression to detect files changed during the pass.
	seal := sha256.New()
	if _, err = io.Copy(seal, f); err != nil || fmt.Sprintf("%x", seal.Sum(nil)) != m.SHA256 {
		return fmt.Errorf("archive_digest")
	}
	if _, err = f.Seek(0, io.SeekStart); err != nil {
		return err
	}
	archive := sha256.New()
	gz, err := gzip.NewReader(io.TeeReader(f, archive))
	if err != nil {
		return err
	}
	defer gz.Close()
	out, err := os.OpenFile(filepath.Join(dir, "editions.jsonl"), os.O_RDWR|os.O_CREATE, 0600)
	if err != nil {
		return err
	}
	defer out.Close()
	h := sha256.New()
	if _, err = io.CopyN(h, out, state.Offset); err != nil {
		return err
	}
	if state.Prefix != "" && fmt.Sprintf("%x", h.Sum(nil)) != state.Prefix {
		return fmt.Errorf("output_mismatch")
	}
	w := &boundedWriter{io.MultiWriter(out, h), (1 << 30) - state.Offset}
	save := func() error {
		if err := out.Sync(); err != nil {
			return err
		}
		state.Offset = (1 << 30) - w.left
		state.Prefix = fmt.Sprintf("%x", h.Sum(nil))
		return persist(dir, "checkpoint.json", state)
	}
	start := state.Report.RowsScanned
	before := func() error {
		if state.Report.RowsScanned > start && state.Report.RowsScanned%batch == 0 {
			if err := save(); err != nil {
				return err
			}
			if err := check(dir); err != nil {
				return err
			}
		}
		return ctx.Err()
	}
	stream := &io.LimitedReader{R: gz, N: (256 << 30) + 1}
	if err = scanRows(stream, w, state.Seen, &state.Report, 0, state.Keys, before); err != nil {
		return err
	}
	if stream.N == 0 || fmt.Sprintf("%x", archive.Sum(nil)) != m.SHA256 || ctx.Err() != nil {
		return fmt.Errorf("archive_unverified")
	}
	if err = out.Truncate((1 << 30) - w.left); err != nil {
		return err
	}
	if err = save(); err != nil {
		return err
	}
	report := state.Report
	report.Status = "complete"
	report.EditionsSHA256 = state.Prefix
	for code, matched := range state.Seen {
		report.RequestedISBNs = append(report.RequestedISBNs, code)
		if matched {
			report.MatchedISBNs = append(report.MatchedISBNs, code)
		}
	}
	sort.Strings(report.RequestedISBNs)
	sort.Strings(report.MatchedISBNs)
	if old, e := read("receipt.json", 2<<20); e == nil {
		result, _ := json.Marshal(report)
		if !bytes.Equal(bytes.TrimSpace(old), result) {
			return fmt.Errorf("existing_receipt_differs")
		}
		return nil
	} else if !os.IsNotExist(e) {
		return e
	}
	return persist(dir, "receipt.json", report)
}
