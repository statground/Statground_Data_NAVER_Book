package main

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"time"
)

// The warehouse reader expects an ISO 8601 timestamp with microsecond precision.
const captureTimestampLayout = "2006-01-02T15:04:05.000000Z07:00"

type warehouseCapture struct {
	Source     string `json:"source"`
	Path       string `json:"path"`
	SHA256     string `json:"sha256"`
	Format     string `json:"format"`
	Origin     string `json:"origin"`
	Kind       string `json:"kind"`
	ObservedAt string `json:"observed_at"`
}

func checkCaptureRoot(root string) error {
	actual, err := filepath.EvalSymlinks(root)
	if err != nil || !filepath.IsAbs(root) || actual != filepath.Clean(root) {
		return fmt.Errorf("Google Books capture requires a real private directory")
	}
	info, err := os.Stat(root)
	if err != nil || !info.IsDir() || info.Mode().Perm() != 0700 {
		return fmt.Errorf("Google Books capture directory must have mode 0700")
	}
	return nil
}

func retainCapture(root string, record receipt, body []byte) error {
	if err := checkCaptureRoot(root); err != nil {
		return err
	}
	entry := warehouseCapture{
		Source: "google_books", Path: "response.json", SHA256: record.ResponseSHA256,
		Format: "google_books", Origin: "google-books:volumes:isbn:" + record.ISBN13,
		Kind: "original", ObservedAt: record.ObservedAt.Format(captureTimestampLayout),
	}
	final := filepath.Join(root, "isbn-"+record.ISBN13+"-"+entry.SHA256)
	if _, err := os.Lstat(final); err == nil {
		return checkExistingCapture(final, entry, body)
	} else if !errors.Is(err, os.ErrNotExist) {
		return fmt.Errorf("unable to inspect existing Google Books capture")
	}
	staging, err := os.MkdirTemp(root, ".capture-")
	if err != nil {
		return fmt.Errorf("unable to stage private Google Books capture")
	}
	defer os.RemoveAll(staging)

	manifest, err := json.Marshal(entry)
	if err != nil {
		return fmt.Errorf("unable to encode Google Books capture metadata")
	}
	if err := writePrivate(filepath.Join(staging, entry.Path), body); err != nil {
		return fmt.Errorf("unable to retain original Google Books response")
	}
	if err := writePrivate(filepath.Join(staging, "capture.json"), append(manifest, '\n')); err != nil {
		return fmt.Errorf("unable to retain Google Books capture metadata")
	}
	if err := syncDirectory(staging); err != nil {
		return fmt.Errorf("unable to sync Google Books capture")
	}
	if err := os.Rename(staging, final); err != nil {
		if err := checkExistingCapture(final, entry, body); err != nil {
			return err
		}
	}
	if err := syncDirectory(root); err != nil {
		return fmt.Errorf("unable to sync Google Books capture directory")
	}
	return nil
}

func checkExistingCapture(final string, expected warehouseCapture, body []byte) error {
	if err := checkCaptureRoot(final); err != nil {
		return fmt.Errorf("existing Google Books capture has incompatible custody")
	}
	for _, name := range []string{"capture.json", expected.Path} {
		info, err := os.Lstat(filepath.Join(final, name))
		if err != nil || !info.Mode().IsRegular() || info.Mode().Perm() != 0600 || info.Size() > maxResponseBytes {
			return fmt.Errorf("existing Google Books capture has incompatible custody")
		}
	}
	original, err := os.ReadFile(filepath.Join(final, expected.Path))
	if err != nil || !bytes.Equal(original, body) {
		return fmt.Errorf("existing Google Books capture differs from the original response")
	}
	manifest, err := os.ReadFile(filepath.Join(final, "capture.json"))
	if err != nil {
		return fmt.Errorf("existing Google Books capture metadata is unavailable")
	}
	var actual warehouseCapture
	if err := json.Unmarshal(manifest, &actual); err != nil {
		return fmt.Errorf("invalid retained Google Books capture metadata")
	}
	if observedAt, err := time.Parse(captureTimestampLayout, actual.ObservedAt); err != nil || observedAt.IsZero() {
		return fmt.Errorf("invalid retained Google Books capture metadata")
	}
	expected.ObservedAt = actual.ObservedAt
	if actual != expected {
		return fmt.Errorf("existing Google Books capture metadata differs")
	}
	return nil
}

func writePrivate(path string, data []byte) error {
	file, err := os.OpenFile(path, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0600)
	if err != nil {
		return err
	}
	if _, err := file.Write(data); err != nil {
		file.Close()
		return err
	}
	return errors.Join(file.Sync(), file.Close())
}

func syncDirectory(path string) error {
	directory, err := os.Open(path)
	if err != nil {
		return err
	}
	defer directory.Close()
	return directory.Sync()
}
