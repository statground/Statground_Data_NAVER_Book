package main

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestPrivateCaptureRetainsWarehouseSourceBytes(t *testing.T) {
	body := []byte(" { \"totalItems\":1,\"items\":[{\"id\":\"book-id\",\"volumeInfo\":{\"title\":\"Original title\",\"industryIdentifiers\":[{\"type\":\"ISBN_13\",\"identifier\":\"9780306406157\"}]}}]}\n")
	api := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, request *http.Request) {
		fields := request.URL.Query().Get("fields")
		if !strings.Contains(fields, "items(id,volumeInfo(title,authors") ||
			strings.Contains(fields, "description") {
			t.Errorf("unexpected private bibliographic projection")
		}
		_, _ = w.Write(body)
	}))
	defer api.Close()

	root := filepath.Join(t.TempDir(), "private")
	if err := os.Mkdir(root, 0700); err != nil {
		t.Fatal(err)
	}
	capture := func(record receipt, raw []byte) error {
		return retainCapture(root, record, raw)
	}
	first, err := lookup(context.Background(), api.Client(), api.URL, "9780306406157", "fixture-key-123", capture)
	if err != nil || first.ExactISBNMatches != 1 {
		t.Fatalf("capture failed: %+v %v", first, err)
	}
	if _, err := lookup(context.Background(), api.Client(), api.URL, "9780306406157", "fixture-key-123", capture); err != nil {
		t.Fatal("identical replay failed:", err)
	}
	files, err := os.ReadDir(root)
	if err != nil || len(files) != 1 {
		t.Fatalf("capture was not sealed exactly once: %v %v", files, err)
	}
	snapshot := filepath.Join(root, files[0].Name())
	original, err := os.ReadFile(filepath.Join(snapshot, "response.json"))
	if err != nil || !bytes.Equal(original, body) {
		t.Fatal("response bytes differ from the provider")
	}
	entry, err := os.ReadFile(filepath.Join(snapshot, "capture.json"))
	if err != nil {
		t.Fatal(err)
	}
	var manifest warehouseCapture
	if err := json.Unmarshal(entry, &manifest); err != nil || manifest.Source != "google_books" ||
		manifest.Kind != "original" || manifest.Format != "google_books" ||
		manifest.Path != "response.json" || manifest.SHA256 != first.ResponseSHA256 ||
		manifest.Origin != "google-books:volumes:isbn:9780306406157" ||
		manifest.ObservedAt != first.ObservedAt.Format(captureTimestampLayout) {
		t.Fatalf("warehouse provenance differs: %+v %v", manifest, err)
	}
	if err := os.WriteFile(filepath.Join(snapshot, manifest.Path), []byte("changed"), 0600); err != nil {
		t.Fatal(err)
	}
	_, err = lookup(context.Background(), api.Client(), api.URL, "9780306406157", "fixture-key-123", capture)
	if err == nil || !strings.Contains(err.Error(), "differs from the original response") {
		t.Fatalf("conflicting receipt was accepted: %v", err)
	}
}

func TestPrivateCaptureRejectsReflectedCredentials(t *testing.T) {
	const apiKey = "test-key-reflected"
	api := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, request *http.Request) {
		_, _ = w.Write([]byte(`{"totalItems":0,"unexpected":"` + apiKey + `"}`))
	}))
	defer api.Close()
	captured := false
	_, err := lookup(context.Background(), api.Client(), api.URL, "9780306406157", apiKey,
		func(receipt, []byte) error {
			captured = true
			return nil
		})
	if captured || err == nil || strings.Contains(err.Error(), apiKey) {
		t.Fatalf("credential reflection was retained or exposed: %v", err)
	}
}

func TestCaptureRootRefusesSharedDirectory(t *testing.T) {
	root := t.TempDir()
	if err := os.Chmod(root, 0755); err != nil {
		t.Fatal(err)
	}
	if err := checkCaptureRoot(root); err == nil {
		t.Fatal("accepted a shared capture directory")
	}
}
