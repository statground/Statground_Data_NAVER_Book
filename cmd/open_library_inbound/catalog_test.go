package main

import (
	"testing"
	"time"
)

func TestChooseCatalogPart(t *testing.T) {
	const first = "https://www.statground.net/sitemap_book_4.xml"
	const second = "https://www.statground.net/sitemap_book_5.xml"
	snapshot := time.Date(2026, 10, 31, 0, 0, 0, 0, time.UTC)
	parts := []string{second, first, first}
	got, err := chooseCatalogPart(parts, snapshot, "/sitemap_book_5.xml")
	if err != nil || got != second {
		t.Fatalf("requested sitemap = %q, %v", got, err)
	}
	for _, invalid := range []string{"/sitemap_book_6.xml", "https://www.statground.net/sitemap_book_4.xml"} {
		if _, err := chooseCatalogPart(parts, snapshot, invalid); err == nil {
			t.Fatalf("accepted unlisted path %q", invalid)
		}
	}
	if _, err := chooseCatalogPart(nil, snapshot, ""); err == nil {
		t.Fatal("accepted empty index")
	}
	got, err = chooseCatalogPart(parts, snapshot, "")
	expected := []string{first, second}[(snapshot.Year()*12+int(snapshot.Month())-1)%2]
	if err != nil || got != expected {
		t.Fatalf("default sitemap = %q, %v, want %q", got, err, expected)
	}
}
