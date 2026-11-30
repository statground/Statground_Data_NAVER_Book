package main

import (
	"slices"
	"testing"
	"time"
)

func TestChooseCatalogPart(t *testing.T) {
	const first = "https://www.statground.net/sitemap_book_4.xml"
	const second = "https://www.statground.net/sitemap_book_5.xml"
	snapshot := time.Date(2026, 10, 31, 0, 0, 0, 0, time.UTC)
	profile := catalogProfiles["statground"]
	parts := []string{second, first, first}
	got, err := profile.choosePart(parts, snapshot, "/sitemap_book_5.xml")
	if err != nil || got != second {
		t.Fatalf("requested sitemap = %q, %v", got, err)
	}
	for _, invalid := range []string{"/sitemap_book_6.xml", "https://www.statground.net/sitemap_book_4.xml"} {
		if _, err := profile.choosePart(parts, snapshot, invalid); err == nil {
			t.Fatalf("accepted unlisted path %q", invalid)
		}
	}
	if _, err := profile.choosePart(nil, snapshot, ""); err == nil {
		t.Fatal("accepted empty index")
	}
	got, err = profile.choosePart(parts, snapshot, "")
	expected := []string{first, second}[(snapshot.Year()*12+int(snapshot.Month())-1)%2]
	if err != nil || got != expected {
		t.Fatalf("default sitemap = %q, %v, want %q", got, err, expected)
	}
}

func TestMirTypeCatalogScope(t *testing.T) {
	profile := catalogProfiles["mirtype-en"]
	const english = "https://www.mirtype.com/sitemap_books_en.xml"
	if !profile.part.MatchString(profile.path(english)) {
		t.Fatal("did not accept the indexed English detail shard")
	}
	for _, address := range []string{
		"https://www.mirtype.com/sitemap_books.xml",
		"https://www.mirtype.com/sitemap_books_ko.xml",
		"https://test.mirtype.com/sitemap_books_en.xml",
		english + "?untrusted=true",
	} {
		if profile.part.MatchString(profile.path(address)) {
			t.Fatalf("accepted unrelated shard %q", address)
		}
	}
	if !profile.detail.MatchString(profile.path("https://www.mirtype.com/books/en/9791172250744/")) ||
		profile.detail.MatchString(profile.path("https://www.mirtype.com/books/ko/9791172250744/")) {
		t.Fatal("catalog detail selection must stay within the English profile")
	}
	first, second := "9791172250744", "9791193023150"
	keys, sha := catalogScope(map[string]bool{second: true, first: false})
	_, repeated := catalogScope(map[string]bool{first: true, second: false})
	_, changed := catalogScope(map[string]bool{second: true})
	if !slices.Equal(keys, []string{first, second}) || sha != repeated || sha == changed {
		t.Fatalf("catalog scope hash does not bind the sorted ISBN identity: %v", keys)
	}
}
