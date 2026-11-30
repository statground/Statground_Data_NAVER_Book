package main

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"encoding/xml"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"time"

	"statground_naver_book_go/internal/bookmodel"
)

const (
	catalogLimit = 96
	sitemapNS    = "http://www.sitemaps.org/schemas/sitemap/0.9"
)

type catalogProfile struct {
	host   string
	index  string
	part   *regexp.Regexp
	detail *regexp.Regexp
}

var catalogProfiles = map[string]catalogProfile{
	"statground": {
		host: "www.statground.net", index: "/sitemap_book_index.xml",
		part:   regexp.MustCompile(`^/sitemap_book(?:_[0-9]+)?\.xml$`),
		detail: regexp.MustCompile(`^/ko/workbench/book/details/([0-9]{13})/$`),
	},
	"mirtype-en": {
		host: "www.mirtype.com", index: "/sitemap_books_index.xml",
		part:   regexp.MustCompile(`^/sitemap_books_en(?:_[0-9]+)?\.xml$`),
		detail: regexp.MustCompile(`^/books/en/([0-9]{13})/$`),
	},
}

func (profile catalogProfile) path(value string) string {
	location, err := url.Parse(value)
	if err != nil || location.Scheme != "https" || location.Host != profile.host ||
		location.User != nil || location.RawQuery != "" || location.Fragment != "" {
		return ""
	}
	return location.Path
}

func catalogLocations(client *http.Client, address, root, entry string, budget int64, visit func(string) bool) error {
	response, err := client.Get(address)
	if err != nil {
		return err
	}
	defer response.Body.Close()
	if response.StatusCode != http.StatusOK {
		return fmt.Errorf("public book sitemap returned HTTP %d", response.StatusCode)
	}
	parser := xml.NewDecoder(io.LimitReader(response.Body, budget))
	var opened bool
	for {
		token, err := parser.Token()
		if err != nil {
			return err
		}
		if element, ok := token.(xml.StartElement); ok && !opened {
			if element.Name.Local != root || element.Name.Space != sitemapNS {
				return fmt.Errorf("public book sitemap has an unexpected root")
			}
			opened = true
		} else if ok && element.Name == (xml.Name{Space: sitemapNS, Local: entry}) {
			var location struct {
				URL string `xml:"loc"`
			}
			if err := parser.DecodeElement(&location, &element); err != nil {
				return err
			}
			if visit(location.URL) {
				return nil
			}
		} else if end, ok := token.(xml.EndElement); ok && end.Name == (xml.Name{Space: sitemapNS, Local: root}) {
			return nil
		}
	}
}

func (profile catalogProfile) choosePart(parts []string, snapshot time.Time, requested string) (string, error) {
	if len(parts) == 0 {
		return "", fmt.Errorf("public book sitemap index has no eligible paths")
	}
	if requested != "" {
		for _, address := range parts {
			if profile.path(address) == requested {
				return address, nil
			}
		}
		return "", fmt.Errorf("requested book sitemap is absent from the public index")
	}
	slices.Sort(parts)
	parts = slices.Compact(parts)
	return parts[(snapshot.Year()*12+int(snapshot.Month())-1)%len(parts)], nil
}

func (profile catalogProfile) currentISBNs(snapshot time.Time, requested string) (string, map[string]bool, error) {
	if requested != "" && !profile.part.MatchString(requested) {
		return "", nil, fmt.Errorf("invalid book sitemap path")
	}
	client := &http.Client{
		Timeout: 15 * time.Second,
		CheckRedirect: func(*http.Request, []*http.Request) error {
			return http.ErrUseLastResponse
		},
	}
	var parts []string
	if err := catalogLocations(client, "https://"+profile.host+profile.index, "sitemapindex", "sitemap", 256<<10, func(location string) bool {
		if profile.part.MatchString(profile.path(location)) {
			parts = append(parts, location)
		}
		return false
	}); err != nil {
		return "", nil, err
	}
	address, err := profile.choosePart(parts, snapshot, requested)
	if err != nil {
		return "", nil, err
	}
	isbns := make(map[string]bool)
	if err := catalogLocations(client, address, "urlset", "url", 1<<20, func(location string) bool {
		match := profile.detail.FindStringSubmatch(profile.path(location))
		if len(match) == 2 && bookmodel.NormalizeISBN(match[1]).Valid {
			isbns[match[1]] = false
		}
		return len(isbns) >= catalogLimit
	}); err != nil {
		return "", nil, err
	}
	if len(isbns) == 0 {
		return "", nil, fmt.Errorf("public book sitemap contains no valid ISBNs")
	}
	return address, isbns, nil
}

func discoverCatalog(dir, name, requested string, profile catalogProfile) error {
	if requested == "" {
		return fmt.Errorf("catalog discovery requires an indexed sitemap path")
	}
	address, isbns, err := profile.currentISBNs(time.Time{}, requested)
	if err != nil {
		return err
	}
	keys, checksum := catalogScope(isbns)
	document := struct {
		Schema          string   `json:"schema"`
		Catalog         string   `json:"catalog_profile"`
		Source          string   `json:"catalog_source"`
		ISBNs           []string `json:"requested_isbn_13"`
		ScopeSHA256     string   `json:"scope_sha256"`
		CollectorCommit string   `json:"collector_commit"`
	}{"statground.book.open-library-catalog-discovery.v1", name, address, keys, checksum, collectorProvenance().SourceCommit}
	blob, err := json.MarshalIndent(document, "", "  ")
	if err != nil {
		return err
	}
	if err := os.Mkdir(dir, 0700); err != nil {
		return err
	}
	return os.WriteFile(filepath.Join(dir, "receipt.json"), append(blob, '\n'), 0600)
}

func catalogScope(isbns map[string]bool) ([]string, string) {
	keys := make([]string, 0, len(isbns))
	for isbn := range isbns {
		keys = append(keys, isbn)
	}
	slices.Sort(keys)
	sum := sha256.Sum256([]byte(strings.Join(keys, "\n") + "\n"))
	return keys, hex.EncodeToString(sum[:])
}
