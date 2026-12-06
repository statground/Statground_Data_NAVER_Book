package main

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"strings"
	"time"

	"statground_naver_book_go/internal/bookmodel"
)

const googleBooksVolumesURL = "https://www.googleapis.com/books/v1/volumes"
const maxResponseBytes = 512 * 1024

type receipt struct {
	Schema           string    `json:"schema"`
	Provider         string    `json:"provider"`
	ISBN13           string    `json:"isbn13"`
	ObservedAt       time.Time `json:"observed_at"`
	HTTPStatus       int       `json:"http_status"`
	ReturnedVolumes  int       `json:"returned_volumes"`
	ExactISBNMatches int       `json:"exact_isbn_matches"`
	ResponseSHA256   string    `json:"response_sha256"`
}

func lookup(ctx context.Context, client *http.Client, endpoint, isbn, apiKey string,
	capture func(receipt, []byte) error) (receipt, error) {
	identity := bookmodel.NormalizeISBN(isbn)
	if !identity.Valid || identity.CanonicalISBN == "" {
		return receipt{}, fmt.Errorf("invalid ISBN-10 or ISBN-13")
	}
	if strings.TrimSpace(apiKey) == "" {
		return receipt{}, fmt.Errorf("GOOGLE_BOOKS_API_KEY is required")
	}
	canonical := identity.EquivalentISBN13()
	params := url.Values{
		"q":          {"isbn:" + canonical},
		"key":        {apiKey},
		"maxResults": {"10"},
		"printType":  {"books"},
		"fields":     {"totalItems,items(volumeInfo(industryIdentifiers))"},
	}
	if capture != nil {
		params.Set("fields", "totalItems,items(id,volumeInfo(title,authors,publisher,publishedDate,industryIdentifiers,language))")
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, endpoint+"?"+params.Encode(), nil)
	if err != nil {
		return receipt{}, fmt.Errorf("Google Books request could not be constructed")
	}
	req.Header.Set("Accept", "application/json")
	resp, err := client.Do(req)
	if err != nil {
		// net/http errors can include the complete URL and API key.
		return receipt{}, fmt.Errorf("Google Books transport failed before response")
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return receipt{}, fmt.Errorf("Google Books returned HTTP %d", resp.StatusCode)
	}
	body, err := io.ReadAll(io.LimitReader(resp.Body, maxResponseBytes+1))
	if err != nil || len(body) > maxResponseBytes {
		return receipt{}, fmt.Errorf("Google Books response could not be read within limit")
	}
	var volumes struct {
		TotalItems *int `json:"totalItems"`
		Items      []struct {
			ID         string `json:"id"`
			VolumeInfo *struct {
				IndustryIdentifiers []struct {
					Type       string `json:"type"`
					Identifier string `json:"identifier"`
				} `json:"industryIdentifiers"`
			} `json:"volumeInfo"`
		} `json:"items"`
	}
	if err := json.Unmarshal(body, &volumes); err != nil || volumes.TotalItems == nil || *volumes.TotalItems < 0 || len(volumes.Items) > 10 {
		return receipt{}, fmt.Errorf("invalid Google Books volumes response")
	}
	if capture != nil && *volumes.TotalItems > 0 && volumes.Items == nil {
		return receipt{}, fmt.Errorf("Google Books capture response lacks its items")
	}
	sig := sha256.Sum256(body)
	checked := receipt{
		Schema: "statground.book.google-inbound-receipt.v1", Provider: "google-books", ISBN13: canonical,
		ObservedAt: time.Now().UTC(), HTTPStatus: resp.StatusCode, ReturnedVolumes: len(volumes.Items),
		ResponseSHA256: hex.EncodeToString(sig[:]),
	}
	for _, volume := range volumes.Items {
		if capture != nil && (strings.TrimSpace(volume.ID) == "" || volume.VolumeInfo == nil) {
			return receipt{}, fmt.Errorf("Google Books capture response lacks a volume identity or bibliographic data")
		}
		if volume.VolumeInfo == nil {
			continue
		}
		for _, identifier := range volume.VolumeInfo.IndustryIdentifiers {
			if identifier.Type == "ISBN_10" || identifier.Type == "ISBN_13" {
				match := bookmodel.NormalizeISBN(identifier.Identifier)
				if match.Valid && match.EquivalentISBN13() == canonical {
					checked.ExactISBNMatches++
					break
				}
			}
		}
	}
	if capture != nil {
		if bytes.Contains(body, []byte(apiKey)) || bytes.Contains(body, []byte(url.QueryEscape(apiKey))) {
			return receipt{}, fmt.Errorf("Google Books response contains credential material")
		}
		if err := capture(checked, body); err != nil {
			return receipt{}, err
		}
	}
	return checked, nil
}

func main() {
	isbn := flag.String("isbn", "", "ISBN-10 or ISBN-13 for one public bibliographic lookup")
	captureDir := flag.String("capture-dir", "", "existing private directory for an exact bibliographic response and warehouse receipt")
	flag.Parse()
	var capture func(receipt, []byte) error
	if *captureDir != "" {
		if err := checkCaptureRoot(*captureDir); err != nil {
			fmt.Fprintln(os.Stderr, err)
			os.Exit(1)
		}
		capture = func(record receipt, body []byte) error {
			return retainCapture(*captureDir, record, body)
		}
	}
	client := &http.Client{
		Timeout:       10 * time.Second,
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
	}
	record, err := lookup(context.Background(), client, googleBooksVolumesURL, *isbn, os.Getenv("GOOGLE_BOOKS_API_KEY"), capture)
	if err == nil {
		err = json.NewEncoder(os.Stdout).Encode(record)
	}
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}
