// book_identity is a bounded local bridge for server-side catalog batches.
package main

import (
	"encoding/json"
	"io"
	"os"
	"statground_naver_book_go/internal/bookmodel"
	"strings"
)

func main() {
	data, err := io.ReadAll(io.LimitReader(os.Stdin, 1<<20))
	var values []string
	if err != nil || len(data) >= 1<<20 || json.Unmarshal(data, &values) != nil || len(values) > 10000 {
		os.Exit(2)
	}
	for i, v := range values {
		// Never extract a valid token from a composite or malformed identifier.
		compact := strings.ToUpper(strings.NewReplacer("-", "", " ", "").Replace(v))
		id := bookmodel.NormalizeISBN(compact)
		values[i] = ""
		if id.Valid && id.CanonicalISBN == compact {
			values[i] = id.EquivalentISBN13()
		}
	}
	if json.NewEncoder(os.Stdout).Encode(values) != nil {
		os.Exit(1)
	}
}
