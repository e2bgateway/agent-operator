package toolserver

import (
	"bytes"
	"fmt"
	"io"
	"net/http"
	"slices"
)

func readBody(r *http.Request, limit int64) ([]byte, error) {
	data, err := io.ReadAll(io.LimitReader(r.Body, limit+1))
	if err != nil {
		return nil, err
	}
	if int64(len(data)) > limit {
		return nil, fmt.Errorf("request body too large")
	}
	return data, nil
}

type nopCloser struct{ io.Reader }

func (nopCloser) Close() error { return nil }

func bytesReader(b []byte) io.Reader { return bytes.NewReader(b) }

func sortStrings(s []string) { slices.Sort(s) }
