package urest

import (
	"bytes"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

type largeData struct{ DataResource }

func (largeData) Data(string, *http.Request) (any, error) { return strings.Repeat("x", 21*1024), nil }

func TestBase64Negotiation(t *testing.T) {
	res := NewDefaultResourceImpl(nil, "")
	res.SetDataDelegate(largeData{})
	for query, want := range map[string]bool{
		"accept-b64-gzip=true":       true,
		"other-accept-b64-gzip=true": false,
		"accept-b64-gzip=trueish":    false,
		"value=accept-b64-gzip=true": false,
	} {
		r := httptest.NewRequest(http.MethodGet, "/?"+query, nil)
		data, err := res.readRawFunc("", r)
		if err != nil || bytes.HasPrefix(data, []byte("BASE64/GZIP:")) != want {
			t.Errorf("%s: expected compressed=%v, err=%v", query, want, err)
		}
	}
}
