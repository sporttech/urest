package urest

import (
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"
)

type testCollection struct {
	*DefaultResourceImpl
	createErr error
}

func (c *testCollection) Create(*http.Request) (Resource, error) {
	if c.createErr != nil {
		return nil, c.createErr
	}
	return NewDefaultResourceImpl(c, "new item"), nil
}

type inlineCollection struct {
	*testCollection
	calls int
}

func (c *inlineCollection) CreatedBody(prefix string, child Resource, r *http.Request) (string, []byte) {
	c.calls++
	if r.URL.Query().Get("inline") != "yes" {
		return "", nil
	}
	return "text/plain", []byte(RelativeURL(prefix, child).Path)
}

func TestCollectionCreateResponse(t *testing.T) {
	root := NewDefaultResourceImpl(nil, "")
	root.AllowedMethods_ = []string{http.MethodPost}
	root.IsCollection_ = true
	plain := &testCollection{DefaultResourceImpl: root}
	inline := &inlineCollection{testCollection: plain}

	for _, tc := range []struct {
		name        string
		collection  Collection
		path        string
		body        string
		contentType string
	}{
		{"original collection", plain, "/api/?inline=yes", "", ""},
		{"no representation requested", inline, "/api/", "", ""},
		{"inline result", inline, "/api/?inline=yes", "/api/new item", "text/plain"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			w := httptest.NewRecorder()
			NewHandler(tc.collection, "/api").ServeHTTP(w, httptest.NewRequest(http.MethodPost, tc.path, nil))
			resp := w.Result()
			defer resp.Body.Close()
			if resp.StatusCode != http.StatusCreated || resp.Header.Get("Location") != "/api/new%20item" {
				t.Fatalf("unexpected creation response: %d %v", resp.StatusCode, resp.Header)
			}
			if got := resp.Header.Get("Content-Type"); got != tc.contentType {
				t.Errorf("Content-Type = %q, want %q", got, tc.contentType)
			}
			if got := w.Body.String(); got != tc.body {
				t.Errorf("body = %q, want %q", got, tc.body)
			}
		})
	}
}

func TestCreatedBodyOnlyAfterSuccessfulCreate(t *testing.T) {
	root := NewDefaultResourceImpl(nil, "")
	root.AllowedMethods_ = []string{http.MethodPost}
	root.IsCollection_ = true
	root.AddAction("refresh", func(*http.Request) error { return nil })
	c := &inlineCollection{testCollection: &testCollection{root, errors.New("409 conflict")}}
	handler := NewHandler(c, "/api")
	for path, status := range map[string]int{"/api/": http.StatusConflict, "/api/refresh": http.StatusNoContent} {
		w := httptest.NewRecorder()
		handler.ServeHTTP(w, httptest.NewRequest(http.MethodPost, path, nil))
		if w.Code != status || w.Header().Get("Location") != "" || c.calls != 0 {
			t.Errorf("%s: status %d, headers %v, body provider called %d times", path, w.Code, w.Header(), c.calls)
		}
	}
}
