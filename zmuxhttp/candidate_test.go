package zmuxhttp

import (
	"context"
	"errors"
	"io"
	"net/http"
	"slices"
	"strings"
	"sync"
	"testing"
	"testing/synctest"

	"github.com/zmuxio/zmux-go"
)

type entryTransport func(*http.Request) (*http.Response, error)

func (f entryTransport) RoundTrip(r *http.Request) (*http.Response, error) {
	if r.Body != nil {
		defer func() { _ = r.Body.Close() }()
	}
	return f(r)
}

func entryResponse(status int, location string) *http.Response {
	return &http.Response{StatusCode: status, Header: http.Header{"Location": {location}}, Body: io.NopCloser(strings.NewReader("x"))}
}

func openEntry(t *testing.T, c zmux.Candidate) zmux.PipeIO {
	t.Helper()
	ps, err := c.Opener(t.Context(), zmux.OpenRequest{})
	if err != nil {
		t.Fatal(err)
	}
	p := ps[0]
	t.Cleanup(func() { _ = p.R.Close(); _ = p.W.Close() })
	return p
}

func TestStreamingCandidateEntry(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var paths []string
		started, release := make(chan struct{}), make(chan struct{})
		transport := entryTransport(func(r *http.Request) (*http.Response, error) {
			paths = append(paths, r.URL.Path)
			switch len(paths) {
			case 1:
				return entryResponse(307, "/old"), nil
			case 3:
				close(started)
				<-release
				return entryResponse(503, ""), nil
			case 4:
				return entryResponse(307, "/new"), nil
			case 6:
				return nil, io.ErrUnexpectedEOF
			}
			return entryResponse(200, ""), nil
		})
		c := Streaming{URL: "http:///base", Client: &http.Client{Transport: transport}}.Candidate()
		read := func(p zmux.PipeIO, want error) {
			t.Helper()
			_, err := p.R.Read(make([]byte, 1))
			if !errors.Is(err, want) {
				t.Fatalf("read = %v, want %v", err, want)
			}
		}
		read(openEntry(t, c), nil)
		late := openEntry(t, c)
		<-started
		read(openEntry(t, c), nil)
		close(release)
		read(late, zmux.ErrCarrierRefused)
		read(openEntry(t, c), io.ErrUnexpectedEOF)
		read(openEntry(t, c), nil)
		if want := []string{"/base", "/old", "/base", "/base", "/new", "/base", "/base"}; !slices.Equal(paths, want) {
			t.Fatalf("paths = %v", paths)
		}
	})
}

func TestSplitCandidateEntry(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var mu sync.Mutex
		var paths []string
		transport := entryTransport(func(r *http.Request) (*http.Response, error) {
			mu.Lock()
			defer mu.Unlock()
			paths = append(paths, r.Method+r.URL.Path)
			if r.URL.Path == "/base" {
				return entryResponse(307, "/"+r.Method), nil
			}
			return entryResponse(200, ""), nil
		})
		c := Split{URL: "http:///base", Client: &http.Client{Transport: transport}}.Candidate()
		for range 2 {
			for range 2 {
				openEntry(t, c)
			}
			synctest.Wait()
		}
		slices.Sort(paths)
		for _, method := range []string{"POST", "GET"} {
			n := 0
			for _, path := range paths {
				if path == method+"/base" {
					n++
				}
			}
			if n != 4 {
				t.Errorf("%s starts = %d, paths %v", method, n, paths)
			}
		}
	})
}

func TestCandidateCancellationStopsRedirect(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		calls := 0
		c := Streaming{URL: "http:///base", Client: &http.Client{Transport: entryTransport(func(*http.Request) (*http.Response, error) {
			calls++
			cancel()
			return entryResponse(307, "/next"), nil
		})}}.Candidate()
		ps, err := c.Opener(ctx, zmux.OpenRequest{})
		if err != nil {
			t.Fatal(err)
		}
		_, err = ps[0].R.Read(make([]byte, 1))
		_ = ps[0].R.Close()
		_ = ps[0].W.Close()
		if !errors.Is(err, context.Canceled) || calls != 1 {
			t.Fatalf("cancel = %v, calls %d", err, calls)
		}
	})
}

func TestSplitFailureReleasesOtherRequest(t *testing.T) {
	for _, method := range []string{"GET", "POST"} {
		t.Run(method, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				started, done := make(chan struct{}), make(chan struct{})
				transport := entryTransport(func(r *http.Request) (*http.Response, error) {
					if r.Method == method {
						<-started
						return entryResponse(503, ""), nil
					}
					close(started)
					<-r.Context().Done()
					close(done)
					return nil, r.Context().Err()
				})
				p := openEntry(t, Split{URL: "http:///base", Client: &http.Client{Transport: transport}}.Candidate())
				synctest.Wait()
				select {
				case <-done:
				default:
					t.Error("other half did not wake")
					p.W.(*httpReqWriter).Abort(context.Canceled)
					_ = p.R.Close()
				}
				_, err := p.R.Read(make([]byte, 1))
				if !errors.Is(err, zmux.ErrCarrierRefused) {
					t.Errorf("read error: %v", err)
				}
			})
		})
	}
}
