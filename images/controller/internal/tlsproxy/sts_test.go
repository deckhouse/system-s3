/*
Copyright 2026 Flant JSC

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

package tlsproxy

import (
	"crypto/tls"
	"encoding/pem"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/deckhouse/system-s3/images/controller/internal/tlsclient"
)

const testForm = "application/x-www-form-urlencoded"

func TestIsSTSRequest(t *testing.T) {
	const svc, vhost = "system-garage.d8-system-s3.svc:3900", "loki.s3.garage"
	const sigV4 = "AWS4-HMAC-SHA256 Credential=GK/20261201/garage/s3/aws4_request"
	for _, tc := range []struct {
		name, method, host, target, contentType, auth string
		want                                          bool
	}{
		{"SDK", http.MethodPost, svc, "/", testForm, "", true},
		{"SDK with a charset", http.MethodPost, svc, "/", testForm + "; charset=utf-8", "", true},
		{"bucket in the path", http.MethodPost, svc, "/d8-monitoring/loki", testForm, "", true},
		{"token in the header", http.MethodPost, svc, "/d8-monitoring/loki", "", "Bearer token", true},
		{"list buckets", http.MethodGet, svc, "/", "", sigV4, false},
		{"multipart start", http.MethodPost, svc, "/loki/key?uploads", testForm, sigV4, false},
		{"multipart start, presigned", http.MethodPost, svc, "/loki/key?uploads=&X-Amz-Signature=a", testForm, "", false},
		{"multipart complete", http.MethodPost, svc, "/loki/key?uploadId=1", "application/xml", sigV4, false},
		{"delete objects", http.MethodPost, svc, "/loki?delete", "application/xml", sigV4, false},
		{"browser upload", http.MethodPost, svc, "/loki", "multipart/form-data; boundary=x", "", false},
		{"signed form", http.MethodPost, svc, "/loki/key", testForm, sigV4, false},
		{"put", http.MethodPut, svc, "/loki/key", testForm, "", false},
		{"virtual host", http.MethodPost, vhost, "/", testForm, "", false},
		{"no content type", http.MethodPost, svc, "/", "", "", false},
	} {
		r := httptest.NewRequest(tc.method, tc.target, nil)
		r.Host = tc.host
		if tc.contentType != "" {
			r.Header.Set("Content-Type", tc.contentType)
		}
		if tc.auth != "" {
			r.Header.Set("Authorization", tc.auth)
		}
		if got := isSTSRequest(r, ".s3.garage"); got != tc.want {
			t.Errorf("%s: isSTSRequest=%v, want %v", tc.name, got, tc.want)
		}
	}
}

func TestParseSTSBackend(t *testing.T) {
	if u, err := ParseSTSBackend(""); u != nil || err != nil {
		t.Errorf("empty: %v, %v", u, err)
	}
	for _, bad := range []string{"http://sts", "sts:443", "https://"} {
		if _, err := ParseSTSBackend(bad); err == nil {
			t.Errorf("%q was accepted", bad)
		}
	}
}

func startSTSProxy(t *testing.T, sts *url.URL, caOf func(dir string) string, backend string) (string, *Metrics, *http.Client) {
	t.Helper()
	dir := t.TempDir()
	ca := newCA(t)
	certFile, keyFile := filepath.Join(dir, "tls.crt"), filepath.Join(dir, "tls.key")
	ca.issue(t, certFile, keyFile, "garage", 1)
	addr := freeAddr(t)
	m := NewMetrics()
	runProxy(t, &Proxy{
		Routes:   []Route{{Listen: addr, Backend: backend}},
		CertFile: certFile, KeyFile: keyFile,
		S3Listen: addr, S3RootDomain: ".s3.garage",
		STSBackend: sts, STSCA: tlsclient.NewCA(caOf(dir)),
		Metrics: m,
	}, addr)
	return addr, m, s3Client(ca.pool)
}

func serveSTS(t *testing.T, h http.Handler) (*url.URL, *testCA) {
	t.Helper()
	dir := t.TempDir()
	ca := newCA(t)
	certFile, keyFile := filepath.Join(dir, "tls.crt"), filepath.Join(dir, "tls.key")
	ca.issue(t, certFile, keyFile, "localhost", 2)
	cert, err := tls.LoadX509KeyPair(certFile, keyFile)
	if err != nil {
		t.Fatal(err)
	}
	srv := httptest.NewUnstartedServer(h)
	srv.TLS = &tls.Config{Certificates: []tls.Certificate{cert}, MinVersion: tls.VersionTLS12}
	srv.StartTLS()
	t.Cleanup(srv.Close)
	_, port, err := net.SplitHostPort(srv.Listener.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	return &url.URL{Scheme: "https", Host: "localhost:" + port}, ca
}

func writeCA(t *testing.T, path string, ca *testCA) string {
	t.Helper()
	if err := os.WriteFile(path, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: ca.cert.Raw}), 0o600); err != nil {
		t.Fatal(err)
	}
	return path
}

func TestSTSRequestsGoToTheCredentialsEndpoint(t *testing.T) {
	sts, stsCA := serveSTS(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_ = r.ParseForm()
		w.Header().Set("Retry-After", "20")
		w.WriteHeader(http.StatusServiceUnavailable)
		fmt.Fprintf(w, "sts %s %s", r.URL.Path, r.Form.Get("WebIdentityToken"))
	}))
	garage := serveBackend(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		fmt.Fprintf(w, "garage %s", r.URL.Path)
	}))
	addr, m, c := startSTSProxy(t, sts, func(dir string) string { return writeCA(t, filepath.Join(dir, "ca.crt"), stsCA) }, garage)

	for _, path := range []string{"/", "/d8-monitoring/loki"} {
		resp, err := c.Post("https://"+addr+path, testForm, strings.NewReader("WebIdentityToken=tok"))
		if err != nil {
			t.Fatal(err)
		}
		body, _ := io.ReadAll(resp.Body)
		_ = resp.Body.Close()
		if want := "sts " + path + " tok"; string(body) != want {
			t.Errorf("%s: answered %q, want %q", path, body, want)
		}
		if resp.StatusCode != http.StatusServiceUnavailable || resp.Header.Get("Retry-After") != "20" {
			t.Errorf("%s: %d, Retry-After %q: the answer did not come through", path, resp.StatusCode, resp.Header.Get("Retry-After"))
		}
	}

	resp, err := c.Post("https://"+addr+"/loki/key?uploads", testForm, nil)
	if err != nil {
		t.Fatal(err)
	}
	body, _ := io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	if string(body) != "garage /loki/key" {
		t.Errorf("an S3 request answered %q", body)
	}
	waitFor(t, func() bool { return histogramCount(t, m, OtherBucket) == 1 })
}

func TestSTSBackendIsVerified(t *testing.T) {
	reached := false
	sts, _ := serveSTS(t, http.HandlerFunc(func(http.ResponseWriter, *http.Request) { reached = true }))
	garage := serveBackend(t, http.NotFoundHandler())
	other := newCA(t)
	addr, _, c := startSTSProxy(t, sts, func(dir string) string { return writeCA(t, filepath.Join(dir, "ca.crt"), other) }, garage)

	resp, err := c.Post("https://"+addr+"/", testForm, strings.NewReader("WebIdentityToken=tok"))
	if err != nil {
		t.Fatal(err)
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusServiceUnavailable || resp.Header.Get("Retry-After") == "" {
		t.Errorf("%d, Retry-After %q, want 503 to retry", resp.StatusCode, resp.Header.Get("Retry-After"))
	}
	if reached {
		t.Error("the token went to an endpoint the CA does not verify")
	}
}
