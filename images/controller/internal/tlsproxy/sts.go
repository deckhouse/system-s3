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
	"context"
	"crypto/tls"
	"fmt"
	"log"
	"log/slog"
	"mime"
	"net"
	"net/http"
	"net/http/httputil"
	"net/url"
	"strings"
	"time"

	"github.com/deckhouse/sds-common-lib/logger"
	"github.com/deckhouse/system-s3/images/controller/internal/tlsclient"
)

const (
	// EnvSTSBackend is the https URL of the credentials endpoint the S3 route
	// passes credentials requests to; empty means they go to Garage like the rest.
	EnvSTSBackend = "TLS_STS_BACKEND"
	// EnvSTSCAFile is the CA that endpoint is verified with.
	EnvSTSCAFile = "TLS_STS_CA_FILE"

	stsResponseTimeout = 60 * time.Second
	stsRetryAfter      = "5"
)

// ParseSTSBackend reads the EnvSTSBackend format; an empty raw is no backend.
func ParseSTSBackend(raw string) (*url.URL, error) {
	if raw == "" {
		return nil, nil
	}
	u, err := url.Parse(raw)
	if err != nil {
		return nil, err
	}
	if u.Scheme != "https" || u.Host == "" {
		return nil, fmt.Errorf("%q is not an https URL", raw)
	}
	return u, nil
}

// isSTSRequest tells a credentials request from an S3 one on the same address.
//
// S3 has no unsigned POST without a query and with a urlencoded form: an object
// posted by a browser is multipart/form-data, and every other POST has a query.
// The path is not looked at, so both "/" with a RoleArn, which is what the SDKs
// send, and "/<namespace>/<name>" are recognised.
func isSTSRequest(r *http.Request, rootDomain string) bool {
	if r.Method != http.MethodPost || r.URL.RawQuery != "" || hostBucket(r, rootDomain) != "" {
		return false
	}
	if auth := r.Header.Get("Authorization"); auth != "" {
		return strings.HasPrefix(auth, "Bearer ")
	}
	mediaType, _, err := mime.ParseMediaType(r.Header.Get("Content-Type"))
	return err == nil && mediaType == "application/x-www-form-urlencoded"
}

func (p *Proxy) stsProxy(errLog *log.Logger) http.Handler {
	if p.STSBackend == nil {
		return nil
	}
	return &httputil.ReverseProxy{
		Rewrite: func(pr *httputil.ProxyRequest) {
			pr.Out.URL.Scheme = p.STSBackend.Scheme
			pr.Out.URL.Host = p.STSBackend.Host
			pr.Out.Host = p.STSBackend.Host
		},
		Transport:    stsTransport(p.STSCA),
		ErrorHandler: p.stsError,
		ErrorLog:     errLog,
	}
}

func stsTransport(ca *tlsclient.CA) *http.Transport {
	dialer := &net.Dialer{Timeout: dialTimeout, KeepAlive: 30 * time.Second}
	return &http.Transport{
		Proxy: nil,
		DialTLSContext: func(ctx context.Context, network, addr string) (net.Conn, error) {
			host, _, err := net.SplitHostPort(addr)
			if err != nil {
				return nil, err
			}
			cfg, err := ca.Config(host)
			if err != nil {
				return nil, err
			}
			return (&tls.Dialer{NetDialer: dialer, Config: cfg}).DialContext(ctx, network, addr)
		},
		IdleConnTimeout:       backendIdleTimeout,
		ResponseHeaderTimeout: stsResponseTimeout,
		DisableCompression:    true,
	}
}

func (p *Proxy) stsError(w http.ResponseWriter, r *http.Request, err error) {
	if r.Context().Err() != nil {
		w.WriteHeader(statusClientClosedRequest)
		return
	}
	p.Log.Warn("the credentials endpoint did not answer", logger.Err(err), slog.String("backend", p.STSBackend.Host))
	w.Header().Set("Retry-After", stsRetryAfter)
	w.WriteHeader(http.StatusServiceUnavailable)
}
