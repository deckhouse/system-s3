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

package garage

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"slices"
	"strconv"
	"testing"

	corev1 "k8s.io/api/core/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	"github.com/deckhouse/system-s3/images/controller/internal/backend"
)

func manyKeys(n int) []keyListItem {
	keys := make([]keyListItem, n)
	for i := range keys {
		keys[i] = keyListItem{ID: fmt.Sprintf("GK%06d", i), Name: "sts-loki-ns.sa", Expired: i%2 == 0}
	}
	return keys
}

// keysServer answers ListKeys from keys, the first request and those after it each
// the way a node with the paging patch does or the way one without it does.
func keysServer(t *testing.T, keys []keyListItem, pages ...bool) (*adminClient, *int) {
	t.Helper()
	requests := 0
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		paged := pages[min(requests, len(pages)-1)]
		requests++
		out, limit := keys, unpagedKeys
		if paged {
			offset := r.URL.Query().Get("offset")
			i, _ := slices.BinarySearchFunc(keys, offset, func(k keyListItem, id string) int {
				if k.ID < id {
					return -1
				}
				if k.ID > id {
					return 1
				}
				return 0
			})
			out = keys[i:]
			if l, err := strconv.Atoi(r.URL.Query().Get("limit")); err == nil {
				limit = l
			}
		}
		_ = json.NewEncoder(w).Encode(out[:min(len(out), limit)])
	}))
	t.Cleanup(srv.Close)
	return newAdminClient(srv.URL, "token"), &requests
}

func TestListKeysReadsEveryPage(t *testing.T) {
	for _, tc := range []struct{ keys, requests int }{
		{0, 1}, {1, 1}, {keysPage - 1, 1},
		{keysPage, 2}, {keysPage + 1, 2}, {2*keysPage - 1, 3}, {12000, 3},
	} {
		t.Run(strconv.Itoa(tc.keys), func(t *testing.T) {
			want := manyKeys(tc.keys)
			svc, requests := keysServer(t, want, true)
			got, err := svc.listKeys(context.Background())
			if err != nil {
				t.Fatalf("list: %v", err)
			}
			if !slices.Equal(got, want) {
				t.Errorf("listed %d keys, want %d, each once", len(got), len(want))
			}
			if *requests != tc.requests {
				t.Errorf("%d requests, want %d", *requests, tc.requests)
			}
		})
	}
}

// During a rolling update a request may reach a node without the patch: it answers
// with the first unpagedKeys keys whatever it is asked for.
func TestListKeysNeverTakesACutListForTheWholeOne(t *testing.T) {
	for _, tc := range []struct {
		name  string
		keys  int
		pages []bool
		ok    bool
	}{
		{"old node, few keys", 100, []bool{false}, true},
		{"old node, more than a page", keysPage + 1, []bool{false}, true},
		{"old node, exactly a page", keysPage, []bool{false}, true},
		{"old node, as many as it lists", unpagedKeys, []bool{false}, false},
		{"old node, more than it lists", 12000, []bool{false}, false},
		{"old node after a new one, few keys", keysPage + 1, []bool{true, false}, true},
		{"old node after a new one, more than it lists", 12000, []bool{true, false}, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			want := manyKeys(tc.keys)
			svc, _ := keysServer(t, want, tc.pages...)
			got, err := svc.listKeys(context.Background())
			if tc.ok {
				if err != nil || !slices.Equal(got, want) {
					t.Fatalf("listed %d of %d keys, err=%v", len(got), len(want), err)
				}
				return
			}
			if _, unavailable := backend.AsUnavailable(err); !unavailable {
				t.Fatalf("listed %d of %d keys, err=%v, want an error that asks to come back", len(got), len(want), err)
			}
		})
	}
}

func TestTheSweepWritesTheStateOnlyForAKeyWithATicket(t *testing.T) {
	ctx := context.Background()
	updates := 0
	c := fake.NewClientBuilder().WithScheme(coreScheme(t)).WithInterceptorFuncs(interceptor.Funcs{
		Update: func(ctx context.Context, w client.WithWatch, obj client.Object, opts ...client.UpdateOption) error {
			updates++
			return w.Update(ctx, obj, opts...)
		},
	}).Build()
	d := testDriver(t, c, "d8-system-s3")
	store := planeOf(systemStore(), 1, true, localSC)
	keys := manyKeys(10)

	deleted := 0
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/v2/ListKeys":
			_ = json.NewEncoder(w).Encode(keys)
		case "/v2/DeleteKey":
			deleted++
		}
	}))
	defer srv.Close()
	svc := newAdminClient(srv.URL, "token")

	if swept, err := d.sweepExpiredKeys(ctx, svc, store); err != nil || swept != 5 {
		t.Fatalf("no state: swept=%d err=%v, want 5", swept, err)
	}
	if err := d.registerWriteGrant(ctx, store, "GK000002"); err != nil {
		t.Fatal(err)
	}
	if err := d.registerWriteGrant(ctx, store, "GK000003"); err != nil {
		t.Fatal(err)
	}
	updates, deleted = 0, 0
	if swept, err := d.sweepExpiredKeys(ctx, svc, store); err != nil || swept != 5 || deleted != 5 {
		t.Fatalf("swept=%d deleted=%d err=%v, want 5", swept, deleted, err)
	}
	if updates != 1 {
		t.Errorf("%d writes of the state, want one for the one expired key with a ticket", updates)
	}
	cm := &corev1.ConfigMap{}
	if err := c.Get(ctx, client.ObjectKey{Namespace: d.namespace, Name: migrationStateName(store)}, cm); err != nil {
		t.Fatal(err)
	}
	if _, ok := cm.Data[pendingWriteGrantPrefix+"GK000002"]; ok {
		t.Error("the ticket of a swept key is kept")
	}
	if _, ok := cm.Data[pendingWriteGrantPrefix+"GK000003"]; !ok {
		t.Error("the ticket of a live key is gone")
	}
}
