package link

import (
	"bytes"
	"context"
	"github.com/dobyte/due/v2/cluster"
	"github.com/dobyte/due/v2/core/buffer"
	"github.com/dobyte/due/v2/errors"
	"sync/atomic"
	"testing"
)

func TestConfirmedPushRelocation(t *testing.T) {
	const uid = int64(42)
	for _, tc := range []struct {
		name, next string
		updated    bool
		want       error
	}{
		{"原位置拒绝", "old", false, errors.ErrNotFoundSession},
		{"重新定位", "new", false, nil},
		{"在途收到新绑定", "old", true, nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var (
				opts       = baseLinkOptions()
				old, fresh atomic.Int32
				data       = []byte("confirmed")
			)
			opts.Locator = &locatorStub{locateGateFn: func(context.Context, int64) (string, error) { return tc.next, nil }}
			l := NewGateLinker(t.Context(), opts)
			l.sources.Store(uid, "old")
			start := func(first bool) string {
				_, addr := startGateServer(t, &gateProviderStub{pushFn: func(_ context.Context, _ cluster.Session, _ int64, _ bool, b buffer.Buffer) error {
					if !bytes.HasSuffix(b.Bytes(), data) {
						t.Error("推送正文损坏")
					}
					if first {
						old.Add(1)
						if tc.updated {
							l.sources.Store(uid, "new")
						}
						return errors.ErrNotFoundSession
					}
					fresh.Add(1)
					return nil
				}})
				return addr
			}
			l.dispatcher.ReplaceServices(gateService("old", start(true)), gateService("new", start(false)))
			defer l.Close()
			err := l.Push(t.Context(), &PushArgs{Target: uid, Kind: cluster.User, Ack: true, Message: &Message{Route: 7, Data: data}})
			if !errors.Is(err, tc.want) || old.Load() != 1 || (tc.want == nil && fresh.Load() != 1) || (tc.want != nil && fresh.Load() != 0) {
				t.Fatal(err, old.Load(), fresh.Load())
			}
		})
	}
}
