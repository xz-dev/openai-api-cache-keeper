package main

import (
	"errors"
	"testing"
	"time"
)

func TestPrivatePinReplacementWithLiveReader(t *testing.T) {
	for _, tc := range []struct {
		name   string
		want   []string
		chain  int64
		charge int64
		nodes  int
	}{
		{"item", []string{`"A"`}, 2*nodeMetaOverhead + hashMetaOverhead, 3, 2},
		{"empty", nil, nodeMetaOverhead, 0, 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := newTestStore(t, time.Hour, 1<<20, tc.chain+2*pinMetaOverhead, 1<<19, 4<<20)
			owner := [32]byte{1}
			accept := func(old string) (string, string, error) {
				return s.accept("", owner, sliceItems(items(tc.want...)), old, false, true)
			}
			check := func(pins int64) {
				t.Helper()
				live, meta, pinned, nodes, aliases := inspectStore(t, s)
				if live != tc.charge || meta != tc.chain+pins*pinMetaOverhead || pinned != tc.charge || nodes != tc.nodes || aliases != 0 {
					t.Fatalf("pins=%d: live=%d meta=%d pinned=%d nodes=%d aliases=%d", pins, live, meta, pinned, nodes, aliases)
				}
			}
			node, first, err := accept("")
			if err != nil || first == "" {
				t.Fatalf("first pin: %v", err)
			}
			check(1)
			h, err := s.snapshotID(t.Context(), first, owner, true)
			if err != nil {
				t.Fatal(err)
			}
			defer h.Close()
			check(2)
			next, replacement, err := accept(first)
			if err != nil || next != node || replacement == "" || replacement == first {
				t.Fatalf("replace with reader open: err=%v sameNode=%t newPin=%t", err, next == node, replacement != "" && replacement != first)
			}
			check(2)
			if err := h.Close(); err != nil {
				t.Fatal(err)
			}
			check(1)
			// Even an empty private history needs the last slot for a future reader.
			if n, pin, err := accept(""); !errors.Is(err, errStoreBudget) || n != "" || pin != "" {
				t.Fatalf("extra private pin: err=%v published=%t", err, n != "" || pin != "")
			}
			check(1)
			if _, ok := s.getPinned(first, owner); ok {
				t.Fatal("old pin survived replacement")
			}
			got, ok := s.getPinned(replacement, owner)
			if !ok {
				t.Fatal("replacement unreadable")
			}
			checkItems(t, got, tc.want)
			check(1)
			if err := s.release(replacement); err != nil {
				t.Fatal(err)
			}
			if live, meta, pinned, nodes, aliases := inspectStore(t, s); live != 0 || meta != 0 || pinned != 0 || nodes != 0 || aliases != 0 {
				t.Fatalf("after release: live=%d meta=%d pinned=%d nodes=%d aliases=%d", live, meta, pinned, nodes, aliases)
			}
		})
	}
}
