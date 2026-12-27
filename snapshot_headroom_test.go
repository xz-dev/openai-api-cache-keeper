package main

import (
	"errors"
	"testing"
	"time"
)

// Admission must leave room to read the histories it just accepted. Keep one
// snapshot open while a second parent is expanded through the HTTP handler.
func TestConcurrentContinuationAtMetadataLimit(t *testing.T) {
	const item = `{"role":"user","content":"first"}`
	const alias = respMetaOverhead + int64(len("resp_A"))
	const shared = 2*nodeMetaOverhead + hashMetaOverhead
	up, srv, k := newTestKeeper(t, func(c *config) {
		c.storeMetaBytes = shared + 3*alias + pinMetaOverhead
	})
	s := k.store
	owner := [32]byte{}
	for _, id := range []string{"resp_A", "resp_B", "resp_C"} {
		mustReviewPut(t, s, id, owner, "", items(item))
	}
	first, err := s.snapshotID(t.Context(), "resp_B", owner, false)
	if err != nil {
		t.Fatal(err)
	}
	defer first.Close()
	status, _, _ := post(t, srv, "", `{"previous_response_id":"resp_C","input":"next","store":false}`)
	if status != 200 {
		t.Fatalf("second continuation: status %d", status)
	}
	checkItems(t, up.last(), []string{item, `{"content":"next","role":"user"}`})
	up.mu.Lock()
	sends := up.n
	up.mu.Unlock()
	if sends != 1 {
		t.Fatalf("upstream sends=%d", sends)
	}
	if _, valid := s.ownedID("resp_A", owner); valid {
		t.Fatal("expected oldest alias to make room for readers")
	}
	second, err := s.snapshotID(t.Context(), "resp_C", owner, false)
	if err != nil {
		t.Fatal(err)
	}
	defer second.Close()
	if _, meta, _, _, aliases := inspectStore(t, s); aliases != 2 || meta != shared+2*alias+2*pinMetaOverhead {
		t.Fatalf("aliases=%d meta=%d", aliases, meta)
	}
	if extra, err := s.snapshotID(t.Context(), "resp_C", owner, false); !errors.Is(err, errStoreBudget) {
		if extra != nil {
			extra.Close()
		}
		t.Fatal("read exceeded the hard metadata budget")
	}
	if err := second.Close(); err != nil {
		t.Fatal(err)
	}
	if err := first.Close(); err != nil {
		t.Fatal(err)
	}
	waitAdmissionCredits(t, k, admissionCredits{})
	if _, meta, _, _, aliases := inspectStore(t, s); aliases != 2 || meta != shared+2*alias {
		t.Fatalf("after close: aliases=%d meta=%d", aliases, meta)
	}
}

func TestAdmissionWithActiveSnapshot(t *testing.T) {
	const item = `"first"`
	const alias = respMetaOverhead + 1
	const shared = 2*nodeMetaOverhead + hashMetaOverhead
	s := newTestStore(t, time.Hour, 1<<20, shared+3*alias+pinMetaOverhead, 1<<19, 4<<20)
	owner := [32]byte{}
	for _, id := range []string{"A", "B"} {
		mustReviewPut(t, s, id, owner, "", items(item))
	}
	held, err := s.snapshotID(t.Context(), "B", owner, false)
	if err != nil {
		t.Fatal(err)
	}
	defer held.Close()
	mustReviewPut(t, s, "C", owner, "", items(item))
	if _, meta, _, _, aliases := inspectStore(t, s); aliases != 2 || meta != shared+2*alias+pinMetaOverhead {
		t.Fatalf("active read caused excess eviction: aliases=%d meta=%d", aliases, meta)
	}
	for _, id := range []string{"B", "C"} {
		roundtrip(t, s, id, owner, []string{item})
	}
}

func TestNativeContinuationAtMetadataLimit(t *testing.T) {
	const parent, filler = "resp_parent", "resp_filler"
	const prior = `{"role":"user","content":"prior"}`
	const delta = `{"role":"user","content":"next"}`
	const used = 2*nodeMetaOverhead + hashMetaOverhead + 2*respMetaOverhead + int64(len(filler)+len(parent))
	up, srv, k := newWSNativeKeeper(t, func(c *config) { c.storeMetaBytes = used + pinMetaOverhead - 1 })
	for _, id := range []string{filler, parent} {
		mustReviewPut(t, k.store, id, [32]byte{}, "", items(prior))
	}
	conn := dialWS(t, srv, "")
	ev := wsCreate(t, conn, `{"type":"response.create","model":"m","previous_response_id":"`+parent+`","input":[`+delta+`]}`)
	up.mu.Lock()
	n := len(up.frames)
	up.mu.Unlock()
	if ev["type"] != "response.completed" || n != 1 {
		t.Fatalf("event=%v creates=%d", ev["type"], n)
	}
	frame := up.frame(0)
	if _, prev := frame["previous_response_id"]; prev || string(frame["input"]) != `[`+prior+`,`+delta+`]` {
		t.Fatal("incorrect continuation")
	}
}
