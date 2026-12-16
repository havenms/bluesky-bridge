package connector

import (
	"context"
	"fmt"
	"sort"
	"strconv"
	"testing"
	"time"

	"github.com/bluesky-social/indigo/api/chat"
	"github.com/bluesky-social/indigo/atproto/syntax"
)

// fakeChat is the chat API of one account: conversations, each with its
// messages oldest first, paged as Bluesky pages them.
type fakeChat struct {
	convos map[string][]*chat.ConvoDefs_MessageView
	calls  int
}

func (f *fakeChat) add(convo, id string, at time.Time) {
	f.convos[convo] = append(f.convos[convo], &chat.ConvoDefs_MessageView{
		Id: id, SentAt: at.UTC().Format(syntax.AtprotoDatetimeLayout), Text: id,
		Sender: &chat.ConvoDefs_MessageViewSender{Did: "did:plc:aaaaaaaaaaaaaaaaaaaaaaaa"},
	})
}

// list pages the conversations by last activity, newest first, 2 a page.
func (f *fakeChat) list(cursor string) (*chat.ConvoListConvos_Output, error) {
	f.calls++
	var all []*chat.ConvoDefs_ConvoView
	for id, msgs := range f.convos {
		v := &chat.ConvoDefs_ConvoView{Id: id, Rev: "r" + id}
		if len(msgs) > 0 {
			v.LastMessage = &chat.ConvoDefs_ConvoView_LastMessage{ConvoDefs_MessageView: msgs[len(msgs)-1]}
		}
		all = append(all, v)
	}
	sort.Slice(all, func(i, j int) bool { return lastActivityOf(all[i]).After(lastActivityOf(all[j])) })
	start, _ := strconv.Atoi(cursor)
	end := min(start+2, len(all))
	out := &chat.ConvoListConvos_Output{Convos: all[start:end]}
	if end < len(all) {
		next := strconv.Itoa(end)
		out.Cursor = &next
	}
	return out, nil
}

// get pages one conversation newest first, 100 a page.
func (f *fakeChat) get(convo string) func(string) (*chat.ConvoGetMessages_Output, error) {
	return func(cursor string) (*chat.ConvoGetMessages_Output, error) {
		f.calls++
		msgs := f.convos[convo]
		start, _ := strconv.Atoi(cursor)
		var out chat.ConvoGetMessages_Output
		for i := len(msgs) - 1 - start; i >= 0 && len(out.Messages) < listPageSize; i-- {
			out.Messages = append(out.Messages, &chat.ConvoGetMessages_Output_Messages_Elem{ConvoDefs_MessageView: msgs[i]})
		}
		if start+len(out.Messages) < len(msgs) {
			next := strconv.Itoa(start + len(out.Messages))
			out.Cursor = &next
		}
		return &out, nil
	}
}

// store is the bridge database: message ids per conversation, deduped
// by id the way bridgev2 drops a message it already holds.
type store struct {
	ids    map[string]map[string]bool
	newest map[string]*chat.ConvoDefs_MessageView
	writes int
}

func (s *store) save(convo string, msgs []*chat.ConvoGetMessages_Output_Messages_Elem) {
	if s.ids[convo] == nil {
		s.ids[convo] = map[string]bool{}
	}
	// Oldest first, as the backfill sends them.
	for i := len(msgs) - 1; i >= 0; i-- {
		m := msgs[i].ConvoDefs_MessageView
		s.writes++
		if s.ids[convo][m.Id] {
			continue
		}
		s.ids[convo][m.Id] = true
		s.newest[convo] = m
	}
}

// pass is one catch-up pass, as catchUpOnce and FetchMessages run it.
func pass(t *testing.T, f *fakeChat, s *store, watermark time.Time, count int) {
	t.Helper()
	since := time.Time{}
	if !watermark.IsZero() {
		since = watermark.Add(-watermarkSkew)
	}
	changed, _, err := changedConvosSince(context.Background(), f.list, since, func() bool { return false })
	if err != nil {
		t.Fatal(err)
	}
	for _, c := range changed {
		stop := pageStop{since: since, count: count}
		if anchor := s.newest[c.Id]; anchor != nil {
			ts, _ := syntax.ParseDatetimeTime(anchor.SentAt)
			stop.hasAnchor, stop.anchorID, stop.anchorTS = true, anchor.Id, ts
		}
		msgs, err := messagesBackTo(context.Background(), f.get(c.Id), stop)
		if err != nil {
			t.Fatal(err)
		}
		s.save(c.Id, msgs)
	}
}

func TestCatchUpAfterACentury(t *testing.T) {
	pagePause = 0
	f := &fakeChat{convos: map[string][]*chat.ConvoDefs_MessageView{}}
	s := &store{ids: map[string]map[string]bool{}, newest: map[string]*chat.ConvoDefs_MessageView{}}
	t0 := time.Date(2026, 12, 1, 12, 0, 0, 0, time.UTC)

	// Before the gap: three active conversations and two quiet ones,
	// all read by a first pass with no watermark.
	for i, c := range []string{"dm-hana", "dm-avery", "dm-lin", "quiet-1", "quiet-2"} {
		f.add(c, c+"-before", t0.Add(-time.Duration(i+1)*time.Hour))
	}
	pass(t, f, s, time.Time{}, 50)
	watermark := t0

	// A century away: 1,500 messages over 100 years in three
	// conversations, and a conversation that began during the gap with
	// 120 messages (more than the 50 of a new conversation).
	const century = 100 * 365 * 24 * time.Hour
	var want []string
	for i := 0; i < 1500; i++ {
		c := []string{"dm-hana", "dm-avery", "dm-lin"}[i%3]
		id := fmt.Sprintf("gap-%04d", i)
		f.add(c, id, t0.Add(time.Duration(int64(century)/1500*int64(i+1))))
		want = append(want, id)
	}
	for i := 0; i < 120; i++ {
		id := fmt.Sprintf("new-%03d", i)
		f.add("dm-new", id, t0.Add(century/2+time.Duration(i)*time.Minute))
		want = append(want, id)
	}

	before := s.writes
	pass(t, f, s, watermark, 50)
	got := s.writes - before
	if got != len(want) {
		t.Fatalf("the pass wrote %d messages, want each of the %d once", got, len(want))
	}
	for _, id := range want {
		found := 0
		for _, ids := range s.ids {
			if ids[id] {
				found++
			}
		}
		if found != 1 {
			t.Fatalf("message %s stored %d times", id, found)
		}
	}
	// The quiet conversations were not read again.
	if len(s.ids["quiet-1"]) != 1 || len(s.ids["quiet-2"]) != 1 {
		t.Fatal("a quiet conversation changed")
	}

	// A crash before the watermark moved: the same pass runs again from
	// the old watermark. Every message is read up to the anchor, so the
	// store gets nothing new.
	again := s.writes
	pass(t, f, s, watermark, 50)
	if s.writes != again {
		t.Fatalf("a second pass wrote %d messages, want 0", s.writes-again)
	}
	total := 0
	for _, ids := range s.ids {
		total += len(ids)
	}
	if total != 5+len(want) {
		t.Fatalf("the store holds %d messages, want %d", total, 5+len(want))
	}
}

func TestNoAnchorReadsCountWithoutAWatermark(t *testing.T) {
	pagePause = 0
	f := &fakeChat{convos: map[string][]*chat.ConvoDefs_MessageView{}}
	t0 := time.Date(2026, 12, 1, 12, 0, 0, 0, time.UTC)
	for i := 0; i < 300; i++ {
		f.add("c", fmt.Sprintf("m%03d", i), t0.Add(time.Duration(i)*time.Minute))
	}
	msgs, err := messagesBackTo(context.Background(), f.get("c"), pageStop{count: 50})
	if err != nil {
		t.Fatal(err)
	}
	if len(msgs) != 50 || msgs[0].ConvoDefs_MessageView.Id != "m299" {
		t.Fatalf("got %d messages, newest %s", len(msgs), msgs[0].ConvoDefs_MessageView.Id)
	}
}
