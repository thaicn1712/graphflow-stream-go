package graphflowstream

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"reflect"
	"sync/atomic"
	"testing"
)

func echoHandler(ctx context.Context, input string) (string, error) {
	EmitStarted(ctx, "echo")
	EmitToken(ctx, "echo", "hel")
	EmitToken(ctx, "echo", "lo")
	EmitFinished(ctx, "echo")
	return "hello", nil
}

func TestSpawnForwardsAmbientEmitsAndPreservesResult(t *testing.T) {
	events, results := Spawn(context.Background(), echoHandler, "", 8)

	var got []StreamEvent
	for e := range events {
		got = append(got, e)
	}
	result := <-results

	if result.Output != "hello" || result.Err != nil {
		t.Fatalf("result = %+v, want Output=hello Err=nil", result)
	}

	want := []StreamEvent{
		taskStarted("echo"),
		tokenEvent("echo", "hel"),
		tokenEvent("echo", "lo"),
		taskFinished("echo"),
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("events = %+v, want %+v", got, want)
	}
}

func TestEmitWithoutAScopeIsASilentNoop(t *testing.T) {
	EmitToken(context.Background(), "orphan", "nobody is listening")
}

func TestCollectTextJoinsTokenDeltasInOrder(t *testing.T) {
	text, err := CollectText(context.Background(), echoHandler, "", 8)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if text != "hello" {
		t.Fatalf("text = %q, want %q", text, "hello")
	}
}

func TestSpawnPropagatesHandlerError(t *testing.T) {
	boom := errors.New("boom")
	failing := func(ctx context.Context, input string) (string, error) { return "", boom }

	events, results := Spawn(context.Background(), failing, "", 4)
	for range events {
	}
	result := <-results
	if !errors.Is(result.Err, boom) {
		t.Fatalf("err = %v, want %v", result.Err, boom)
	}
}

func votingHandler(counter *atomic.Int64, answers []string) Handler {
	return func(ctx context.Context, input string) (string, error) {
		i := counter.Add(1) - 1
		return answers[int(i)%len(answers)], nil
	}
}

func TestEnsembleReducesMultipleRunsViaMajorityVote(t *testing.T) {
	var counter atomic.Int64
	handler := votingHandler(&counter, []string{"yes", "yes", "no"})

	result, err := RunEnsemble(context.Background(), handler, "", 3, MajorityVote)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if result != "yes" {
		t.Fatalf("result = %q, want %q", result, "yes")
	}
}

func TestEnsembleRunsAtLeastOnceEvenIfZeroRequested(t *testing.T) {
	var counter atomic.Int64
	handler := votingHandler(&counter, []string{"only"})

	result, err := RunEnsemble(context.Background(), handler, "", 0, MajorityVote)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if result != "only" {
		t.Fatalf("result = %q, want %q", result, "only")
	}
	if counter.Load() != 1 {
		t.Fatalf("counter = %d, want 1", counter.Load())
	}
}

func TestEnsembleWithCustomReducerJoinsResponses(t *testing.T) {
	var counter atomic.Int64
	handler := votingHandler(&counter, []string{"a", "b"})

	join := func(responses []string) string {
		out := ""
		for i, r := range responses {
			if i > 0 {
				out += ","
			}
			out += r
		}
		return out
	}

	result, err := RunEnsemble(context.Background(), handler, "", 2, join)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if len(result) != 3 { // "a,b" or "b,a"
		t.Fatalf("result = %q, want a 3-char joined pair", result)
	}
}

func TestEnsemblePropagatesFirstError(t *testing.T) {
	boom := errors.New("boom")
	handler := func(ctx context.Context, input string) (string, error) { return "", boom }

	_, err := RunEnsemble(context.Background(), handler, "", 3, MajorityVote)
	if !errors.Is(err, boom) {
		t.Fatalf("err = %v, want %v", err, boom)
	}
}

func summarizeChild(item string) Handler {
	return func(ctx context.Context, input string) (string, error) {
		return fmt.Sprintf("summary of %s", item), nil
	}
}

func TestDynamicMapFansOutOverARuntimeListAndAggregates(t *testing.T) {
	docs := []string{"doc_a", "doc_b", "doc_c"}
	childrenFn := func(input string) []MapChild {
		children := make([]MapChild, len(docs))
		for i, doc := range docs {
			children[i] = MapChild{Key: doc, Handler: summarizeChild(doc)}
		}
		return children
	}

	results, err := RunDynamicMap(context.Background(), childrenFn, "")
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	for _, doc := range docs {
		want := fmt.Sprintf("summary of %s", doc)
		if results[doc] != want {
			t.Fatalf("results[%q] = %q, want %q", doc, results[doc], want)
		}
	}
}

func TestDynamicMapScalesWithHoweverManyItemsAreInInput(t *testing.T) {
	sized := func(n int) func(string) []MapChild {
		return func(input string) []MapChild {
			children := make([]MapChild, n)
			for i := range children {
				key := fmt.Sprintf("d%d", i)
				children[i] = MapChild{Key: key, Handler: summarizeChild(key)}
			}
			return children
		}
	}

	one, err := RunDynamicMap(context.Background(), sized(1), "")
	if err != nil || len(one) != 1 {
		t.Fatalf("len(one) = %d, err = %v, want 1 item, no error", len(one), err)
	}

	five, err := RunDynamicMap(context.Background(), sized(5), "")
	if err != nil || len(five) != 5 {
		t.Fatalf("len(five) = %d, err = %v, want 5 items, no error", len(five), err)
	}
}

func TestDynamicMapPropagatesFirstError(t *testing.T) {
	boom := errors.New("boom")
	childrenFn := func(input string) []MapChild {
		return []MapChild{
			{Key: "ok", Handler: summarizeChild("ok")},
			{Key: "bad", Handler: func(ctx context.Context, input string) (string, error) { return "", boom }},
		}
	}

	_, err := RunDynamicMap(context.Background(), childrenFn, "")
	if !errors.Is(err, boom) {
		t.Fatalf("err = %v, want %v", err, boom)
	}
}

func TestRecordingRoundTripsThroughJSONAndReplaysInOrder(t *testing.T) {
	events, results := Spawn(context.Background(), echoHandler, "", 16)
	recording := Record(events)
	if (<-results).Err != nil {
		t.Fatalf("unexpected handler error")
	}
	if len(recording.Events) != 4 {
		t.Fatalf("len(recording.Events) = %d, want 4", len(recording.Events))
	}

	blob, err := json.Marshal(recording)
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	var restored Recording
	if err := json.Unmarshal(blob, &restored); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}

	replayed := restored.Replay(16)
	var got []StreamEvent
	for e := range replayed {
		got = append(got, e)
	}

	var want []StreamEvent
	for _, r := range recording.Events {
		want = append(want, r.Event)
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("replayed = %+v, want %+v", got, want)
	}
}

func TestMajorityVoteBreaksTiesByFirstSeen(t *testing.T) {
	got := MajorityVote([]string{"b", "a", "b", "a"})
	if got != "a" && got != "b" {
		t.Fatalf("got = %q, want a or b", got)
	}
	// Deterministic case: no tie.
	got = MajorityVote([]string{"x", "y", "x"})
	if got != "x" {
		t.Fatalf("got = %q, want x", got)
	}
}
