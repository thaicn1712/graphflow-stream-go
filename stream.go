// Package graphflowstream adds token-level streaming, runtime fan-out, and
// self-consistency voting on top of a plain Handler — the Go port of
// graphflow-stream (Rust), adapted to a Handler-based world instead of
// graph-flow's Task/Context: no graph-framework dependency, just an ambient
// event channel carried on context.Context, the same way net/http carries
// request-scoped values.
package graphflowstream

import (
	"context"
	"sync"
	"time"
)

// EventKind discriminates a StreamEvent — Go has no tagged-union enum, so
// this plus the fields below stand in for Rust's StreamEvent enum.
type EventKind string

const (
	EventTaskStarted  EventKind = "task_started"
	EventToken        EventKind = "token"
	EventTaskFinished EventKind = "task_finished"
	EventTaskFailed   EventKind = "task_failed"
)

// StreamEvent is an incremental event emitted while a Handler run is in
// flight. Delta is only meaningful for EventToken; Error only for
// EventTaskFailed. JSON-serializable so a run can be recorded and replayed.
type StreamEvent struct {
	Kind   EventKind `json:"kind"`
	TaskID string    `json:"task_id"`
	Delta  string    `json:"delta,omitempty"`
	Error  string    `json:"error,omitempty"`
}

func taskStarted(taskID string) StreamEvent {
	return StreamEvent{Kind: EventTaskStarted, TaskID: taskID}
}
func tokenEvent(taskID, delta string) StreamEvent {
	return StreamEvent{Kind: EventToken, TaskID: taskID, Delta: delta}
}
func taskFinished(taskID string) StreamEvent {
	return StreamEvent{Kind: EventTaskFinished, TaskID: taskID}
}
func taskFailed(taskID, err string) StreamEvent {
	return StreamEvent{Kind: EventTaskFailed, TaskID: taskID, Error: err}
}

type streamKey struct{}

// streamSink is the ambient channel + a guard against sending on a channel
// whose reader has already stopped draining (Recv side closed / dropped).
type streamSink struct {
	ch chan StreamEvent
}

func withSink(ctx context.Context, sink *streamSink) context.Context {
	return context.WithValue(ctx, streamKey{}, sink)
}

func sinkFrom(ctx context.Context) (*streamSink, bool) {
	sink, ok := ctx.Value(streamKey{}).(*streamSink)
	return sink, ok
}

// Emit sends event on the ambient stream, if one is active; a no-op
// otherwise (e.g. a Handler called directly, outside Spawn).
func Emit(ctx context.Context, event StreamEvent) {
	if sink, ok := sinkFrom(ctx); ok {
		select {
		case sink.ch <- event:
		case <-ctx.Done():
		}
	}
}

// EmitStarted emits an EventTaskStarted on the ambient stream.
func EmitStarted(ctx context.Context, taskID string) { Emit(ctx, taskStarted(taskID)) }

// EmitToken emits an EventToken on the ambient stream.
func EmitToken(ctx context.Context, taskID, delta string) { Emit(ctx, tokenEvent(taskID, delta)) }

// EmitFinished emits an EventTaskFinished on the ambient stream.
func EmitFinished(ctx context.Context, taskID string) { Emit(ctx, taskFinished(taskID)) }

// EmitFailed emits an EventTaskFailed on the ambient stream.
func EmitFailed(ctx context.Context, taskID, err string) { Emit(ctx, taskFailed(taskID, err)) }

// Result is what a spawned Handler produced, once it's done.
type Result struct {
	Output string
	Err    error
}

// Spawn runs handler in a new goroutine with an ambient stream scope active,
// so its Emit* calls (and any it makes transitively) are observable on the
// returned channel. The event channel is closed once handler returns and its
// Result has been delivered — always drain it to completion, or the
// goroutine can block trying to send.
func Spawn(ctx context.Context, handler Handler, input string, buffer int) (<-chan StreamEvent, <-chan Result) {
	sink := &streamSink{ch: make(chan StreamEvent, buffer)}
	results := make(chan Result, 1)

	go func() {
		defer close(sink.ch)
		output, err := handler(withSink(ctx, sink), input)
		results <- Result{Output: output, Err: err}
		close(results)
	}()

	return sink.ch, results
}

// CollectText runs handler via Spawn and joins every EventToken delta it
// emits into one string, in order. Returns handler's error, if any.
func CollectText(ctx context.Context, handler Handler, input string, buffer int) (string, error) {
	events, results := Spawn(ctx, handler, input, buffer)
	var text string
	for event := range events {
		if event.Kind == EventToken {
			text += event.Delta
		}
	}
	result := <-results
	return text, result.Err
}

// RecordedEvent is a StreamEvent plus its offset from the start of the
// recording.
type RecordedEvent struct {
	Event StreamEvent   `json:"event"`
	At    time.Duration `json:"at"`
}

// Recording is every StreamEvent a channel produced, with timing —
// serializable, so a run can be saved and replayed later: to debug a past
// run, or demo a UI without calling an LLM again.
type Recording struct {
	Events []RecordedEvent `json:"events"`
}

// Record drains events into a Recording, timestamping each event from the
// moment Record was called.
func Record(events <-chan StreamEvent) Recording {
	start := time.Now()
	recording := Recording{}
	for event := range events {
		recording.Events = append(recording.Events, RecordedEvent{Event: event, At: time.Since(start)})
	}
	return recording
}

// Replay re-emits this recording on a fresh channel, preserving the original
// timing between events. The channel is closed once every event has been
// sent.
func (r Recording) Replay(buffer int) <-chan StreamEvent {
	out := make(chan StreamEvent, buffer)
	go func() {
		defer close(out)
		var last time.Duration
		for _, recorded := range r.Events {
			if wait := recorded.At - last; wait > 0 {
				time.Sleep(wait)
			}
			last = recorded.At
			out <- recorded.Event
		}
	}()
	return out
}

// MajorityVote is a ready-made reducer for RunEnsemble: the most common
// response wins, ties broken by whichever came first. Fits self-consistency
// prompting, where every run should converge on the same discrete answer.
func MajorityVote(responses []string) string {
	type count struct {
		response string
		n        int
	}
	var counts []count
	for _, response := range responses {
		found := false
		for i := range counts {
			if counts[i].response == response {
				counts[i].n++
				found = true
				break
			}
		}
		if !found {
			counts = append(counts, count{response: response, n: 1})
		}
	}
	best := ""
	bestN := -1
	for _, c := range counts {
		if c.n > bestN {
			best, bestN = c.response, c.n
		}
	}
	return best
}

// RunEnsemble runs handler `runs` times (at least 1) concurrently against
// the same input and combines the outputs with reduce — self-consistency
// prompting: sample an LLM call several times (usually with temperature > 0)
// and combine the answers instead of trusting a single draw. Unlike the
// Rust original (which only collects a run's response if it returned one),
// every successful Go call contributes its output, including an empty
// string, since Handler has no "no response" case to skip.
func RunEnsemble(ctx context.Context, handler Handler, input string, runs int, reduce func([]string) string) (string, error) {
	if runs < 1 {
		runs = 1
	}

	type outcome struct {
		output string
		err    error
	}
	outcomes := make(chan outcome, runs)
	var wg sync.WaitGroup
	for i := 0; i < runs; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			output, err := handler(ctx, input)
			outcomes <- outcome{output: output, err: err}
		}()
	}
	go func() {
		wg.Wait()
		close(outcomes)
	}()

	var responses []string
	var firstErr error
	for o := range outcomes {
		if o.err != nil {
			if firstErr == nil {
				firstErr = o.err
			}
			continue
		}
		responses = append(responses, o.output)
	}
	if firstErr != nil {
		return "", firstErr
	}
	return reduce(responses), nil
}

// MapChild is one child to fan out to in RunDynamicMap: an identifying key
// (used in the result map and as its task_id on the ambient stream) plus the
// handler to run for it.
type MapChild struct {
	Key     string
	Handler Handler
	Input   string
}

// RunDynamicMap fans out to childrenFn(input)'s children concurrently — the
// same shape as a construction-time list of handlers, except the number and
// identity of children isn't fixed until RunDynamicMap actually runs. This
// is what LangGraph's Send API covers in Python: "run this step once per
// item in a list I only know at runtime" (once per retrieved document, once
// per subtask an LLM just planned out), which a fixed slice can't express.
// Returns each child's output keyed by MapChild.Key; a child's error aborts
// the whole map and returns the first error encountered.
func RunDynamicMap(ctx context.Context, childrenFn func(input string) []MapChild, input string) (map[string]string, error) {
	children := childrenFn(input)

	type outcome struct {
		key    string
		output string
		err    error
	}
	outcomes := make(chan outcome, len(children))
	var wg sync.WaitGroup
	for _, child := range children {
		wg.Add(1)
		go func(child MapChild) {
			defer wg.Done()
			output, err := child.Handler(ctx, child.Input)
			outcomes <- outcome{key: child.Key, output: output, err: err}
		}(child)
	}
	go func() {
		wg.Wait()
		close(outcomes)
	}()

	results := make(map[string]string, len(children))
	var firstErr error
	for o := range outcomes {
		if o.err != nil {
			if firstErr == nil {
				firstErr = o.err
			}
			continue
		}
		results[o.key] = o.output
	}
	if firstErr != nil {
		return nil, firstErr
	}
	return results, nil
}
