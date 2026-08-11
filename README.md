# graphflow-stream-go

[![CI](https://github.com/thaicn1712/graphflow-stream-go/actions/workflows/ci.yml/badge.svg?branch=main)](https://github.com/thaicn1712/graphflow-stream-go/actions/workflows/ci.yml)
[![Go Reference](https://pkg.go.dev/badge/github.com/thaicn1712/graphflow-stream-go.svg)](https://pkg.go.dev/github.com/thaicn1712/graphflow-stream-go)
[![license](https://img.shields.io/github/license/thaicn1712/graphflow-stream-go.svg?style=flat)](LICENSE)

Token-level streaming, runtime fan-out, and self-consistency voting for Go agent handlers. The Go port of [`graphflow-stream`](https://crates.io/crates/graphflow-stream) (Rust) — same ideas, adapted to Go idioms: no graph-framework dependency, just an ambient event channel carried on `context.Context`, the same way `net/http` carries request-scoped values, wrapping whatever `func(ctx, input) (string, error)` you already call your LLM with.

## Install

```bash
go get github.com/thaicn1712/graphflow-stream-go
```

## Streaming

`Emit*` calls from inside a `Handler` are ambient — no channel to thread through by hand — and observable on `Spawn`'s returned channel:

```go
handler := func(ctx context.Context, input string) (string, error) {
    for _, word := range []string{"Hello", ",", " ", "world", "!"} {
        graphflowstream.EmitToken(ctx, "greeting", word)
    }
    return "Hello, world!", nil
}

events, results := graphflowstream.Spawn(ctx, handler, "", 16)
for event := range events {
    if event.Kind == graphflowstream.EventToken {
        fmt.Print(event.Delta)
    }
}
result := <-results // result.Output, result.Err
```

Calling an `Emit*` function outside a `Spawn`ed call is a silent no-op — safe to leave in a `Handler` you also call directly in a test.

`CollectText` is the common case of `Spawn` when all you want is the joined token text:

```go
text, err := graphflowstream.CollectText(ctx, handler, "", 16)
```

## Runtime fan-out (`RunDynamicMap`)

For "run this once per item in a list I only know at runtime" — once per retrieved document, once per subtask an LLM just planned out — which a fixed slice of handlers can't express:

```go
results, err := graphflowstream.RunDynamicMap(ctx, func(input string) []graphflowstream.MapChild {
    docs := retrieveDocs(input) // however many this run found
    children := make([]graphflowstream.MapChild, len(docs))
    for i, doc := range docs {
        children[i] = graphflowstream.MapChild{Key: doc.ID, Handler: summarize, Input: doc.Text}
    }
    return children
}, query)
// results["doc_17"] == the summary handler produced for that doc
```

## Self-consistency voting (`RunEnsemble`)

Sample the same handler several times (usually with temperature > 0) and combine the answers instead of trusting a single draw:

```go
result, err := graphflowstream.RunEnsemble(ctx, classifyIntent, input, 3, graphflowstream.MajorityVote)
```

`MajorityVote` is the built-in reducer; pass your own `func([]string) string` for anything else (joining, ranking, an LLM-as-judge pick).

## Recording and replay

A `Recording` is JSON-serializable, so a run can be saved and replayed later — to debug a past run, or demo a UI without calling an LLM again:

```go
events, results := graphflowstream.Spawn(ctx, handler, "", 16)
recording := graphflowstream.Record(events)
<-results

blob, _ := json.Marshal(recording)
// ...later, possibly in a different process...
var restored graphflowstream.Recording
json.Unmarshal(blob, &restored)

for event := range restored.Replay(16) {
    // same events, same timing as the original run
}
```

## Examples

```bash
go run ./examples/map_and_ensemble
```

## License

MIT
