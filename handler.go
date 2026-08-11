package graphflowstream

import "context"

// Handler produces text from an input string — the shape most LLM call
// wrappers in Go already have. The rest of the ecosystem (guardflow,
// cacheflow, traceflow, memoryflow) decorates Handlers the way net/http
// middleware decorates http.Handler; graphflow-stream is the odd one out
// only in that it also *runs* one, since streaming needs somewhere to spawn
// the call from.
type Handler func(ctx context.Context, input string) (string, error)
