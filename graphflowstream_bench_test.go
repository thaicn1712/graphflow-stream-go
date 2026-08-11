package graphflowstream

import (
	"context"
	"testing"
)

func chattyHandler(tokens int) Handler {
	return func(ctx context.Context, input string) (string, error) {
		for i := 0; i < tokens; i++ {
			EmitToken(ctx, "chatty", "x")
		}
		return "", nil
	}
}

func BenchmarkEmitWithNoListener(b *testing.B) {
	ctx := context.Background()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		for j := 0; j < 100; j++ {
			EmitToken(ctx, "bench", "x")
		}
	}
}

func BenchmarkSpawnStreaming100TokensToADrainingReceiver(b *testing.B) {
	handler := chattyHandler(100)
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		events, results := Spawn(context.Background(), handler, "", 128)
		for range events {
		}
		<-results
	}
}

func BenchmarkRecord100Tokens(b *testing.B) {
	handler := chattyHandler(100)
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		events, results := Spawn(context.Background(), handler, "", 128)
		_ = Record(events)
		<-results
	}
}

func BenchmarkDynamicMap10Items(b *testing.B) {
	childrenFn := func(input string) []MapChild {
		children := make([]MapChild, 10)
		for i := range children {
			children[i] = MapChild{Key: "item", Handler: summarizeChild("item")}
		}
		return children
	}
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, err := RunDynamicMap(context.Background(), childrenFn, ""); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkEnsemble5Runs(b *testing.B) {
	handler := func(ctx context.Context, input string) (string, error) { return "x", nil }
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, err := RunEnsemble(context.Background(), handler, "", 5, MajorityVote); err != nil {
			b.Fatal(err)
		}
	}
}
