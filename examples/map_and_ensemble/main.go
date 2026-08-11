// Two orchestration patterns Python's LangGraph has that a construction-time
// list of handlers can't express: mapping over a list whose size is only
// known at runtime, and running the same handler several times to vote on an
// answer.
package main

import (
	"context"
	"fmt"
	"sync/atomic"

	graphflowstream "github.com/thaicn1712/graphflow-stream-go"
)

func main() {
	ctx := context.Background()

	// however many docs a retrieval step found this run, not fixed ahead of time
	retrievedDocs := []string{"doc_1", "doc_2", "doc_3"}

	childrenFn := func(input string) []graphflowstream.MapChild {
		children := make([]graphflowstream.MapChild, len(retrievedDocs))
		for i, docID := range retrievedDocs {
			docID := docID
			children[i] = graphflowstream.MapChild{
				Key: docID,
				Handler: func(ctx context.Context, input string) (string, error) {
					return fmt.Sprintf("summary of %s", docID), nil
				},
			}
		}
		return children
	}

	summaries, err := graphflowstream.RunDynamicMap(ctx, childrenFn, "")
	if err != nil {
		panic(err)
	}
	for _, docID := range retrievedDocs {
		fmt.Printf("%s: %q\n", docID, summaries[docID])
	}

	// simulates an LLM call that gives a slightly different answer each draw
	answers := []string{"refund", "refund", "cancel"}
	var draw atomic.Int64
	classifyIntent := func(ctx context.Context, input string) (string, error) {
		i := draw.Add(1) - 1
		return answers[int(i)%len(answers)], nil
	}

	result, err := graphflowstream.RunEnsemble(ctx, classifyIntent, "", 3, graphflowstream.MajorityVote)
	if err != nil {
		panic(err)
	}
	fmt.Printf("majority vote over 3 draws: %q\n", result)
}
