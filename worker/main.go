//go:build js && wasm

package main

import (
	"encoding/json"
	"syscall/js"

	"github.com/BH3GEI/swarm-compute-demo/internal/wordcount"
)

type wasmResult struct {
	WordCounts map[string]int `json:"wordCounts"`
	LineCount  int            `json:"lineCount"`
}

func main() {
	done := make(chan struct{})

	js.Global().Set("processChunk", js.FuncOf(func(this js.Value, args []js.Value) any {
		if len(args) == 0 {
			return js.ValueOf(`{"wordCounts":{},"lineCount":0}`)
		}

		linesValue := args[0]
		lines := make([]string, linesValue.Length())
		for i := range lines {
			lines[i] = linesValue.Index(i).String()
		}

		result, _ := json.Marshal(wasmResult{
			WordCounts: wordcount.Count(lines),
			LineCount:  len(lines),
		})

		return js.ValueOf(string(result))
	}))

	<-done
}
