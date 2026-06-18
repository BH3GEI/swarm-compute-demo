package wordcount

import (
	"regexp"
	"strings"
)

var wordPattern = regexp.MustCompile(`[a-zA-Z0-9]+`)

// Count returns deterministic lowercase token frequencies for the current demo workload.
func Count(lines []string) map[string]int {
	counts := make(map[string]int)
	for _, line := range lines {
		for _, word := range wordPattern.FindAllString(strings.ToLower(line), -1) {
			counts[word]++
		}
	}
	return counts
}

func Equal(left, right map[string]int) bool {
	if len(left) != len(right) {
		return false
	}
	for word, count := range left {
		if right[word] != count {
			return false
		}
	}
	return true
}
