package cli

import "fmt"

// printExecutionRecommendations prints operator actions derived from the
// read-only preflight observations. Recommendations never change check status
// or bypass a blocking result.
func printExecutionRecommendations(recommendations []string) {
	if len(recommendations) == 0 {
		return
	}
	fmt.Println("\nExecution recommendations:")
	for i, recommendation := range recommendations {
		fmt.Printf("  %d. %s\n", i+1, recommendation)
	}
}
