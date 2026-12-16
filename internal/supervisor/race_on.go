//go:build race

package supervisor

// raceBuild says the race detector is on (go test -race): its runtime
// reserves more address space than the version sandbox gives a binary.
const raceBuild = true
