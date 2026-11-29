package main

import (
	"os"
	"testing"
)

func TestHealthcheck(t *testing.T) {
	previousArgs, previousExit := os.Args, exit
	t.Cleanup(func() { os.Args, exit = previousArgs, previousExit })
	os.Args = []string{"workspace-runtime", "--healthcheck"}
	exit = func(code int) {
		if code != 0 {
			t.Fatal(code)
		}
	}
	main()
}
