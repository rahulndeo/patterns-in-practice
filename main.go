// Command patterns-in-practice: Design patterns in Java, Python and Go, with the trade-offs measured
package main

import (
	"fmt"
	"os"
)

func main() {
	fmt.Println(greeting(os.Getenv("USER")))
}

func greeting(name string) string {
	if name == "" {
		name = "world"
	}
	return "hello, " + name
}
