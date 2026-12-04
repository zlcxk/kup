package main

import (
	"os"

	"k8s-upgrade/internal/cli"
)

var version = "0.1.0"

func main() {
	os.Exit(cli.Execute(version))
}
