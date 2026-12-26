// Copyright 2026 Boeger IT Sh.p.k
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//	http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

// Command ringconst writes the three data files a driver in Python or Node.js reads instead of
// importing the Go wire module: ring-constants.json (the numbers and document tables of this module),
// ring-inputs.json (every ring request of v1.json as data) and vector-type.json (the vector field
// type's words and values with this module's verdict on each). It reads the shared corpus
// v1.json, which only next's generator writes, and this module's own source; it never writes v1.json.
//
//	go run ./cmd/ringconst -out testdata/driver-vectors
//	go run ./cmd/ringconst -check testdata/driver-vectors
//
// Both run from clients/wire. -vectors names the corpus when it is not <dir>/v1.json.
package main

import (
	"flag"
	"fmt"
	"io"
	"os"
	"path/filepath"
)

func main() {
	if err := run(os.Args[1:], os.Stdout, os.Stderr); err != nil {
		fmt.Fprintf(os.Stderr, "ringconst: %v\n", err)
		os.Exit(1)
	}
}

// run parses the flags and either writes both files or checks the committed ones.
func run(args []string, stdout, stderr io.Writer) error {
	flags := flag.NewFlagSet("ringconst", flag.ContinueOnError)
	flags.SetOutput(stderr)
	outDir := flags.String("out", "", "directory to write "+ringConstantsFileName+" and "+ringInputsFileName+" into (clients/testdata/driver-vectors)")
	checkDir := flags.String("check", "", "directory whose "+ringConstantsFileName+" and "+ringInputsFileName+" are compared with a fresh generation instead of written")
	vectorsPath := flags.String("vectors", "", "the shared corpus (default <dir>/v1.json)")
	wireDir := flags.String("wire", ".", "this module's directory, whose source the constants are read from")
	if err := flags.Parse(args); err != nil {
		return err
	}
	if (*outDir == "") == (*checkDir == "") {
		return fmt.Errorf("give exactly one of -out <dir> or -check <dir>; run from clients/wire, for example 'go run ./cmd/ringconst -out testdata/driver-vectors'")
	}
	dir := *outDir
	if dir == "" {
		dir = *checkDir
	}
	corpus := *vectorsPath
	if corpus == "" {
		corpus = filepath.Join(dir, "v1.json")
	}
	if *checkDir != "" {
		if err := checkRingConstants(*wireDir, filepath.Join(dir, ringConstantsFileName)); err != nil {
			return err
		}
		if err := checkRingInputs(corpus, filepath.Join(dir, ringInputsFileName)); err != nil {
			return err
		}
		if err := checkVectorType(filepath.Join(dir, vectorTypeFileName)); err != nil {
			return err
		}
		_, err := fmt.Fprintf(stdout, "%s, %s and %s match %s and %s\n", ringConstantsFileName, ringInputsFileName, vectorTypeFileName, *wireDir, corpus)
		return err
	}
	constants, err := writeRingConstants(*wireDir, dir)
	if err != nil {
		return err
	}
	inputs, err := writeRingInputs(corpus, dir)
	if err != nil {
		return err
	}
	vectorType, err := writeVectorType(dir)
	if err != nil {
		return err
	}
	_, err = fmt.Fprintf(stdout, "wrote %s, %s and %s\n", constants, inputs, vectorType)
	return err
}
