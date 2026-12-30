# Working on hoarddb-wire

The messages a hoardDB server and its drivers exchange, as a Go module: opcodes, codecs, error codes. The server and the Go driver both use it. **To write a program that uses hoardDB, use a driver, not this module.**

## Where things are

| Path | Holds |
|---|---|
| `opcodes.go`, `opcodec.go` | the messages and how they are written |
| `code.go` | the error codes |
| `cmd/ringvec/` | writes the test vectors every driver is checked against |
| `testdata/` | those vectors |

## Check your change

```bash
go vet ./...
go test ./...
```

## Rules

- Licence: Apache-2.0. Every source file starts with the header the others have. Never import code from the hoardDB server, which has another licence.
- A bug fix comes with a test that fails without it.
- Errors name the thing and say how to fix it. Pass the server's message through unchanged.
- One line per change a user can see goes in `CHANGELOG.md`, under Unreleased.
- A changed byte is a changed protocol: it needs a new vector, and every driver must follow.
- Keep dependencies to `hoarddb-bson`.

## Do not edit by hand

- `testdata/`. The tools in `cmd/` write it, and the drivers of every language share it. Never change a vector to make a test pass.

## Sending a change

This repository is a copy of a directory in hoardDB's own source tree. Open an issue or a pull request here; a maintainer applies it there and it comes back with the next copy.
