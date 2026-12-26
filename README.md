# hoarddb-wire: the hoardDB ring wire contract

The bytes every hoardDB ring request and reply is made of, as a Go package, and the shared test vectors every hoardDB driver is checked against. hoardDB is a distributed database where every document can carry its own queues, stacks, keyed stores and heaps.

You need this repository if you write or test a hoardDB driver. To use hoardDB from Go, use the driver [hoarddb-go](https://github.com/hoarddb/hoarddb-go) instead; it imports this package for you.

- Package `ringwire`, module `github.com/hoarddb/hoarddb-wire`. Needs Go 1.23 or later.
- Pre-release: the API can still change. `CHANGELOG.md` records every change.
- Licensed under Apache-2.0. See `LICENSE`.

## Install

```bash
go get github.com/hoarddb/hoarddb-wire
```

## Encode and decode a request

Save this as `main.go` in a module and run `go mod tidy && go run .`:

```go
package main

import (
	"encoding/hex"
	"fmt"
	"log"

	ringwire "github.com/hoarddb/hoarddb-wire"
)

func main() {
	payload, err := ringwire.EncodeRingList(ringwire.RingListRequest{Database: "app", Bucket: "User"})
	if err != nil {
		log.Fatal(err)
	}
	fmt.Printf("opcode 0x%X, payload %s\n", ringwire.OpRingList, hex.EncodeToString(payload))

	request, err := ringwire.DecodeRingList(payload)
	if err != nil {
		log.Fatal(err)
	}
	fmt.Println(request.Database, request.Bucket)
}
```

It prints:

```text
opcode 0xDA, payload 28000000026461746162617365000400000061707000026275636b65740005000000557365720000
app User
```

## What the package holds

Every ring frame has an opcode byte and a payload. The package has an `Encode` and a `Decode` function for each payload:

| Opcode | Frame | Functions |
|---|---|---|
| `OpRingList` (0xDA) | a page of a bucket | `EncodeRingList`, `DecodeRingList` |
| `OpRingCount` (0xDB) | count a bucket | `EncodeRingCount`, `DecodeRingCount` |
| `OpRingKeyed` (0xDC) | a read or write of one document or store | `EncodeRingKeyed`, `DecodeRingKeyed` |
| `OpRingAdmin` (0xDD) | databases, buckets, users, members | `EncodeRingAdmin`, `DecodeRingAdmin`; replies `EncodeRingAdminReply`, `DecodeRingAdminReply` |
| `OpRingTopology` (0xDE) | the cluster layout | the opcode only |
| `OpRingReply` (0xDF) | the answer to every request above | `EncodeRingReply`, `DecodeRingReply` |
| `OpRingBatch` (0xE0) | many writes, up to 255 | `EncodeRingBatch`, `DecodeRingBatch` |
| `OpRingGetMany` (0xE1) | many document reads, up to 255 | `EncodeRingGetMany`, `DecodeRingGetMany` |

- A refusal is a `RingError`: `EncodeRingError` and `DecodeRingError`.
- `Codes()` lists every refusal code. Each `Code` has a stable name, such as `NOT_FOUND`, which is the same in every driver, and the server's wording.
- The package imports no server code, so any driver can depend on it.

## The test vectors

`testdata/` holds the vectors. They are JSON, so a driver in any language can read them.

| Directory | Holds |
|---|---|
| `testdata/driver-vectors/` | `v1.json`: requests and the server's answers, recorded from a real server. Also the constants and limits a driver needs, the routing cases and the login exchange. |
| `testdata/bson-vectors/` | BSON values and their bytes |
| `testdata/trust-vectors/` | key fingerprints and what a driver must accept or refuse |
| `testdata/uri-vectors/` | connection strings and how each one parses |

A driver that is not written in Go reads three generated files in `testdata/driver-vectors/` instead of importing this package:

- `ring-constants.json`: the opcodes, codes and tables of this package.
- `ring-inputs.json`: every ring request of `v1.json` as data, with the payload bytes it must encode to.
- `vector-type.json`: spellings of the `vector` type word and vector values, each with what this package answers.

Check that all three match the package and `v1.json`:

```bash
go run ./cmd/ringconst -check testdata/driver-vectors
```

## ringvec: check an encoder against this codec

`ringvec` takes one request as JSON on stdin and writes the payload bytes as hex, so a driver's test can compare its own encoding with this package's:

```bash
echo '{"opcode": 218, "list": {"database": "app", "bucket": "User"}}' | go run ./cmd/ringvec encode
```

It prints `28000000026461746162617365000400000061707000026275636b65740005000000557365720000`, the same bytes as the example above. `ringvec decode-reply` and `ringvec decode-error` read a reply or a refusal as hex and print it as JSON.

## Testing

```bash
go test ./...
```

## Contributing

The vectors are generated from the server and are not edited here. If a vector looks wrong, open an issue that says what you read and what you saw.

## Licence

Apache-2.0. See `LICENSE`.
