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

package ringwire

import (
	"bytes"
	"fmt"
	"math"
	"strings"
	"unicode"
	"unicode/utf8"

	"github.com/hoarddb/hoarddb-bson/bson"
)

const (
	// maxRingErrorMessage bounds the message text (build SPEC-GAP U65-8): a
	// message names a thing and a command, never a document.
	maxRingErrorMessage = 1 << 16
	// MaxRingErrorPayload is the message plus headroom for the code and the
	// largest detail (two 256-byte strings and a few integers).
	MaxRingErrorPayload = maxRingErrorMessage + 4096
	// ringErrorDepth is the nesting an error payload uses: the document and its detail.
	ringErrorDepth = 2
)

// WriteOutcome is what a server knows about the write a ring error answers: the word of the
// write_outcome member of an error frame.
//
// The word describes the frame it came on, one attempt, not the request. A retry whose first
// attempt applied can meet a hold and answer WriteNotApplied for that frame, so a caller that
// resends keeps the least certain word across all attempts of one request id (WriteUnknown over
// WriteApplied over WriteNotApplied).
type WriteOutcome string

// The three words of write_outcome on an error frame. applied_degraded never appears there: a
// degraded data write is answered as a success.
const (
	// WriteNotApplied says nothing was written and nothing changed, so any resend is safe.
	WriteNotApplied WriteOutcome = "not_applied"
	// WriteApplied says the write took its position: a resend under the same request id is
	// answered from the owner's dedupe entry, and a resend under a new id would apply it twice.
	WriteApplied WriteOutcome = "applied"
	// WriteUnknown says the server cannot tell whether the write took effect. A frame with no
	// write_outcome member (an older node, or an error that is not about a keyed write or a batch
	// operation) says the same and is never read as WriteNotApplied.
	WriteUnknown WriteOutcome = "unknown"
)

func writeOutcomeKnown(word string) bool {
	switch WriteOutcome(word) {
	case WriteNotApplied, WriteApplied, WriteUnknown:
		return true
	}
	return false
}

// RingError is the BSON payload of an OpError: {code: int32, message: string,
// detail?: document, write_outcome?: string}.
type RingError struct {
	// Code is the registered ring code.
	Code Code
	// Message is the same text on every surface; it names the fix.
	Message string
	// Detail is the structure a client acts on, one shape per code, or nil.
	Detail *Detail
	// WriteOutcome is what the server knows about the write the error answers, or empty when the
	// member is absent. A server writes it on UNAVAILABLE only, for a keyed write or an operation
	// of a batch; this codec accepts it on any registered code, after detail.
	WriteOutcome WriteOutcome
}

// The wire documents. Field order is queries Formats' order and is the canonical
// byte layout. The note names the members, not their types; the integer widths
// are build SPEC-GAP U65-7.
type (
	ringErrorDoc struct {
		Code    int32    `bson:"code"`
		Message string   `bson:"message"`
		Detail  bson.Raw `bson:"detail,omitempty"`
		// WriteOutcome is last, so a decoder that drops a member it does not know reads the rest unchanged.
		WriteOutcome string `bson:"write_outcome,omitempty"`
	}
	notOwnerDetailDoc struct {
		Owner     string `bson:"owner"`
		OwnerAddr string `bson:"owner_addr"`
		Epoch     int64  `bson:"epoch"`
		Slot      int32  `bson:"slot"`
	}
	staleEpochDetailDoc struct {
		Epoch     int64  `bson:"epoch"`
		Owner     string `bson:"owner"`
		OwnerAddr string `bson:"owner_addr"`
	}
	ownerDownDetailDoc struct {
		Owner        string `bson:"owner"`
		MissingSlots int32  `bson:"missing_slots"`
	}
	noQuorumDetailDoc struct {
		Voters   int32 `bson:"voters"`
		Answered int32 `bson:"answered"`
	}
	leaseLapsedDetailDoc struct {
		Node     string `bson:"node"`
		LapsedMs int64  `bson:"lapsed_ms"`
	}
	notFoundDetailDoc struct {
		Expired bool `bson:"expired"`
	}
	rfUnsupportedDetailDoc struct {
		Rf          int32 `bson:"rf"`
		Voters      int32 `bson:"voters"`
		DataMembers int32 `bson:"data_members"`
	}
)

// ringDetailMembers names, per code, the Detail members its shape uses; every
// other member must be zero so one detail has one encoding.
var ringDetailMembers = map[Code][]string{
	CodeNotOwner:      {"owner", "owner_addr", "epoch", "slot"},
	CodeStaleEpoch:    {"epoch", "owner", "owner_addr"},
	CodeOwnerDown:     {"owner", "missing_slots"},
	CodeNoQuorum:      {"voters", "answered"},
	CodeLeaseLapsed:   {"node", "lapsed_ms"},
	CodeRFUnsupported: {"rf", "voters", "data_members"},
	CodeNotFound:      {"expired"},
}

func ringDetailSet(detail Detail) map[string]bool {
	return map[string]bool{
		"owner": detail.Owner != "", "owner_addr": detail.OwnerAddr != "", "node": detail.Node != "",
		"epoch": detail.Epoch != 0, "slot": detail.Slot != 0, "voters": detail.Voters != 0,
		"answered": detail.Answered != 0, "rf": detail.Rf != 0, "data_members": detail.DataMembers != 0,
		"missing_slots": detail.MissingSlots != 0, "lapsed_ms": detail.LapsedMs != 0, "expired": detail.Expired,
	}
}

// CodeRegistered reports whether code is one the refusal table registers.
func CodeRegistered(code Code) bool {
	for _, known := range Codes() {
		if known == code {
			return true
		}
	}
	return false
}

func checkRingDetailInt(name string, n int) error {
	if n < 0 || n > math.MaxInt32 {
		return Refusal("detail %s is %d and must be 0 to %d", name, n, math.MaxInt32)
	}
	return nil
}

func checkRingDetailText(name, text string, required bool) error {
	if required && text == "" {
		return Refusal("detail %s is empty; name the node", name)
	}
	if len(text) > MaxNodeText {
		return Refusal("detail %s is %d bytes and at most %d are taken", name, len(text), MaxNodeText)
	}
	return nil
}

func checkRingDetail(code Code, detail Detail) error {
	members, ok := ringDetailMembers[code]
	if !ok {
		return Refusal("%s has no detail shape; send the message alone", code)
	}
	used := make(map[string]bool, len(members))
	for _, name := range members {
		used[name] = true
	}
	for name, set := range ringDetailSet(detail) {
		if set && !used[name] {
			return Refusal("%s carries %s in its detail and its shape is %v", code, name, members)
		}
	}
	if code == CodeNotFound && !detail.Expired {
		return Refusal("a NOT_FOUND carries the detail {expired: true} or none: {expired: false} would be a second spelling of a plain miss. Send the message alone")
	}
	if detail.Epoch > math.MaxInt64 {
		return Refusal("detail epoch %d is above the BSON int64 range", detail.Epoch)
	}
	if detail.Slot >= Slots {
		return Refusal("detail slot %d is past the last slot, %d", detail.Slot, Slots-1)
	}
	return FirstError(
		checkRingDetailInt("voters", detail.Voters), checkRingDetailInt("answered", detail.Answered),
		checkRingDetailInt("rf", detail.Rf), checkRingDetailInt("data_members", detail.DataMembers),
		checkRingDetailInt("missing_slots", detail.MissingSlots), checkRingDetailInt("lapsed_ms", detail.LapsedMs),
		checkRingDetailText("owner", detail.Owner, code == CodeNotOwner || code == CodeStaleEpoch || code == CodeOwnerDown),
		checkRingDetailText("owner_addr", detail.OwnerAddr, false),
		checkRingDetailText("node", detail.Node, code == CodeLeaseLapsed),
	)
}

func checkRingError(refusal RingError) error {
	if !CodeRegistered(refusal.Code) {
		return Refusal("error code 0x%02x is not a registered ring code. Send one of the registered codes, which Codes lists", uint16(refusal.Code))
	}
	if refusal.Message == "" {
		return Refusal("an error needs a message that names the thing and the fix")
	}
	if len(refusal.Message) > maxRingErrorMessage {
		return Refusal("the error message is %d bytes and at most %d are taken", len(refusal.Message), maxRingErrorMessage)
	}
	if refusal.WriteOutcome != "" && !writeOutcomeKnown(string(refusal.WriteOutcome)) {
		return writeOutcomeRefusal(string(refusal.WriteOutcome))
	}
	if refusal.Detail != nil {
		return checkRingDetail(refusal.Code, *refusal.Detail)
	}
	return nil
}

func writeOutcomeRefusal(word string) error {
	return Refusal("write_outcome %q is not one of %s, %s or %s", word, WriteNotApplied, WriteApplied, WriteUnknown)
}

// checkRingWriteOutcomeMember refuses a write_outcome member that is not a non-empty string naming
// one of the three words, or that is not the last member. It reads the raw members because an empty
// string and an absent member are the same value once decoded, and the refusal must name the member
// either way.
func checkRingWriteOutcomeMember(raw []byte) error {
	elements, err := bson.Raw(raw).Elements()
	if err != nil {
		return Refusal("an error payload is not a valid BSON document: %v", err)
	}
	for index, element := range elements {
		if element.Key() != "write_outcome" {
			continue
		}
		word, isString := element.Value().StringValueOK()
		switch {
		case !isString:
			return Refusal("write_outcome is not a string; it is one of %s, %s or %s", WriteNotApplied, WriteApplied, WriteUnknown)
		case !writeOutcomeKnown(word):
			return writeOutcomeRefusal(word)
		case index != len(elements)-1:
			return Refusal("write_outcome must be the last member of an error payload, after detail")
		}
	}
	return nil
}

// ringDetailDocOf returns the wire document of detail for code; the caller has
// checked the code has a shape.
func ringDetailDocOf(code Code, detail Detail) any {
	switch code {
	case CodeNotOwner:
		return notOwnerDetailDoc{Owner: detail.Owner, OwnerAddr: detail.OwnerAddr, Epoch: int64(detail.Epoch), Slot: int32(detail.Slot)}
	case CodeStaleEpoch:
		return staleEpochDetailDoc{Epoch: int64(detail.Epoch), Owner: detail.Owner, OwnerAddr: detail.OwnerAddr}
	case CodeOwnerDown:
		return ownerDownDetailDoc{Owner: detail.Owner, MissingSlots: int32(detail.MissingSlots)}
	case CodeNoQuorum:
		return noQuorumDetailDoc{Voters: int32(detail.Voters), Answered: int32(detail.Answered)}
	case CodeLeaseLapsed:
		return leaseLapsedDetailDoc{Node: detail.Node, LapsedMs: int64(detail.LapsedMs)}
	case CodeNotFound:
		return notFoundDetailDoc{Expired: detail.Expired}
	default:
		return rfUnsupportedDetailDoc{Rf: int32(detail.Rf), Voters: int32(detail.Voters), DataMembers: int32(detail.DataMembers)}
	}
}

func ringErrorDocOf(refusal RingError) (ringErrorDoc, error) {
	doc := ringErrorDoc{Code: int32(refusal.Code), Message: refusal.Message, WriteOutcome: string(refusal.WriteOutcome)}
	if refusal.Detail == nil {
		return doc, nil
	}
	raw, err := bson.Marshal(ringDetailDocOf(refusal.Code, *refusal.Detail))
	if err != nil {
		return ringErrorDoc{}, fmt.Errorf("encoding the detail of %s: %w", refusal.Code, err)
	}
	doc.Detail = raw
	return doc, nil
}

// EncodeRingError returns the OpError payload for refusal. It refuses what
// DecodeRingError would not accept, with INVALID_ARGUMENT.
func EncodeRingError(refusal RingError) ([]byte, error) {
	if err := checkRingError(refusal); err != nil {
		return nil, err
	}
	doc, err := ringErrorDocOf(refusal)
	if err != nil {
		return nil, err
	}
	raw, err := bson.Marshal(doc)
	if err != nil {
		return nil, fmt.Errorf("encoding an error payload: %w", err)
	}
	return raw, nil
}

// decodeRingDetail unpacks the detail document of code into the Detail members of its shape.
func decodeRingDetail(code Code, raw []byte) (Detail, error) {
	unpack := func(into any) error {
		if err := bson.Unmarshal(raw, into); err != nil {
			return Refusal("the detail of %s is not a BSON document of its shape: %v", code, err)
		}
		return nil
	}
	switch code {
	case CodeNotOwner:
		var doc notOwnerDetailDoc
		err := unpack(&doc)
		return Detail{Owner: doc.Owner, OwnerAddr: doc.OwnerAddr, Epoch: uint64(max(doc.Epoch, 0)), Slot: uint64(max(doc.Slot, 0))}, err
	case CodeStaleEpoch:
		var doc staleEpochDetailDoc
		err := unpack(&doc)
		return Detail{Epoch: uint64(max(doc.Epoch, 0)), Owner: doc.Owner, OwnerAddr: doc.OwnerAddr}, err
	case CodeOwnerDown:
		var doc ownerDownDetailDoc
		err := unpack(&doc)
		return Detail{Owner: doc.Owner, MissingSlots: int(doc.MissingSlots)}, err
	case CodeNoQuorum:
		var doc noQuorumDetailDoc
		err := unpack(&doc)
		return Detail{Voters: int(doc.Voters), Answered: int(doc.Answered)}, err
	case CodeLeaseLapsed:
		var doc leaseLapsedDetailDoc
		err := unpack(&doc)
		return Detail{Node: doc.Node, LapsedMs: int(min(doc.LapsedMs, math.MaxInt32))}, err
	case CodeNotFound:
		var doc notFoundDetailDoc
		err := unpack(&doc)
		return Detail{Expired: doc.Expired}, err
	case CodeRFUnsupported:
		var doc rfUnsupportedDetailDoc
		err := unpack(&doc)
		return Detail{Rf: int(doc.Rf), Voters: int(doc.Voters), DataMembers: int(doc.DataMembers)}, err
	}
	return Detail{}, Refusal("%s has no detail shape, yet the payload carries one", code)
}

// DecodeRingError reads an OpError payload written by EncodeRingError. It never
// panics: the payload is validated (size, depth) before it is unpacked, and accepted only
// if it re-encodes to the same bytes. A code this wire does not register (a newer server's, or
// one this version lost) is not a refusal of the frame: it decodes with its number and the
// server's own message, and its detail, which has no shape here, is left out.
func DecodeRingError(raw []byte) (RingError, error) {
	if _, err := bson.Validate(raw, bson.Limits{Depth: ringErrorDepth, Size: MaxRingErrorPayload}); err != nil {
		return RingError{}, Refusal("an error payload is not a valid BSON document: %v", err)
	}
	if err := checkRingWriteOutcomeMember(raw); err != nil {
		return RingError{}, err
	}
	return lenientDecode(raw, ringErrorMembers, "an error payload", decodeRingErrorStrict)
}

// ringErrorMembers is every member name of a ring error document.
var ringErrorMembers = memberNamesOf(ringErrorDoc{})

// decodeRingErrorStrict is DecodeRingError's strict path.
func decodeRingErrorStrict(raw []byte) (RingError, error) {
	if _, err := bson.Validate(raw, bson.Limits{Depth: ringErrorDepth, Size: MaxRingErrorPayload}); err != nil {
		return RingError{}, Refusal("an error payload is not a valid BSON document: %v", err)
	}
	var doc ringErrorDoc
	if err := bson.Unmarshal(raw, &doc); err != nil {
		return RingError{}, Refusal("an error payload is not a valid BSON document of its kind: %v", err)
	}
	if doc.Code < 0 || doc.Code > math.MaxUint16 {
		return RingError{}, Refusal("error code %d is outside 0 to 65535", doc.Code)
	}
	refusal := RingError{Code: Code(doc.Code), Message: doc.Message, WriteOutcome: WriteOutcome(doc.WriteOutcome)}
	if !CodeRegistered(refusal.Code) {
		return decodeUnregisteredRingError(raw, doc)
	}
	if len(doc.Detail) != 0 {
		detail, err := decodeRingDetail(refusal.Code, doc.Detail)
		if err != nil {
			return RingError{}, err
		}
		refusal.Detail = &detail
	}
	if err := checkRingError(refusal); err != nil {
		return RingError{}, err
	}
	again, err := EncodeRingError(refusal)
	if err != nil {
		return RingError{}, err
	}
	if !bytes.Equal(again, raw) {
		return RingError{}, Refusal("an error payload does not have the canonical layout (code, message, then the detail of the code's shape, then write_outcome, in order, none duplicated or extra, the stated types)")
	}
	return withDisplayMessage(refusal), nil
}

// decodeUnregisteredRingError reads an error payload whose code the registry does not list: the message must
// still be non-empty and within its bound, and the document must still have the canonical layout (code,
// message, then an optional detail document, in that order and those types). The detail is not read, because
// no shape is known for it.
func decodeUnregisteredRingError(raw []byte, doc ringErrorDoc) (RingError, error) {
	if doc.Message == "" {
		return RingError{}, Refusal("an error needs a message that names the thing and the fix")
	}
	if len(doc.Message) > maxRingErrorMessage {
		return RingError{}, Refusal("the error message is %d bytes and at most %d are taken", len(doc.Message), maxRingErrorMessage)
	}
	again, err := bson.Marshal(doc)
	if err != nil {
		return RingError{}, fmt.Errorf("encoding an error payload: %w", err)
	}
	if !bytes.Equal(again, raw) {
		return RingError{}, Refusal("an error payload does not have the canonical layout (code, message, then the detail of the code's shape, then write_outcome, in order, none duplicated or extra, the stated types)")
	}
	return withDisplayMessage(RingError{Code: Code(doc.Code), Message: doc.Message, WriteOutcome: WriteOutcome(doc.WriteOutcome)}), nil
}

// withDisplayMessage makes refusal's message safe to print without refusing the frame: the server builds a message
// from names and joined errors and never checks its bytes, and the code and detail must reach the caller whatever
// the text holds. What is escaped, and how:
//   - control characters (C0, DEL and C1) other than newline and tab: \xNN, so no escape sequence reaches a terminal;
//   - every byte that is not valid UTF-8: \xNN;
//   - format characters (Unicode category Cf: the bidirectional controls such as U+202E, zero-width characters such
//     as U+200B, the byte order mark U+FEFF, the soft hyphen) and the line and paragraph separators U+2028 and
//     U+2029: \uNNNN (\UNNNNNNNN above U+FFFF), because they reorder, hide or break what is printed.
//
// A newline and a tab stay as they are, so a message of several lines stays readable.
func withDisplayMessage(refusal RingError) RingError {
	refusal.Message = displayText(refusal.Message)
	return refusal
}

// unsafeToPrint reports whether r is escaped by displayText (newline and tab are not).
func unsafeToPrint(r rune) bool {
	if r == '\n' || r == '\t' {
		return false
	}
	return unicode.IsControl(r) || unicode.Is(unicode.Cf, r) || r == '\u2028' || r == '\u2029'
}

func displayText(text string) string {
	if utf8.ValidString(text) && strings.IndexFunc(text, unsafeToPrint) < 0 {
		return text
	}
	var out strings.Builder
	for at := 0; at < len(text); {
		r, width := utf8.DecodeRuneInString(text[at:])
		switch {
		case r == utf8.RuneError && width == 1:
			fmt.Fprintf(&out, "\\x%02x", text[at])
		case !unsafeToPrint(r):
			out.WriteRune(r)
		case unicode.IsControl(r):
			fmt.Fprintf(&out, "\\x%02x", r)
		case r > 0xFFFF:
			fmt.Fprintf(&out, "\\U%08x", r)
		default:
			fmt.Fprintf(&out, "\\u%04x", r)
		}
		at += width
	}
	return out.String()
}
