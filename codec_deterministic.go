package bmdb

import "errors"

var errNilEntry = errors.New("nil entry")

// DeterministicEncode returns the canonical on-disk encoding for an Entry.
// To remain compatible with the rest of the codebase we delegate to Entry.Encode().
func DeterministicEncode(e *Entry) ([]byte, error) {
	if e == nil {
		return nil, errNilEntry
	}
	return e.Encode(), nil
}
