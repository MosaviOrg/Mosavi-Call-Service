package repo

import (
	"errors"
	"fmt"
	"testing"

	"github.com/lib/pq"
)

// IsPermanentDataError is the dividing line between "accept with 200 and alert" and "503 so the provider redelivers"
// on the webhook path, and getting the direction wrong is bad either way: treating a temporary error as permanent -> events are lost; treating a permanent error as temporary
// -> endless redelivery. Both sides must be pinned.
func TestIsPermanentDataError(t *testing.T) {
	permanent := []pq.ErrorCode{
		"22001", // string_data_right_truncation
		"22P02", // invalid_text_representation
		"23503", // foreign_key_violation
		"23514", // check_violation
	}
	for _, code := range permanent {
		err := fmt.Errorf("wrapped: %w", &pq.Error{Code: code})
		if !IsPermanentDataError(err) {
			t.Errorf("%s should be judged a permanent error", code)
		}
	}

	transient := []error{
		&pq.Error{Code: "40001"},                   // serialization_failure: a retry will succeed
		&pq.Error{Code: "53300"},                   // too_many_connections
		&pq.Error{Code: "57014"},                   // query_canceled
		errors.New("dial tcp: connection refused"), // not a pq error
		nil,
	}
	for _, err := range transient {
		if IsPermanentDataError(err) {
			t.Errorf("%v should not be judged a permanent error", err)
		}
	}
}
