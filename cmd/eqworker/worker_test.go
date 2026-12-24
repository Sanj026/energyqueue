package main

import (
	"testing"
)

func TestInferencePayload(t *testing.T) {
	for _, tc := range []struct {
		raw     string
		want    int
		invalid bool
	}{
		{`{}`, 1, false}, {`{"batch_size":0}`, 0, false}, {`{"batch_size":"3"}`, 3, false},
		{`{"batch_size":-1}`, 0, true}, {`{"input_size":"bad"}`, 0, true},
		{`{"batch_size":9223372036854775807}`, 0, true}, {`null`, 0, true},
	} {
		got, err := batchSize([]byte(tc.raw))
		if got != tc.want || (err != nil) != tc.invalid {
			t.Errorf("batchSize(%s) = %d, %v", tc.raw, got, err)
		}
	}
}
