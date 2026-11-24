package systest

import (
	"math"
	"testing"

	"github.com/anishathalye/porcupine"
)

// Unit tests of the Porcupine model on hand-written histories, so we know
// it accepts what it should and rejects what it should.

func op(client int, call, ret int64, in linInput, out linOutput) porcupine.Operation {
	return porcupine.Operation{ClientId: client, Input: in, Call: call, Output: out, Return: ret}
}

func put(k, v string) linInput { return linInput{op: linPut, ns: "n", key: k, value: v} }
func get(k string) linInput    { return linInput{op: linGet, ns: "n", key: k} }
func cas(k string, exp uint64, v string) linInput {
	return linInput{op: linCAS, ns: "n", key: k, expected: exp, value: v}
}
func appendOp(k, v string) linInput { return linInput{op: linAppend, ns: "n", key: k, value: v} }
func scan(k string) linInput        { return linInput{op: linScan, ns: "n", key: k} }

func TestModel(t *testing.T) {
	never := int64(math.MaxInt64)
	cases := []struct {
		name string
		ok   bool
		h    []porcupine.Operation
	}{
		{"put then get", true, []porcupine.Operation{
			op(0, 0, 10, put("x", "a"), linOutput{version: 1}),
			op(1, 20, 30, get("x"), linOutput{found: true, value: "a", version: 1}),
		}},
		{"stale read after put returned", false, []porcupine.Operation{
			op(0, 0, 10, put("x", "a"), linOutput{version: 1}),
			op(1, 20, 30, get("x"), linOutput{found: false}),
		}},
		{"read concurrent with put sees either", true, []porcupine.Operation{
			op(0, 0, 10, put("x", "a"), linOutput{version: 1}),
			op(1, 0, 10, get("x"), linOutput{found: false}),
			op(2, 5, 15, get("x"), linOutput{found: true, value: "a", version: 1}),
		}},
		{"wrong version from put", false, []porcupine.Operation{
			op(0, 0, 10, put("x", "a"), linOutput{version: 2}),
		}},
		{"two CAS from version 0 both win", false, []porcupine.Operation{
			op(0, 0, 10, cas("t", 0, "w1"), linOutput{swapped: true, version: 1}),
			op(1, 0, 10, cas("t", 0, "w2"), linOutput{swapped: true, version: 1}),
		}},
		{"one CAS wins, the other sees version 1", true, []porcupine.Operation{
			op(0, 0, 10, cas("t", 0, "w1"), linOutput{swapped: true, version: 1}),
			op(1, 0, 10, cas("t", 0, "w2"), linOutput{swapped: false, version: 1}),
		}},
		{"unknown put may have happened", true, []porcupine.Operation{
			op(0, 0, never, put("x", "a"), linOutput{unknown: true}),
			op(1, 20, 30, get("x"), linOutput{found: true, value: "a", version: 1}),
		}},
		{"unknown put may not have happened", true, []porcupine.Operation{
			op(0, 0, never, put("x", "a"), linOutput{unknown: true}),
			op(1, 20, 30, get("x"), linOutput{found: false}),
		}},
		{"appends in order, scan sees them", true, []porcupine.Operation{
			op(0, 0, 10, appendOp("f", "a"), linOutput{version: 1}),
			op(0, 20, 30, appendOp("f", "b"), linOutput{version: 2}),
			op(1, 40, 50, scan("f"), linOutput{found: true, items: "a\x00b\x00", version: 2}),
		}},
		{"scan sees appends out of order", false, []porcupine.Operation{
			op(0, 0, 10, appendOp("f", "a"), linOutput{version: 1}),
			op(0, 20, 30, appendOp("f", "b"), linOutput{version: 2}),
			op(1, 40, 50, scan("f"), linOutput{found: true, items: "b\x00a\x00", version: 2}),
		}},
		{"get of a list is wrong type", true, []porcupine.Operation{
			op(0, 0, 10, appendOp("f", "a"), linOutput{version: 1}),
			op(1, 20, 30, get("f"), linOutput{wrongType: true}),
			op(1, 40, 50, put("f", "x"), linOutput{wrongType: true}),
		}},
		{"keys are independent", true, []porcupine.Operation{
			op(0, 0, 10, put("x", "a"), linOutput{version: 1}),
			op(1, 0, 10, put("y", "b"), linOutput{version: 1}),
			op(2, 20, 30, get("y"), linOutput{found: true, value: "b", version: 1}),
		}},
	}
	for _, tc := range cases {
		if got := porcupine.CheckOperations(KVModel, tc.h); got != tc.ok {
			t.Errorf("%s: linearizable = %v; want %v", tc.name, got, tc.ok)
		}
	}
}
