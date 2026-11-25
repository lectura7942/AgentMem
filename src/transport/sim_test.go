package transport

import (
	"errors"
	"sync/atomic"
	"testing"
	"time"
)

type EchoArgs struct{ Msg string }
type EchoReply struct{ Msg string }

type echo struct{ calls atomic.Int64 }

func (e *echo) Echo(args *EchoArgs, reply *EchoReply) error {
	e.calls.Add(1)
	reply.Msg = args.Msg
	return nil
}

func (e *echo) Fail(args *EchoArgs, reply *EchoReply) error {
	return errors.New("boom")
}

func setup() (*Network, *echo) {
	n := NewNetwork(1)
	n.SetTimeout(5 * time.Millisecond)
	h := &echo{}
	n.AddNode("srv", h)
	return n, h
}

func TestBasicCall(t *testing.T) {
	n, _ := setup()
	var r EchoReply
	if err := n.Endpoint("cli").Call("srv", "Echo", &EchoArgs{"hi"}, &r); err != nil || r.Msg != "hi" {
		t.Fatalf("got %q, %v", r.Msg, err)
	}
}

func TestHandlerError(t *testing.T) {
	n, _ := setup()
	var r EchoReply
	if err := n.Endpoint("cli").Call("srv", "Fail", &EchoArgs{}, &r); err == nil || err.Error() != "boom" {
		t.Fatalf("want handler error, got %v", err)
	}
}

func TestPartitionAndDisable(t *testing.T) {
	n, h := setup()
	ep := n.Endpoint("cli")
	var r EchoReply

	n.Partition([]string{"srv"})
	if err := ep.Call("srv", "Echo", &EchoArgs{"x"}, &r); !errors.Is(err, ErrUnreachable) {
		t.Fatalf("partitioned call: %v", err)
	}
	n.Partition([]string{"srv", "cli"}) // same side
	if err := ep.Call("srv", "Echo", &EchoArgs{"x"}, &r); err != nil {
		t.Fatalf("same-partition call: %v", err)
	}
	n.Heal()
	n.SetEnabled("srv", false)
	if err := ep.Call("srv", "Echo", &EchoArgs{"x"}, &r); !errors.Is(err, ErrUnreachable) {
		t.Fatalf("disabled call: %v", err)
	}
	if h.calls.Load() != 1 {
		t.Fatalf("handler ran %d times, want 1", h.calls.Load())
	}
}

func TestDropReplyStillRunsHandler(t *testing.T) {
	n, h := setup()
	n.SetFaults(Faults{DropReply: 1})
	var r EchoReply
	if err := n.Endpoint("cli").Call("srv", "Echo", &EchoArgs{"x"}, &r); !errors.Is(err, ErrUnreachable) {
		t.Fatalf("want lost reply, got %v", err)
	}
	if h.calls.Load() != 1 {
		t.Fatalf("handler ran %d times, want 1", h.calls.Load())
	}
}

func TestDropRequest(t *testing.T) {
	n, h := setup()
	n.SetFaults(Faults{DropRequest: 1})
	var r EchoReply
	if err := n.Endpoint("cli").Call("srv", "Echo", &EchoArgs{"x"}, &r); !errors.Is(err, ErrUnreachable) {
		t.Fatalf("want lost request, got %v", err)
	}
	if h.calls.Load() != 0 {
		t.Fatalf("handler ran %d times, want 0", h.calls.Load())
	}
}

func TestDuplicate(t *testing.T) {
	n, h := setup()
	n.SetFaults(Faults{Duplicate: 1})
	var r EchoReply
	if err := n.Endpoint("cli").Call("srv", "Echo", &EchoArgs{"x"}, &r); err != nil {
		t.Fatal(err)
	}
	deadline := time.Now().Add(time.Second)
	for h.calls.Load() < 2 && time.Now().Before(deadline) {
		time.Sleep(time.Millisecond)
	}
	if h.calls.Load() != 2 {
		t.Fatalf("handler ran %d times, want 2", h.calls.Load())
	}
}

func TestDelayReorders(t *testing.T) {
	n, _ := setup()
	n.SetFaults(Faults{MinDelay: 0, MaxDelay: 20 * time.Millisecond})
	ep := n.Endpoint("cli")
	done := make(chan int, 20)
	for i := 0; i < 20; i++ {
		go func(i int) {
			var r EchoReply
			ep.Call("srv", "Echo", &EchoArgs{"x"}, &r)
			done <- i
		}(i)
	}
	inOrder := true
	for i := 0; i < 20; i++ {
		if <-done != i {
			inOrder = false
		}
	}
	if inOrder {
		t.Fatal("20 concurrent delayed calls finished in send order; expected reordering")
	}
}

func TestCutSingleLink(t *testing.T) {
	n, _ := setup()
	n.AddNode("other", &echo{})
	var r EchoReply
	n.Cut("cli", "srv")
	if err := n.Endpoint("cli").Call("srv", "Echo", &EchoArgs{"x"}, &r); !errors.Is(err, ErrUnreachable) {
		t.Fatalf("cut link: %v", err)
	}
	if err := n.Endpoint("cli").Call("other", "Echo", &EchoArgs{"x"}, &r); err != nil {
		t.Fatalf("cli -> other should still work: %v", err)
	}
	if err := n.Endpoint("other").Call("srv", "Echo", &EchoArgs{"x"}, &r); err != nil {
		t.Fatalf("other -> srv should still work: %v", err)
	}
	n.Heal()
	if err := n.Endpoint("cli").Call("srv", "Echo", &EchoArgs{"x"}, &r); err != nil {
		t.Fatalf("after heal: %v", err)
	}
}
