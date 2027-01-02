package nsq

import (
	"fmt"
	"io"
	"net"
	"sort"
	"sync/atomic"
	"testing"
)

func TestChangeMaxInFlightDistributesRemainder(t *testing.T) {
	r, err := NewConsumer("topic", "channel", NewConfig())
	if err != nil {
		t.Fatal(err)
	}
	defer r.exit()

	var conns []*Conn
	for i := 0; i < 6; i++ {
		ln, err := net.ListenTCP("tcp", &net.TCPAddr{IP: net.ParseIP("127.0.0.1")})
		if err != nil {
			t.Fatal(err)
		}
		client, err := net.DialTCP("tcp", nil, ln.Addr().(*net.TCPAddr))
		if err != nil {
			ln.Close()
			t.Fatal(err)
		}
		server, err := ln.AcceptTCP()
		ln.Close()
		if err != nil {
			client.Close()
			t.Fatal(err)
		}
		defer client.Close()
		defer server.Close()
		go io.Copy(io.Discard, server)

		c := NewConn(fmt.Sprintf("127.0.0.1:%d", 4000+i), &r.config, &consumerConnDelegate{r})
		c.conn = client
		c.w = client
		r.connections[c.addr] = c
		conns = append(conns, c)
	}

	for _, limit := range []int{9, 10, 12, 7, 6, 13, 0, 8} {
		// Reset to a paused state before each case.
		r.ChangeMaxInFlight(0)
		r.ChangeMaxInFlight(limit)
		counts := make([]int, 0, len(conns))
		total := 0
		for _, c := range conns {
			counts = append(counts, int(c.RDY()))
			total += int(c.RDY())
		}
		sort.Ints(counts)
		if total != limit {
			t.Errorf("MaxInFlight=%d: total RDY=%d, per connection=%v", limit, total, counts)
		}
		if counts[len(counts)-1]-counts[0] > 1 {
			t.Errorf("MaxInFlight=%d: unbalanced RDY distribution %v", limit, counts)
		}
		if got := atomic.LoadInt64(&r.totalRdyCount); got != int64(total) {
			t.Errorf("MaxInFlight=%d: tracked total=%d, want %d", limit, got, total)
		}
	}

	// Increasing the limit without pausing should use the remainder as well.
	r.ChangeMaxInFlight(9)
	r.ChangeMaxInFlight(11)
	if got := atomic.LoadInt64(&r.totalRdyCount); got != 11 {
		t.Errorf("after increasing MaxInFlight to 11: total RDY=%d", got)
	}
}
