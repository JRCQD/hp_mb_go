package broker

import (
	"net"
	"testing"

	"hp_go/subscriber"
)

func newTestSubscriber(capacity int, conn net.Conn) *subscriber.Subscriber {
	return subscriber.NewSubscriber(capacity, conn)
}

type testSubscriberConnection struct {
	name string
	conn net.Conn
}

func testSubscriberConnections(t testing.TB) []testSubscriberConnection {
	client, server := net.Pipe()
	t.Cleanup(func() {
		_ = client.Close()
		_ = server.Close()
	})

	return []testSubscriberConnection{
		{name: "nil connection", conn: nil},
		{name: "dummy connection", conn: client},
	}
}
