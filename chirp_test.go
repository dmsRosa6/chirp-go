package chirp

import (
	"bufio"
	"context"
	"errors"
	"net"
	"testing"
	"time"

	"github.com/dmsRosa6/Chirp/chirperr"
	"github.com/dmsRosa6/Chirp/wire"
)

// fakeServer answers each command the way the broker should.
func fakeServer(t *testing.T) string {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { ln.Close() })

	go func() {
		conn, err := ln.Accept()
		if err != nil {
			return
		}
		defer conn.Close()
		r := bufio.NewReader(conn)
		sub := ""
		for {
			cmd, err := wire.ReadCommand(r)
			if err != nil {
				return
			}
			switch cmd[0] {
			case "CHIRP":
				wire.WriteSimple(conn, "Hi")
			case "SUB":
				sub = cmd[2]
				// A push ahead of the reply.
				wire.WritePushMessage(conn, sub, "foo", "1", "early")
				wire.WriteOK(conn)
			case "PUB":
				wire.WritePushMessage(conn, sub, cmd[1], "2", cmd[2])
				wire.WriteOK(conn)
			case "EXISTS":
				wire.WriteInteger(conn, 1)
			case "CREATE":
				wire.WriteError(conn, chirperr.ProtocolErrf(chirperr.CodeExists, "topic already exists"))
			case "PING":
				// never answers
			case "LOGIN":
				return // drop the connection
			default:
				wire.WriteOK(conn)
			}
		}
	}()
	return ln.Addr().String()
}

func TestClient(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	c, err := Dial(ctx, fakeServer(t))
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()

	sub, err := c.Subscribe(ctx, "foo")
	if err != nil {
		t.Fatal(err)
	}
	if m := <-sub.C; string(m.Payload) != "early" {
		t.Fatalf("got %+v", m)
	}
	if err := c.Publish(ctx, "foo", []byte("a\r\nb")); err != nil {
		t.Fatal(err)
	}
	if m := <-sub.C; string(m.Payload) != "a\r\nb" || m.Topic != "foo" {
		t.Fatalf("got %+v", m)
	}
	if ok, err := c.Exists(ctx, "foo"); err != nil || !ok {
		t.Fatal(ok, err)
	}
	var se *Error
	if err := c.Create(ctx, "foo"); !errors.As(err, &se) || se.Code != "EXISTS" {
		t.Fatalf("got %v", err)
	}
	if err := sub.Unsubscribe(ctx); err != nil {
		t.Fatal(err)
	}
	if _, open := <-sub.C; open {
		t.Fatal("channel still open")
	}

	short, stop := context.WithTimeout(ctx, 50*time.Millisecond)
	defer stop()
	if err := c.Ping(short); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("got %v", err)
	}
}

func TestLostConnection(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	c, err := Dial(ctx, fakeServer(t))
	if err != nil {
		t.Fatal(err)
	}
	sub, err := c.Subscribe(ctx, "foo")
	if err != nil {
		t.Fatal(err)
	}
	<-sub.C
	if err := c.Login(ctx, "u", "p"); err == nil {
		t.Fatal("expected an error")
	}
	if _, open := <-sub.C; open {
		t.Fatal("channel still open")
	}
	c.Close()
	c.Close()
}

func TestUnexpectedReply(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()

	// A server that greets with the wrong word.
	go func() {
		conn, err := ln.Accept()
		if err != nil {
			return
		}
		defer conn.Close()
		if _, err := wire.ReadCommand(bufio.NewReader(conn)); err == nil {
			wire.WriteSimple(conn, "Yo")
		}
	}()

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if _, err := Dial(ctx, ln.Addr().String()); err == nil {
		t.Fatal("expected the handshake to fail")
	}
}
