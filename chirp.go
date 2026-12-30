// Package chirp is the Go client for the Chirp broker.
package chirp

import (
	"context"
	"errors"
	"fmt"
	"net"
	"sync"

	"github.com/dmsRosa6/Chirp/limits"
	"github.com/dmsRosa6/Chirp/wire"
)

// The simple replies the server sends on success.
const (
	replyOK       = "OK"
	replyHello    = "Hi"
	replyPong     = "PONG"
	replyLoggedIn = "Logged in"
)

// ErrClosed is returned after Close.
var ErrClosed = errors.New("chirp: client closed")

// Error is an error reply from the server, such as NOTOPIC or EXISTS.
type Error struct {
	Code    string
	Message string
}

func (e *Error) Error() string { return "chirp: " + e.Code + " " + e.Message }

// Client is one connection to the broker. It is safe for concurrent use.
type Client struct {
	conn       net.Conn
	readerDone chan struct{}

	writeMu sync.Mutex // keeps the pending order equal to the write order

	mu      sync.Mutex // guards the fields below
	err     error      // why the connection ended
	pending []chan wire.Reply
	subs    map[string]*Subscription
	nextSub uint64
}

// Dial connects and performs the CHIRP handshake.
func Dial(ctx context.Context, addr string) (*Client, error) {
	var d net.Dialer
	conn, err := d.DialContext(ctx, "tcp", addr)
	if err != nil {
		return nil, err
	}

	c := &Client{
		conn:       conn,
		readerDone: make(chan struct{}),
		subs:       make(map[string]*Subscription),
	}
	go c.readLoop()

	if err := c.expect(ctx, replyHello, "CHIRP", wire.ProtocolVersion); err != nil {
		c.Close()
		return nil, err
	}
	return c, nil
}

// Login authenticates the connection. The password is sent unencrypted.
func (c *Client) Login(ctx context.Context, user, password string) error {
	return c.expect(ctx, replyLoggedIn, "LOGIN", user, password)
}

// Ping checks that the server is answering.
func (c *Client) Ping(ctx context.Context) error {
	return c.expect(ctx, replyPong, "PING")
}

// Create creates a topic.
func (c *Client) Create(ctx context.Context, topic string) error {
	return c.expect(ctx, replyOK, "CREATE", topic)
}

// Exists reports whether a topic has been created.
func (c *Client) Exists(ctx context.Context, topic string) (bool, error) {
	r, err := c.do(ctx, "EXISTS", topic)
	if err != nil {
		return false, err
	}
	if r.Type != wire.IntegerReply {
		return false, unexpected("EXISTS", r)
	}
	return r.Int == 1, nil
}

// Publish sends payload to one topic.
func (c *Client) Publish(ctx context.Context, topic string, payload []byte) error {
	if len(payload) > limits.MaxPayload {
		return fmt.Errorf("chirp: payload is %d bytes, max %d", len(payload), limits.MaxPayload)
	}
	return c.expect(ctx, replyOK, "PUB", topic, string(payload))
}

// Close closes the connection and every subscription channel.
func (c *Client) Close() error {
	c.fail(ErrClosed)
	<-c.readerDone
	return nil
}

// Err returns why the connection ended, or nil while it is open.
func (c *Client) Err() error {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.err
}
