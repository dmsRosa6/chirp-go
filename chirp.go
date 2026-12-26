// Package chirp is the Go client for the Chirp broker.
package chirp

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"net"
	"strconv"
	"sync"
	"time"

	"github.com/dmsRosa6/Chirp/limits"
	"github.com/dmsRosa6/Chirp/wire"
)

const writeTimeout = 5 * time.Second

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

	if _, err := c.do(ctx, "CHIRP", wire.ProtocolVersion); err != nil {
		c.Close()
		return nil, err
	}
	return c, nil
}

// Login authenticates the connection. The password is sent unencrypted.
func (c *Client) Login(ctx context.Context, user, password string) error {
	_, err := c.do(ctx, "LOGIN", user, password)
	return err
}

func (c *Client) Ping(ctx context.Context) error {
	_, err := c.do(ctx, "PING")
	return err
}

// Create creates a topic.
func (c *Client) Create(ctx context.Context, topic string) error {
	_, err := c.do(ctx, "CREATE", topic)
	return err
}

func (c *Client) Exists(ctx context.Context, topic string) (bool, error) {
	r, err := c.do(ctx, "EXISTS", topic)
	if err != nil {
		return false, err
	}
	if r.Type != wire.IntegerReply {
		return false, fmt.Errorf("chirp: unexpected reply to EXISTS: %+v", r)
	}
	return r.Int == 1, nil
}

// Publish sends payload to one topic.
func (c *Client) Publish(ctx context.Context, topic string, payload []byte) error {
	if len(payload) > limits.MaxPayload {
		return fmt.Errorf("chirp: payload is %d bytes, max %d", len(payload), limits.MaxPayload)
	}
	_, err := c.do(ctx, "PUB", topic, string(payload))
	return err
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

// do sends one command and waits for its reply.
func (c *Client) do(ctx context.Context, args ...string) (wire.Reply, error) {
	if err := ctx.Err(); err != nil {
		return wire.Reply{}, err
	}
	ch, err := c.send(args...)
	if err != nil {
		return wire.Reply{}, err
	}

	select {
	case r, ok := <-ch:
		if !ok {
			return wire.Reply{}, c.Err()
		}
		if r.Type == wire.ErrorReply {
			return r, &Error{Code: string(r.Code), Message: r.Msg}
		}
		return r, nil
	case <-ctx.Done():
		// ch stays queued, so the late reply is still matched and discarded.
		return wire.Reply{}, ctx.Err()
	}
}

// send writes a command and returns the channel its reply will arrive on.
func (c *Client) send(args ...string) (<-chan wire.Reply, error) {
	c.writeMu.Lock()
	defer c.writeMu.Unlock()

	ch := make(chan wire.Reply, 1)

	c.mu.Lock()
	if c.err != nil {
		defer c.mu.Unlock()
		return nil, c.err
	}
	c.pending = append(c.pending, ch)
	c.mu.Unlock()

	c.conn.SetWriteDeadline(time.Now().Add(writeTimeout))
	if err := wire.WriteCommand(c.conn, args...); err != nil {
		c.fail(err) // a partial frame leaves the stream unusable
		return nil, err
	}
	return ch, nil
}

// readLoop is the only reader. Pushes go to their subscription; every other
// frame answers the oldest pending command.
func (c *Client) readLoop() {
	defer close(c.readerDone)

	r := bufio.NewReader(c.conn)
	for {
		reply, err := wire.ReadReply(r)
		if err != nil {
			c.fail(fmt.Errorf("chirp: connection lost: %w", err))
			return
		}
		if reply.Type == wire.PushMessage {
			c.dispatch(reply.Args)
			continue
		}

		c.mu.Lock()
		if len(c.pending) == 0 {
			c.mu.Unlock()
			c.fail(fmt.Errorf("chirp: unexpected reply: %+v", reply))
			return
		}
		ch := c.pending[0]
		c.pending = c.pending[1:]
		c.mu.Unlock()

		ch <- reply // buffered, never blocks
	}
}

// fail ends the connection. Only the first reason is kept.
func (c *Client) fail(reason error) {
	c.mu.Lock()
	defer c.mu.Unlock()

	if c.err != nil {
		return
	}
	c.err = reason
	c.conn.Close()

	for _, ch := range c.pending {
		close(ch)
	}
	c.pending = nil
	for _, s := range c.subs {
		close(s.ch)
	}
	c.subs = nil
}

func (c *Client) newSubID() string {
	c.nextSub++
	return "s" + strconv.FormatUint(c.nextSub, 10)
}
