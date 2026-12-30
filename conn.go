package chirp

import (
	"bufio"
	"context"
	"fmt"
	"time"

	"github.com/dmsRosa6/Chirp/wire"
)

const writeTimeout = 5 * time.Second

// expect sends a command whose reply must be exactly the simple string want.
func (c *Client) expect(ctx context.Context, want string, args ...string) error {
	r, err := c.do(ctx, args...)
	if err != nil {
		return err
	}
	if r.Type != wire.SimpleString || r.Value != want {
		return unexpected(args[0], r)
	}
	return nil
}

func unexpected(command string, r wire.Reply) error {
	return fmt.Errorf("chirp: unexpected reply to %s: %+v", command, r)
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
