package chirp

import (
	"context"
	"strconv"
	"sync/atomic"
)

// subBuffer is how many messages may wait on a subscription.
const subBuffer = 64

// Message is one delivery.
type Message struct {
	ID      string
	Topic   string // the concrete topic, even for pattern subscriptions
	Payload []byte
}

// Subscription receives the messages of one Subscribe call.
type Subscription struct {
	// C is closed on Unsubscribe or when the connection ends.
	C <-chan Message

	ch      chan Message
	id      string
	client  *Client
	dropped atomic.Uint64
}

// Dropped is the number of messages discarded because C was full.
func (s *Subscription) Dropped() uint64 { return s.dropped.Load() }

// Subscribe subscribes to a topic, or to a pattern such as "foo.*".
func (c *Client) Subscribe(ctx context.Context, target string) (*Subscription, error) {
	// Register first: a message may arrive before the reply to SUB.
	c.mu.Lock()
	if c.err != nil {
		defer c.mu.Unlock()
		return nil, c.err
	}
	ch := make(chan Message, subBuffer)
	c.nextSub++
	id := "s" + strconv.FormatUint(c.nextSub, 10)
	s := &Subscription{C: ch, ch: ch, id: id, client: c}
	c.subs[s.id] = s
	c.mu.Unlock()

	if err := c.expect(ctx, replyOK, "SUB", target, s.id); err != nil {
		if ctx.Err() != nil {
			_, _ = c.send("UNSUB", s.id) // the server may have accepted it
		}
		c.remove(s)
		return nil, err
	}
	return s, nil
}

// Unsubscribe stops delivery and closes C.
func (s *Subscription) Unsubscribe(ctx context.Context) error {
	err := s.client.expect(ctx, replyOK, "UNSUB", s.id)
	s.client.remove(s)
	return err
}

func (c *Client) remove(s *Subscription) {
	c.mu.Lock()
	defer c.mu.Unlock()

	if c.subs[s.id] == s {
		delete(c.subs, s.id)
		close(s.ch)
	}
}

// dispatch hands a push (MSG, sub id, topic, message id, payload) to its
// subscription. It never blocks, so a slow consumer can't stall replies.
func (c *Client) dispatch(args []string) {
	if len(args) != 5 || args[0] != "MSG" {
		return
	}

	c.mu.Lock()
	defer c.mu.Unlock()

	s, ok := c.subs[args[1]]
	if !ok {
		return
	}
	select {
	case s.ch <- Message{Topic: args[2], ID: args[3], Payload: []byte(args[4])}:
	default:
		s.dropped.Add(1)
	}
}
