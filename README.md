# chirp-go

The Go client for the [Chirp](https://github.com/dmsRosa6/Chirp) message broker.

> Chirp is in early development. The server's `repl` is still being updated, so not every
> method works against it yet. The client is tested against a fake server.

## Install

Needs Go 1.24 or newer.

```sh
go get github.com/dmsRosa6/chirp-go@main
```

## Usage

```go
package main

import (
	"context"
	"fmt"
	"log"
	"time"

	chirp "github.com/dmsRosa6/chirp-go"
)

func main() {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	c, err := chirp.Dial(ctx, "localhost:8080")
	if err != nil {
		log.Fatal(err)
	}
	defer c.Close()

	// If auth is on: c.Login(ctx, user, password)

	if err := c.Create(ctx, "foo.bar"); err != nil {
		log.Fatal(err)
	}
	sub, err := c.Subscribe(ctx, "foo.*")
	if err != nil {
		log.Fatal(err)
	}
	if err := c.Publish(ctx, "foo.bar", []byte("hi")); err != nil {
		log.Fatal(err)
	}

	select {
	case msg, ok := <-sub.C:
		if ok {
			fmt.Println(msg.Topic, string(msg.Payload))
		}
	case <-ctx.Done():
		log.Fatal(ctx.Err())
	}
}
```

## API

| Call | What it does |
| --- | --- |
| `Dial(ctx, addr)` | Connect and do the handshake |
| `Login(ctx, user, password)` | Authenticate (sent unencrypted) |
| `Ping(ctx)` | Check the connection |
| `Create(ctx, topic)` | Create a topic |
| `Exists(ctx, topic)` | Report whether a topic exists |
| `Publish(ctx, topic, payload)` | Publish to one topic, up to 1 MiB |
| `Subscribe(ctx, target)` | Subscribe to a topic or a pattern |
| `Subscription.Unsubscribe(ctx)` | Stop and close `C` |
| `Subscription.Dropped()` | Messages discarded because `C` was full |
| `Err()` / `Close()` | Why the connection ended / close it |

A `Client` is safe to use from several goroutines.

## Behavior

- **Patterns:** `foo.*` covers everything under `foo`, including topics created later, but not `foo` itself.
- **Delivery:** at most once. Each subscription buffers 64 messages and drops new ones when full.
- **Connection loss:** every `C` closes and `Err()` says why. There is no automatic reconnect.
- **Cancellation:** a cancelled context stops the waiting, but the server may still run the command.

## Errors

Error replies from the server are `*chirp.Error`, with a `Code` and a `Message`:

```go
var e *chirp.Error
if errors.As(err, &e) && e.Code == "EXISTS" {
	// the topic was already there
}
```

## Tests

```sh
go test -race ./...
```
