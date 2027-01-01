# percounter

A persistent, distributed [G-Counter (grow-only counter)](<https://en.wikipedia.org/wiki/Conflict-free_replicated_data_type#G-Counter_(Grow-only_Counter)>) CRDT in Go.

Each replica owns one slot (`Peers[identity]`) and only ever increments it. Merging is per-peer `max`, so replicas converge to the same total without coordination — even after partitions, restarts, or out-of-order delivery.

## Install

```bash
go get github.com/d-led/percounter
```

Requires Go 1.26+. The ZeroMQ variants need `libzmq` (via `zmq4`).

## Which counter?

| Type                 | Concurrency      | Persistence                | Distribution |
| -------------------- | ---------------- | -------------------------- | ------------ |
| `GCounter`           | single goroutine | —                          | —            |
| `AsyncGCounter`      | actor (`phony`)  | —                          | —            |
| `PersistentGCounter` | actor            | one JSON file              | —            |
| `ZmqSingleGcounter`  | actor            | one JSON file              | ZeroMQ mesh  |
| `ZmqMultiGcounter`   | actor            | one file per named counter | ZeroMQ mesh  |

All five merge identically. Start simple; reach for the ZMQ types when replicas live in different processes.

## Example

```go
package main

import (
	"fmt"

	"github.com/d-led/percounter"
)

func main() {
	c := percounter.NewGCounter("me")
	c.Increment()
	c.Increment()
	fmt.Println(c.Value()) // 2

	other := percounter.NewGCounter("peer")
	other.Increment()
	c.MergeWith(other)
	fmt.Println(c.Value()) // 3

	async := percounter.NewAsyncGCounter("me")
	async.Increment()
	fmt.Println(async.Value()) // 1

	p := percounter.NewPersistentGCounter("me", "/tmp/readme-mine.gcounter")
	p.Increment()
	p.PersistSync()
	fmt.Println(p.Value()) // 1

	multi := percounter.NewZmqMultiGcounter("me", "/tmp/readme-counterdir", "tcp://:5005")
	if err := multi.Start(); err != nil {
		panic(err)
	}
	defer multi.Stop()
	multi.Increment("visits")
	fmt.Println(multi.Value("visits")) // 1
	multi.PersistSync()
}
```

Networked counters are eventually consistent: after `Increment` on one replica, peers converge to the same `Value` once they connect (call `UpdatePeers` with their `tcp://` addresses). See the tests: [synchronous](gcounter_test.go), [async](async_gcounter_test.go), [persistent](persistent_gcounter_test.go), [single over ZeroMQ](zmq_single_gcounter_test.go), [many named over ZeroMQ](zmq_multi_gcounter_test.go).

## State on disk

```json
{
  "name": "visits",
  "peers": { "me": 1 }
}
```

`Value()` is the sum of `peers`. A missing or unreadable file starts at `0`; the counter name defaults to the filename without extension.

## Interfaces

- `QueryableCounter` — `Increment()` + `Value() int64`
- `GCounterStateSource` — `GetState() GCounterState`
- `GCounterStateSink` — `SetState(GCounterState)`
- `CounterObserver` — `OnNewCount(CountEvent)` whenever the value changes
- `ClusterObserver` — `AfterMessageSent` / `AfterMessageReceived`
- `Persistent` — `PersistSync()`

`PersistSync()` blocks until the file is written. Increments persist asynchronously; on `SIGINT`/`SIGTERM`/`SIGHUP`/`SIGQUIT`, call `GlobalEmergencyPersistence().PersistAndExitOnSignal()` to flush registered counters and exit — see [`cmd/signals_demo`](cmd/signals_demo/main.go).

## Ontology (MCP)

This repo carries an [`ontology/`](ontology/) model (classes: `CounterImpl`, `State`, observers; properties: `writes_to`, `persists_as`, `belongs_to`, `depends_on`). Serve it to agents over MCP:

```json
{
  "servers": {
    "ontology-percounter": {
      "type": "stdio",
      "command": "onto",
      "args": ["mcp", "--dir", "ontology"]
    }
  }
}
```

Already committed as [`.vscode/mcp.json`](.vscode/mcp.json). From the shell: `onto --dir ontology overview`, `onto --dir ontology describe ZmqMultiGcounter`, `onto --dir ontology validate`.

Initially created for [mermaidlive](https://github.com/d-led/mermaidlive), which depends on this repo and on [zmqcluster](https://github.com/d-led/zmqcluster).

## Test

```bash
go test ./...
```

Requires `libzmq` for the ZMQ tests.
