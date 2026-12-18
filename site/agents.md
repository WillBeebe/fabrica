# Try Fabrica locally

Reserve CPU, memory and accelerators for a bounded time, check the budget and return the capacity when work ends.

- Source: https://github.com/WillBeebe/fabrica
- Website: https://fabrica.fyi/
- Collection: https://catena.fyi (Catena, infrastructure for verifiable multi-agent cooperation)
- [Cogitamus research](https://cogitamus.fyi/) explores how two teachers can help a frozen listener solve new problems. [Cogito](https://cogitamus.fyi/#cogito) is the individual model that chooses what to ask.

## Get Fabrica

Use Git and Go 1.26 or newer. Fabrica uses only the standard library and runs offline.

```sh
git clone https://github.com/WillBeebe/fabrica.git
cd fabrica
```

## Run the demo

Run the offline demo. It prints one `agent-report/v1` object on standard output.

```sh
go run ./cmd/fabrica demo
```

## Replay a trace

Replay the example inventory and request trace, with competing jobs and expiry reuse. Add `--strict` to exit 1 on any denial or conflict.

```sh
go run ./cmd/fabrica simulate \
  --inventory ./examples/inventory.json \
  --trace ./examples/trace.json
```

## Limits

Fabrica models scheduling decisions in process. It never launches a process, makes a network call or changes host resource controls. Investigate any command error before adapting the examples.
