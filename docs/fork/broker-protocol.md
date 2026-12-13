# Broker protocol

`seamlock-broker` serves the coherence Directory to remote devices. No git, no repo.

## Wire format

Same envelope as the seamlock daemon, one JSON line per request and response:

```json
{"agent":"win","event":"Footprint","input":{...},"token":"..."}
{"stdout":"<json>","exit_code":0}
```

Auth: bearer token in `token`, checked against `SEAMLOCK_AUTH_TOKEN`.
Wrong token: `{"stdout":"{\"error\":\"unauthorized\"}","exit_code":1}`.

## Events

All input payloads are computed device-side. `notices` in every response is the
agent's undelivered mail (pull model).

| Event | Input | Effect |
|---|---|---|
| `SessionStart` | `{"task":"..."}` | register agent |
| `Read` | `{"symbols":["a.b"]}` | record reads |
| `Footprint` | `{"changes":[SymbolChange],"uses":{sym:[UseSite]}}` | replace write/use footprint |
| `Publish` | `{"symbol":"a.b"}` (omit = all) | publish pending contract |
| `Negotiate` | `{"symbol":"a.b","proposal":"..."}` | propose to owner |
| `Ack` | `{"symbol":"a.b"}` | acknowledge latest contract |
| `Stop` | `{}` | finish gate: `{"decision":"ok"/"block","gate":{...}}` |
| `Release` | `{}` | free the agent's leases |
| `Status` | `{}` | `{"agents":n,"symbols":n}` |

Unknown events are ignored but still deliver mail.

## State

Append-only JSONL of `Directory` snapshots. Last valid line wins on load;
logs over 1000 lines compact on startup. Outboxes are ephemeral.

## Types

Everything is a serde round-trip of `seamlock-core` types (`SymbolChange`,
`UseSite`, `Notice`, `Gate`). Extend core; never duplicate its types here.
