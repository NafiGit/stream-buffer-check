# stream-buffer-check

Tells you whether your SSE endpoint really streams, or whether something between the server and the client is holding the response back.

## The problem

An LLM streaming endpoint works perfectly on `localhost`. You deploy it behind nginx (or another reverse proxy, CDN or load balancer) and users see nothing for several seconds, then the whole answer appears at once. The code did not change. A proxy in the path is **buffering** the response: it collects the upstream output and only forwards it when its buffer fills or the response ends.

Typical causes are proxy response buffering (nginx `proxy_buffering on` is the default), compression applied to the event stream, or an intermediate hop that does not flush. Common mitigations are the `X-Accel-Buffering: no` response header, `proxy_buffering off` on the location, and disabling gzip for `text/event-stream`. Whether any of them worked in *your* deployment is easy to get wrong and hard to see by eye. This tool measures it.

## How it decides

`check` sends a GET, reads the body as bytes arrive, and records the time of each chunk. Then:

| Verdict | Rule |
|---|---|
| `STREAMING` | at least 3 chunks, the first arrives within the first half of the total time, and arrivals span at least half of the total time |
| `BUFFERED` | a single chunk, or the first chunk arrives in the last 20% of the total time |
| `INCONCLUSIVE` | response shorter than `--min-ms` (default 300), or a pattern in between (for example a proxy that flushes in large blocks) |

These thresholds are heuristics chosen for this tool, not a standard. Point it at an endpoint that produces output over at least a couple of seconds. A reply that finishes in 100 ms cannot be told apart from a buffered one, so it is reported as `INCONCLUSIVE`.

## Usage

Python 3.8+, standard library only.

```bash
# demo server with two endpoints and a web page
python3 stream_buffer_check.py serve --port 8765
# open http://127.0.0.1:8765/ and click Buffered, then Streaming

# check any URL
python3 stream_buffer_check.py check http://127.0.0.1:8765/stream
python3 stream_buffer_check.py check https://example.com/api/chat/stream \
    -H "Authorization: Bearer $TOKEN" --min-ms 500
```

Output:

```
first chunk: <ms until first body bytes>
total:       <ms until the connection closed>
chunks:      <number of reads that returned data>
verdict:     STREAMING | BUFFERED | INCONCLUSIVE
```

Run it once against the origin directly and once through the proxy. If the first says `STREAMING` and the second `BUFFERED`, the proxy is the cause.

`check` only issues GET requests. For endpoints that need POST, expose a GET test route or check a stream that replays fixed content.

## CI exit codes

| Code | Meaning |
|---|---|
| 0 | `STREAMING` |
| 2 | `BUFFERED` |
| 3 | `INCONCLUSIVE` (any non-zero code fails a plain shell check; lengthen the stream or lower `--min-ms`) |
| 1 | error (connection failure, non-200 status, bad URL, timeout) |

```bash
python3 stream_buffer_check.py check "$STAGING_URL/api/stream" || { echo "streaming broken"; exit 1; }
```

## Demo data

Everything the demo server sends is **demo data**, labelled as such:

- `/stream`: 40 placeholder tokens (`tok01 ` … `tok40 `), one every 50 ms, each flushed immediately. Sends `X-Accel-Buffering: no` and a `: heartbeat` SSE comment at the start and every 10 tokens.
- `/buffered`: the same tokens produced on the same schedule, but held and written in a single write at the end. This is a **simulation** of proxy buffering (it does not run a proxy), marked with an `X-Demo: simulated-proxy-buffering` header and an SSE comment.
- `/`: a dark page with **Buffered** and **Streaming** buttons that fetch each endpoint, show tokens as they arrive, and report first-token ms and total ms measured in your browser. The numbers come from your machine when you run it; none are recorded in this repo.

## Tests

```bash
python3 -m unittest -v
```

Starts the demo server on an ephemeral port and asserts that `check` returns `STREAMING` (exit 0) for `/stream` and `BUFFERED` (exit 2) for `/buffered`, plus verdict-logic unit tests and error exits. Takes about 8 seconds because the demo streams are real-time.

## Limits

- It cannot say *which* hop buffers, only that the path you measured does.
- Clients that decompress or reassemble data can change chunking; the tool asks for `Accept-Encoding: identity`.
- TLS-terminating middleboxes or HTTP/2 framing can coalesce small writes; use a stream that lasts a few seconds.

## Screenshots (demo data only)

Streaming endpoint: first token arrives early, total about 2 seconds.

![Streaming demo showing first token at 118 ms and total 2026 ms](docs/stream.png)

Buffered simulation: the same tokens arrive all at the end.

![Buffered demo showing first token at 2008 ms and total 2011 ms](docs/buffered.png)
