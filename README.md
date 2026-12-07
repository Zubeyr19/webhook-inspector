# Webhook Inspector

A small, self-hostable tool to catch and inspect incoming webhooks in real time.

Create an inbox, point any webhook at its unique URL, and watch requests arrive
live in the browser. Inspect the method, headers, query string and body of every
captured request, then replay or forward any of them to a target URL of your
choice.

Built with Rust, [axum](https://github.com/tokio-rs/axum) and tokio. The web UI
is a single embedded page served straight from the binary, so there is no
separate frontend build step.

## Features

- **Inboxes** - create an inbox and get a unique capture URL (`/hook/{token}`).
- **Capture anything** - any HTTP method sent to the hook URL is captured with
  its method, path, query string, headers, body and timestamp.
- **Live stream** - new requests are pushed to the browser over a WebSocket and
  appear instantly, no refresh needed.
- **Ring buffer** - each inbox keeps the most recent N requests in memory (100
  by default) and evicts the oldest, so it runs indefinitely without growing.
- **Replay / forward** - re-send any captured request to a target URL from the
  server and see the response.

## Run locally

Rust (stable) is the only requirement.

```sh
cargo run
```

The server starts on <http://localhost:8080>. Open it in a browser.

Configuration via environment variables:

| Variable         | Default | Description                              |
| ---------------- | ------- | ---------------------------------------- |
| `PORT`           | `8080`  | Port to listen on.                       |
| `INBOX_CAPACITY` | `100`   | Max requests retained per inbox.         |

## How to use it

1. Open the UI and click **New inbox**. A unique hook URL is shown, for example
   `http://localhost:8080/hook/3f9a...`.
2. Point a webhook (or just curl) at that URL:

   ```sh
   curl -X POST http://localhost:8080/hook/<token> \
     -H 'content-type: application/json' \
     -d '{"event":"ping","ok":true}'
   ```

3. The request appears instantly in the UI. Click it to inspect the headers and
   body.
4. To forward it somewhere, paste a target URL into the **Replay / forward**
   box and click **Replay**. The server re-sends the captured request and shows
   the target's response.

## API

| Method | Path                                           | Description                         |
| ------ | ---------------------------------------------- | ----------------------------------- |
| `POST` | `/api/inboxes`                                 | Create an inbox, returns a token.   |
| `GET`  | `/api/inboxes`                                 | List all inboxes.                   |
| `GET`  | `/api/inboxes/{token}/requests`                | List captured requests, newest first. |
| `GET`  | `/api/inboxes/{token}/requests/{id}`           | Get a single captured request.      |
| `POST` | `/api/inboxes/{token}/requests/{id}/replay`    | Replay a request to `{ "target_url": "..." }`. |
| `GET`  | `/api/inboxes/{token}/ws`                      | WebSocket stream of new captures.   |
| `ANY`  | `/hook/{token}`                                | Capture endpoint for webhooks.      |

## Self-host with Docker

A single multi-stage `Dockerfile` builds the binary and runs it on a slim image.

```sh
docker build -t webhook-inspector .
docker run -p 8080:8080 webhook-inspector
```

Then open <http://localhost:8080>. Override settings with `-e`:

```sh
docker run -p 9000:9000 -e PORT=9000 -e INBOX_CAPACITY=500 webhook-inspector
```

## Tests

```sh
cargo test
```

Covers inbox creation, request capture with ring-buffer eviction, and the
replay logic (which spins up a local HTTP server as the replay target).

## License

MIT
