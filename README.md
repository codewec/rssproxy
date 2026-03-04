# rssproxy

Small RSS/Atom proxy and feed aggregator written in Go.

It periodically fetches configured feeds and exposes:

- `/feed/{name}.xml` - single source feed
- `/all.xml` - merged feed from all sources
- `/healthz` - basic health endpoint

## Run locally

```bash
go run . config.json
```

Default listen address is `:8080`.

## Run with Docker

Build image:

```bash
docker build -t rssproxy:local .
```

Run container with local config:

```bash
docker run --rm \
  -p 8080:8080 \
  -v "$(pwd)/config.json:/app/config.json:ro" \
  rssproxy:local
```

## Run with Docker Compose

Use included [compose.yaml](compose.yaml):

```bash
docker compose up -d --build
```

Stop:

```bash
docker compose down
```

## Example config

```json
{
  "listen_addr": ":8080",
  "base_url": "https://feeds.example.com",
  "default_interval_seconds": 600,
  "default_user_agent": "Mozilla/5.0 (X11; Linux x86_64) miniagg/1.0",
  "timeout_seconds": 15,
  "max_body_bytes": 2097152,
  "max_items_per_feed": 50,
  "feeds": [
    {
      "name": "github",
      "url": "https://github.com/golang/go/releases.atom",
      "interval_seconds": 900
    }
  ]
}
```

## Notes

- `interval_seconds` and `user_agent` can be overridden per feed.
- Feed `name` is used in URL path, so avoid spaces and slashes.
- If `base_url` is empty, the service falls back to `http://localhost{listen_addr}`.

## GHCR publishing on tag

Workflow file: [.github/workflows/publish-ghcr.yml](.github/workflows/publish-ghcr.yml)

On every pushed tag matching `v*` (for example `v1.0.0`), GitHub Actions builds and publishes a multi-arch image to:

- `ghcr.io/<owner>/<repo>:<tag>`
- `ghcr.io/<owner>/<repo>:latest`

Create and push a tag:

```bash
git tag v1.0.0
git push origin v1.0.0
```
