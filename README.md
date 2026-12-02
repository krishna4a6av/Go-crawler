# Go Crawler

A small web crawler written in Go. Mostly built this to learn more about Go concurrency, goroutines, channels and working with HTTP.

## What it does

- Starts crawling from a given URL.
- Fetches pages using multiple workers.
- Parses HTML and extracts links.
- Cleans and resolves URLs before adding them to the queue.
- Keeps track of discovered URLs to avoid crawling the same page multiple times.
- Has a crawl limit and a request timeout.

## Project structure

```text
cmd/
  crawler/
    main.go

internal/
  crawler/
    crawler.go
    fetcher.go
    parser.go
    queue.go
```

## Running it

```bash
go run ./cmd/crawler
```

The starting URL and crawl limit are currently set in `main.go`.

## Current state

This is still a work in progress. The basic crawling pipeline is implemented, but there are things I still want to improve:

- Better error handling and reporting.
- Proper tests.
- Better URL handling.
- Response size limits and other safeguards.
- Maybe some configurable options instead of hardcoding everything.

