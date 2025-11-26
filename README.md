# Multithreaded Web Server

## Description
This is a concurrent HTTP web server implemented in C, using a thread pool to handle multiple client requests efficiently. It serves static files from a root directory (`./www`), supports HTTP/1.0 and 1.1, and uses chunked transfer encoding for large files. The server handles GET requests, keep-alive connections, and common error codes (400, 403, 404, 405, 500, 505).

## Features
- **Concurrency**: Thread pool (10 threads) for handling multiple clients.
- **Chunked Responses**: Efficient serving of large files (tested up to 100MB) using `sendfile` for zero-copy.
- **HTTP Support**: Parses requests, supports keep-alive for HTTP/1.1, closes by default for HTTP/1.0.
- **Error Handling**: Regex-based request validation; sends appropriate HTTP error responses.
- **Graceful Shutdown**: Handles SIGINT (Ctrl+C) to wait for active threads before exiting.
- **Mime Types**: Supports common file types (html, txt, jpg, png, css, js, etc.).

## Assumptions
- Root directory is `./www`; create it and place files there.
- Only GET method supported; others return 405.
- File paths are relative to root; defaults to `index.html` for `/`.
- No directory listing; assumes files have extensions for MIME types.
- Tested with buffer size 16KB for chunking.

## Compilation
```bash
gcc server.c -o web_server -lpthread
```

## Usage
Run the server on a specified port:
```bash
./web_server <port>
```
Example:
```bash
./web_server 8080
```
Access via browser or curl: `http://localhost:8080/index.html`

## Example
- Serve a file: Place `index.html` in `./www` and access `http://localhost:8080/`.
- Large file: Supports chunked transfer for big files without loading into memory.
- Keep-alive: Multiple requests over one connection for HTTP/1.1.

## Dependencies
- POSIX threads (`-lpthread`).

## Notes
- For debugging, monitor console for client connections and errors.
- Shutdown with Ctrl+C ensures all threads complete.
