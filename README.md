# Model Access Gateway (Java 21)

An HTTP gateway that sits in front of a (fake) language-model service and rate-limits callers by account tier. For every request it acts as a server to the client and as a client to four backends, each speaking a different wire protocol:

- **RFC 868 Time** (raw 4-byte binary over TCP) for the current 60-second rate-limit window
- **WHOIS** (CRLF text over TCP) for the caller's tier: `DEFAULT` = 3 requests/min, `REGISTERED` = 10 requests/min
- **Redis** (RESP2 over TCP) to atomically `INCR` the caller's usage counter
- **fLLM** (HTTP + JSON) to answer allowed requests

WHOIS and Redis are queried **concurrently** on virtual threads. The gateway keeps no counters of its own, so correctness under concurrent load comes from Redis's atomic `INCR`.

Case study: **https://ssimran2053.github.io/projects/model-access-gateway.html**

## What I built vs. what was provided

This was Project 1 in CSC 138 (Computer Networks). The course supplied the four backend services and a starter `Gateway.java` with seven methods marked TODO. I implemented those seven methods.

| Part | Author |
|---|---|
| `serve()`: request flow, concurrent WHOIS + Redis fan-out, cancellation and interrupt handling, tier decision | **Me** |
| `readRequest()`, `readLine()`: strict HTTP/1.1 request parsing (CRLF-only, header size budget, Content-Length body framing) | **Me** |
| `currentWindow()`: RFC 868 Time client | **Me** |
| `lookupTier()`: WHOIS client | **Me** |
| `increment()`: Redis RESP2 `INCR` client | **Me** |
| `writeResponse(...)` (5-arg): HTTP/1.1 response framing | **Me** |
| `main()`, config parsing, `readBackendLine()`, `writeSafely()`, `FakeLLMClient` | Provided starter |
| `services/` (Time, WHOIS, Redis-compatible server, fLLM jar), `start.sh`, `PROMPT.md` (assignment spec) | Provided |

## Requirements

- Java 21 or newer
- Bash and `curl`

## Run it

```bash
git clone https://github.com/ssimran2053/model-access-gateway.git
cd model-access-gateway

# Terminal 1: start the four provided backend services
./start.sh        # needs bash 4.3+ (see the macOS note below)

# Terminal 2: start the gateway on http://127.0.0.1:8080/chat
java Gateway.java
```

**macOS note:** the provided `start.sh` ends with `wait -n`, which needs bash 4.3 or newer. macOS ships bash 3.2, where `wait -n` fails and the services stop right after starting. Install a newer bash and run the script with it:

```bash
brew install bash
"$(brew --prefix)/bin/bash" start.sh
```

Then send requests:

```bash
# Registered caller (alice): 10 per minute
curl -i -X POST -H "X-User-ID: alice" -H "Content-Type: text/plain" \
     --data "How are you today?" http://127.0.0.1:8080/chat

# Unknown caller -> DEFAULT tier: the 4th request in a minute gets 429
for i in 1 2 3 4 5; do
  curl -s -o /dev/null -w "%{http_code} " -X POST -H "X-User-ID: guest" \
       -H "Content-Type: text/plain" --data "hi $i" http://127.0.0.1:8080/chat
done; echo

# 20 simultaneous requests from one default-tier user: exactly 3 should be allowed
for i in $(seq 20); do
  curl -s -o /dev/null -w "%{http_code}\n" -X POST -H "X-User-ID: burst" \
       -H "Content-Type: text/plain" --data "q$i" http://127.0.0.1:8080/chat &
done | sort | uniq -c
```

## Sample output

From [`sample-output/test-run.txt`](sample-output/test-run.txt):

```
== default-tier caller (no WHOIS record), 5 sequential attempts (limit 3):
200 200 200 429 429
== 20 concurrent requests from one new default-tier user (expect exactly 3 allowed):
      3 200
     17 429
== registered-test (REGISTERED tier), 12 sequential attempts (limit 10):
200 200 200 200 200 200 200 200 200 200 429 429
== GET /chat:
HTTP/1.1 405 Method Not Allowed
Allow: POST
== bare LF framing:
HTTP/1.1 400 Bad Request
bare line feed without carriage return
== Redis stopped, one request:
HTTP/1.1 502 Bad Gateway
A backend service failed.
```

## Status codes

| Status | When |
|---|---|
| 200 | Allowed, and the fLLM answered |
| 400 | Malformed request: bad request line, non-HTTP/1.1, bare LF, duplicate header, invalid `X-User-ID`, wrong `Content-Type`, bad `Content-Length`, short or blank body |
| 404 | Path isn't `/chat` |
| 405 | `/chat` with a method other than POST (includes `Allow: POST`) |
| 429 | Caller is over their tier's limit for this minute |
| 502 | A backend failed or timed out |
