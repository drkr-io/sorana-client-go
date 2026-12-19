# Contributing to Sorana for Go

Use [GitHub Issues](https://github.com/drkr-io/sorana-client-go/issues) for client bugs and feature requests. For bugs, include the client and engine revisions, `go version`, OS, a minimal reproducer and the expected and actual behavior. Use synthetic transcripts and remove credentials, call identifiers and personal data from logs. Report vulnerabilities privately as described in [SECURITY.md](SECURITY.md).

## Local checks

Follow the [sibling checkout instructions](README.md#run-the-echo-agent). Use Go 1.26 or later, Bash and a C compiler for the race detector. From `sorana-client-go`, run the same checks as CI:

```sh
scripts/check.sh
```

The script checks `gofmt`, builds with cgo disabled, runs `go vet` locally and for `darwin/arm64`, runs a pinned `golangci-lint` via `go run`, then runs tests under `-race`. Integration tests build the daemon from `../sorana` and use fake providers and transport to exercise calls and session recovery after an agent restart. No live speech service is needed.

## Pull requests

Open a [pull request](https://github.com/drkr-io/sorana-client-go/pulls) against `main`. Link the issue, describe what changes for callers and report which checks you ran. Include a focused regression test for behavior changes. If a change depends on a matching engine or protocol update, link that change and specify the engine revision you used.
