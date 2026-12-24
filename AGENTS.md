## Go code quality

Run these checks from the repository root before finishing Go changes.
Scope them to the root module. Ignore findings in `bench/` and `internal/sql/test/`
from the skill scripts, which walk nested modules.

- Run `golangci-lint run --new-from-merge-base=origin/main ./...` with v2.16.0.
- Run $go-switch with `go run ~/.agents/skills/golang/go-switch/branchswitch/main.go -path . -out "$(mktemp)"`.
  Review candidates in changed functions. Combine related guards only when
  a switch improves clarity and preserves evaluation order and side effects.
- Run $go-testlint with `go run ~/.agents/skills/golang/go-testlint/scripts/testlint.go`.
  Check file pairing, short test names and opportunities for table tests.

Resolve findings introduced by your changes. Report unrelated failures separately.
Never weaken lint settings to pass checks or add `//nolint` without approval.
Avoid trivial helpers that only lower complexity scores. Prefer deleting redundant
code over adding indirection or speculative abstractions.
