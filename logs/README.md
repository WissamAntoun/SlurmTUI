# Daily development logs

Use one Markdown file per day when work happens: `YYYY-MM-DD.md`, with the user's
local date (Europe/Paris unless specified otherwise). Append a session section
for additional work on the same day. Keep previous entries intact; do not create
empty future logs or reconstruct undocumented history.

Each session should capture the request, meaningful changes, decisions and their
reasons, validation actually performed, and unresolved items. Use paths rather
than copying large code/data blocks. Do not include secrets or private cluster
captures.

Suggested structure:

```markdown
# YYYY-MM-DD

## Session: short description

### Request

What the user wanted.

### Changes and decisions

- What changed, where, and why.

### Validation

- Checks performed, outcomes, and any limits to coverage.

### Open items

- Remaining work or explicit statement that the request is complete.
```

Update [reference notes](../notes/README.md) when design or behavior changes;
logs preserve the sequence of work. Start with [2026-11-29](2026-11-29.md).
