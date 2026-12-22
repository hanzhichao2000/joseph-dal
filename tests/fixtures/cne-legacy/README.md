# Synthetic historical CNE fixtures

These synthetic daily and calendar revisions were published with the unmodified
`joseph-dal` source at commit `e2f6424c2ee67b369af9ddcb6fc3a344380e28fe` in an
isolated environment. The source rows and announcements are synthetic test data.
Each `*.json` archive maps relative file paths to base64-encoded bytes; the separate
`*-expected.json` file is the caller-supplied expected revision record. Tests verify
the original receipt and file digests against that record before translating IDs.

SHA-256 of the generated files:

- `calendar.json`: `87c34e135114d713a473ffbc89972d29bad350658dafeeaa83977cb0f9d76c82`
- `calendar-expected.json`: `942e8baa2fae09c9f1e0e78ab59414e32b272e01e916ec6401223449a66efa12`
- `daily.json`: `91a5b77e023f550037207e03a8f9bf4ea1bbb5ef2249b56f8819da987a1b3e23`
- `daily-expected.json`: `58c258c1a73f595f2e24f8d4fb9d7f4e11fccedcd0b73aa4d658d5e1ba4648de`
