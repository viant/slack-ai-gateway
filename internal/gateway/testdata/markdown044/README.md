# Markdown boundary corpus

`mb2.json` contains the 112 synthetic source documents measured in the user-run
MB2 Slack series on 2026-12-15. Each source retains its original UTF-8 SHA-256.
No credentials or production responses are included. The localhost conversation
URL is a fixed synthetic link specimen, not a resource tests need to open.

Tests replay original sources through the owning production `RenderMarkdown`.
They do not require ignored `_LOCAL` files, a gateway configuration, a database
or network access. Recorded source preservation is checked independently of the
renderer; only declared fence framing and repeated original table headers may
be removed when reconstructing a source from emitted parts.

Successful source reconstruction is separate from Slack acceptance. Character
and structural safeguards cannot reproduce Slack's undocumented internal size
accounting. Explicit server rejections still require the durable plain fallback.
