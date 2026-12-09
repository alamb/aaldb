# AGENTS.md

Instructions for coding agents working on aaldb.

## Keep documentation with the implementation

Read [README.md](README.md) for the architecture. Keep implementation details
in the relevant modules and dependencies in Cargo.toml.

When changing CLI flags, commands, or help text, regenerate [USAGE.md](USAGE.md)
from the actual `aaldb --help` output in the same change. From the repo root:

```sh
{ printf '# aaldb --help\n\n```text\n'; cargo run --quiet -- --help; printf '```\n'; } > USAGE.md
```

Keep the trace format, file lifecycle, query examples, and replay behavior in
[TRACING.md](TRACING.md). Check changes to these contracts through the CLI.

## Use the cookbook recipes

aaldb is built from [datafusion-cookbook] recipes (a local checkout may be
at `../datafusion-cookbook`).

- Use the dependency versions the recipes state. Do not upgrade or
  substitute crates without being asked.
- Prefer recipe code over your own memory of DataFusion APIs.
- If a recipe is wrong or incomplete, note it in your final report so it
  can be fixed in the cookbook.

[datafusion-cookbook]: https://github.com/datafusion-contrib/datafusion-cookbook

## Flag upstream workarounds

One purpose of this project is to find gaps in DataFusion and related
crates. When you work around a missing or private upstream API (copying
upstream code, reimplementing something that exists but is not exposed,
accepting a limitation, pinning around a bug), do not do it quietly:

1. **Mark the code** with a comment starting `UPSTREAM(W<n>):` that says
   what is missing and what the code could be replaced with once it
   exists.
2. **Add a row** to the "Upstream workarounds" table in [WORKAROUNDS.md](WORKAROUNDS.md): the
   workaround, what is missing, which repository it belongs in, and the
   ticket link (or "None yet").
3. **Tell the user** in your final report, with enough detail to file an
   issue: the crate and version, the API that is missing or private, the
   use case, and a suggested change. Offer to draft the ticket.

Do not file issues, open pull requests or post comments upstream
yourself. Draft the text and let the user file it.

When an upstream fix is released, remove the workaround and its table
row.
