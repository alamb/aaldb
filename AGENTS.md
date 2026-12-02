# AGENTS.md

Instructions for coding agents working on aaldb.

## Start with the design

The design is in [DESIGN.md](DESIGN.md). Read it before changing code.

- Implement what DESIGN.md describes. If the code needs to differ from it,
  update DESIGN.md in the same change and say so in your final report.
- Items under "Open questions" are the user's to decide. Ask rather than
  picking one silently.
- Items under "To confirm while building" must be checked when the
  relevant code is written; record the result in DESIGN.md.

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
2. **Add a row** to the "Upstream workarounds" table in DESIGN.md: the
   workaround, what is missing, which repository it belongs in, and the
   ticket link (or "None yet").
3. **Tell the user** in your final report, with enough detail to file an
   issue: the crate and version, the API that is missing or private, the
   use case, and a suggested change. Offer to draft the ticket.

Do not file issues, open pull requests or post comments upstream
yourself. Draft the text and let the user file it.

When an upstream fix is released, remove the workaround and its table
row.
