# Portfolio repo rules

This is one of Rahul Narayandeo's public portfolio repos. It is built on personal time and equipment and must stand on its own.

## Never

- Use or reference any employer's code, data, systems, team names, metrics, or problem domains.
- Use financial services as an example domain. Use retail, logistics, travel, or developer tooling.
- Commit secrets or real personal data. Use obviously fake fixtures.
- Commit, push, change remotes, or change repo visibility. Rahul does those.

## Always

- Work in small increments: one feature, test suite, ADR, or CI change per session.
- Ship tests with every change and keep CI green.
- Draft complete ADRs, Decision and Consequences included, grounded in the code, tests and measured results. Keep Status `proposed`; Rahul reviews, edits and marks it `accepted`.
- Run `/prepublish` before any release or visibility change.
- If the session context names a planctl task, finish the increment, then run `planctl review <id>`. Never `planctl done`.

## Writing

Articles, forum answers and comments are Rahul's own words. Use the writing-coach subagent for outlines, research and review; it does not write publishable prose.
