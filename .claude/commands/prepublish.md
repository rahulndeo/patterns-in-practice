---
description: Run the pre-publish check and review before making this repo public or tagging a release
---

Use the prepublish-reviewer subagent to review this repository for publishing. Pass along any extra focus the user gave: $ARGUMENTS

After it reports, show its verdict and punch list exactly as returned. Do not start fixing anything until the user picks which items to fix.

If the verdict is READY and the session context names a linked planctl task, tell the user they can close it with `planctl done <id>` and make the repo public with `gh repo edit --visibility public --accept-visibility-change-consequences`. Do not run either command yourself.
