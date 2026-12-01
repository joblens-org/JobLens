## Behavior

- New or changed behavior:
- Existing guarantees that must not regress:

## Evidence

- Tests added or reused, and layer (function / module / VM):
- Applicable rules, kernel, packaging or upgrade risks:
- Merge candidate SHA and links to corresponding gate evidence:
- If removing or narrowing a test or catalog entry, what guarantee is being replaced, and by which evidence?

The develop gate is not enabled as a required check until the real merge candidate has been independently accepted and a repository administrator approves protection. The UI groups the check as `JobLens / develop-gate`; the check-run/protection context is `develop-gate`, source `github-actions`. Do not treat a skipped check, a build alone, or an older candidate as a passing gate.
