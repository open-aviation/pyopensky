# Agent development guide

## Read the applicable skill

- Writing or running queries: `.agents/skills/pyopensky/SKILL.md`.
- Changing library code, schemas, tests or CI: also read
  `.agents/skills/pyopensky-dev/SKILL.md`.
- Post-download trajectory processing: use traffic and its Agent Skill.

Setup commands, validation procedures and query conventions belong in the
skills and their references, not in this routing file.

## Repository rules

- Never commit, push, merge or release without explicit approval.
- Work on a feature branch; never commit directly to main/master.
- Preserve unrelated changes, credentials, raw data and local analysis files.
- In documentation headings, capitalize only the first letter and proper nouns.
