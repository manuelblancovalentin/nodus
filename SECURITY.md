# Security policy

## Supported versions

| Version | Supported |
|---|---|
| The newest release (currently 0.3.0) | yes: fixes go into the next release |
| 0.2.0 | no: upgrade to 0.3.0, which keeps its store (no migration) |
| 0.2 pre-releases (0.2.0a2 to 0.2.0a5) | no: upgrade to 0.2.0 |
| Legacy 0.1.x | no: an unrelated earlier program, no longer maintained |

## Reporting a vulnerability

**Don't open a public issue or discussion.** Report it privately through GitHub:
[Report a vulnerability](https://github.com/manuelblancovalentin/nodus/security/advisories/new)
(the repository's Security tab, then "Report a vulnerability").

Please include:
- the nodus version (`nodus --version`) and `nodus doctor` output;
- what an attacker could do, and under which conditions;
- steps to reproduce, ideally with a synthetic example.

You should get an acknowledgement within 7 days. The maintainer works with you on a fix and a
disclosure date, and credits you in the advisory unless you prefer otherwise.

## Scope

nodus runs as an unprivileged user and manages that user's own jobs. In scope:
- signalling or affecting a process that nodus should not touch, such as a recycled PID, another
  user's process, or an observed (adopted) process;
- reading or writing outside the user's own store;
- a job, a crafted store or a crafted file making nodus run code it should not;
- information shown by the blinded view (`nodus blinded`) beyond its documented allowlist.

Out of scope:
- what the user's own jobs do;
- attackers who already have the same user's file access, since the store is plain files owned
  by that user. Blinding is a display guarantee, not access control.
- the legacy 0.1.x package.
