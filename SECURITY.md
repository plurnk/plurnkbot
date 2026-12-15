# Security Policy

Security fixes target the current release line.

## Reporting a vulnerability

Do not open a public issue for a suspected vulnerability. Use GitHub's private
vulnerability reporting for `plurnk/plurnkbot`:

1. open the repository's **Security** tab (`https://github.com/plurnk/plurnkbot/security/advisories/new`);
2. choose **Report a vulnerability**;
3. include affected versions, impact, reproduction, and any suggested fix.

If private reporting is unavailable, contact the repository owner privately
through their GitHub profile and request a secure reporting channel. Do not
send bot tokens, API keys, private chats, or an unsanitized Plurnk database.

A vulnerability in the daemon or its extensions and modules belongs to
[`plurnk/plurnk-service`](https://github.com/plurnk/plurnk-service/security/policy),
which takes reports the same way.

## Scope

Useful reports include unauthorized chat/sender admission bypasses, Telegram
allowlist escapes, bot token or credential disclosure, cross-workspace or
cross-chat leakage, and vulnerable release artifacts.

Plurnkbot bridges authorized chats to a Plurnk daemon; see
[`ASSURANCE.md`](https://github.com/plurnk/plurnk-service/blob/main/ASSURANCE.md)
for the daemon trust boundaries and operator hardening checklist.
