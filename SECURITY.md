# Security Policy

## Scope

santai-account-center is a **local-first** tool: it is intended to run bound to
`127.0.0.1` on a machine you control. Its security model assumes the control
plane and the account pool are never exposed to an untrusted network.

## Supported Versions

Only the latest commit on `main` is supported. Fixes land on `main`; there are
no backported release branches.

| Version      | Supported          |
| ------------ | ------------------ |
| `main` (latest) | :white_check_mark: |
| older commits   | :x:                |

## Sensitive data handled by this tool

Operators should be aware the following live secrets are stored **unencrypted**
on the local disk and should be protected accordingly:

- `santai-2api/accounts.txt` — emails, plaintext passwords, and 7-day session cookies
- `santai-2api/config.json` — provider/proxy configuration and any API key
- `data/shots/` — registration screenshots, which may contain credentials shown in the UI
- `data/profiles/` — persistent Chrome profiles with logged-in sessions

These paths are gitignored, but back them up and delete them carefully. Do not
share screenshots or logs without redacting credentials.

## Hardening notes

- Do **not** bind the server to a non-loopback host (`0.0.0.0`, a LAN IP, or a
  public tunnel) unless you set `server.api_key` and restrict `cors_origins`.
  With an empty `api_key`, any non-empty key is accepted.
- Run behind your own auth/reverse proxy if remote access is truly required.

## Reporting a Vulnerability

Please report security issues **privately**, not via public issues or pull
requests:

- Preferred: open a private report via the repository's **Security → Report a
  vulnerability** tab (GitHub private vulnerability reporting).
- Alternatively, contact the maintainer directly <!-- add a contact email here -->.

Please include steps to reproduce and the affected commit. You can expect an
initial acknowledgement within a reasonable timeframe; if a report is accepted,
a fix will be prioritized on `main`, and if declined you'll get an explanation.

## A note on acceptable use

This project automates account creation against third-party platforms. Reports
that amount to "this tool can be used against a platform's Terms of Service" are
a usage/ToS matter (see `DISCLAIMER.md`), not a software vulnerability, and
should be raised with the relevant platform rather than here.
