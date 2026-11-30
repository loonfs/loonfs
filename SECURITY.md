# Security Policy

## Deploying securely

If you serve the LoonFS HTTP API beyond localhost, serve it over TLS. Without TLS, anyone who can read the connection can read the bearer token, and the presigned object-store URLs that upload responses include. `loonfs-server`, the development server, serves plaintext HTTP, so put a proxy that terminates TLS in front of it. A host built on `loonfs-http` terminates TLS in its own listener or in a proxy in front of it.

## Supported Versions

LoonFS supports these versions:

| Version        | Supported          |
| -------------- | ------------------ |
| latest release | :white_check_mark: |

LoonFS is pre-1.0. Security fixes are merged to `main`, and they ship in the next release.

## Reporting a Vulnerability

Please don't report vulnerabilities in public GitHub issues. Instead, submit a private report through GitHub:

https://github.com/loonfs/loonfs/security/advisories/new
