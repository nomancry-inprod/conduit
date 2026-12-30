# Security policy

## Supported versions

| Version | Supported |
| --- | --- |
| `1.0.0` | Yes |
| `< 1.0.0` | No |

## Reporting a vulnerability

Use GitHub Security Advisories for `nomancry-inprod/ncp-broker` to send a private report. Do not open public issues for security vulnerabilities.

## Security model and boundaries

- Capability policy (`nc.toml`): allows `IO`, `FS.Read`, `FS.Write`, `Clock`, `CLI`, `Net.Listen`; denies `Proc`, `Net.Http`, `Net.Https`, `FFI`.
- Pass `--auth-token <token>` to `conduit serve` to enforce constant-time Bearer auth (`ct_eq`). Leaving it unset disables authentication. `GET /`, `GET /ui`, and `GET /health` stay unauthenticated.
- `conduit serve` speaks plain HTTP/1.1 TCP on `127.0.0.1:7433` with no built-in TLS.
- Requests containing `..` or `\` return `400 Bad Request`. Each connection uses a `5000` ms timeout and accepts up to `65536` bytes of headers and `1048576` bytes of body.
