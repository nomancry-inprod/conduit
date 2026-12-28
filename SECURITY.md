# Security policy

## Supported versions

| Version | Supported |
| --- | --- |
| `0.9.0` | Yes |
| `< 0.9.0` | No |

## Reporting a vulnerability

Use GitHub Security Advisories for `nomancry-inprod/conduit` to send a private report. Do not open public issues for security vulnerabilities.

## Security model and boundaries

- Capability policy (`nc.toml`): allows `IO`, `FS.Read`, `FS.Write`, `Clock`, `CLI`, `Net.Listen`; denies `Proc`, `Net.Http`, `Net.Https`, `FFI`.
- Pass `--auth-token <token>` to `conduit serve` to enforce constant-time Bearer auth (`ct_eq`). Leaving it unset disables authentication. `GET /`, `GET /ui`, and `GET /health` stay unauthenticated.
- `conduit serve` speaks plain HTTP/1.1 TCP on `127.0.0.1:7433` with no built-in TLS.
- Requests containing `..` or `\` return `400 Bad Request`. Each connection uses a `5000` ms timeout and reads up to `65536` bytes.
