# Contributing to ncp-broker

Conduit (`nomancry-inprod/ncp-broker`, `1.0.0`) is licensed under Apache-2.0 (`LICENSE`).

## Local verification

```sh
nc check --manifest nc.toml
nc test src/main.nc
nc build --release src/main.nc -o conduit
```

## Architectural rules

- Do not add `Proc`, `Net.Http`, `Net.Https`, or `FFI` to `nc.toml`.
- Keep `src/merkle.nc`, `src/log_codec.nc`, `src/crypto_at_rest.nc`, `src/cluster.nc`, and `src/ui.nc` pure (`uses []`).
- Preserve linearity on `DeliveryLease` in `src/types.nc`.
- Verify authentication tags and Merkle proofs with `ct_eq`.
- Follow `MAJOR.FEATURE.HOTFIX` (`X.Y.Z`) versioning and squash-merge pull requests with `--delete-branch`.
