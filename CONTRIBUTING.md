# Contributing

MultiDB is currently optimized for careful, evidence-backed changes. Keep pull
requests small enough to review and include the command output that proves the
change.

## First check from a clean checkout

Install Git and PowerShell 7. Use rustup to manage Rust. On Windows, include the MSVC
C++ build tools and Windows SDK for compilation. Use a PowerShell terminal.
Replace `YOUR-USER` with the owner of your fork.

```powershell
git clone https://github.com/YOUR-USER/multidb.git
Set-Location multidb
rustup toolchain install stable --component rustfmt --component clippy
cargo +stable fmt --check
```

Formatting is the fastest check. It needs no running database, Node.js or
Docker. Run the sections below from the repository root. See the
[README](README.md) for a tour of the database and the local runtime.

Use stable Rust for development. The minimum supported Rust version (MSRV)
is 1.89 in [Cargo.toml](Cargo.toml). These commands reproduce the separate
[CI](.github/workflows/ci.yml) compatibility check.

```powershell
rustup toolchain install 1.89
cargo +1.89 check --locked --all-targets --all-features
```

## Before opening a pull request

[check.ps1](scripts/check.ps1) runs formatting, Clippy, all-feature tests
and smoke checks. The first build can take a while. The script uses the
active Rust toolchain, so check it with `rustup show active-toolchain`.

Install Python 3 with pip, Helm and kubeconform on your PATH for the
[rendered chart checks](docs/kubernetes.md). Activate your Python virtual
environment if you use one. Install the pinned Python requirements and
the cargo-deny version used by CI, then run the gate.

```powershell
python -m pip install -r scripts/qualification/requirements-kubernetes.txt
cargo install cargo-deny --locked --version 0.19.9
.\scripts\check.ps1
```

### Studio changes

Use Node.js 24 and npm as in CI. The [Studio checks](scripts/studio-check.ps1)
install and build the local TypeScript SDK first, then check Studio. Once
those dependencies are installed, run Playwright on desktop and mobile
Chromium.

```powershell
.\scripts\studio-check.ps1
Push-Location studio
try {
    npx playwright install chromium
    npm run e2e
} finally {
    Pop-Location
}
```

### Docker and release checks

Start a Docker engine configured for Linux containers. SDK examples also
need Docker Compose v2. Check that `docker info` and `docker compose version`
work. See the [Docker guide](docs/docker.md) for the local runtime.

For a standalone [Docker smoke test](scripts/docker-smoke.ps1), keep ports
18080 and 15432 free. The script removes its test container and volume.
Use the defaults only if `multidb-docker-smoke` and
`multidb-docker-smoke-data` are disposable.

```powershell
.\scripts\docker-smoke.ps1
```

For release-sensitive changes, prepare the Studio and Docker prerequisites
above, install Go for the SDK, and free port 8080 for the SDK examples.
The [release gate](scripts/release-smoke.ps1) includes the repository,
Studio, Docker, SDK and performance checks.

```powershell
.\scripts\release-smoke.ps1
```

If Go is unavailable, run `.\scripts\release-smoke.ps1 -SkipGo` and note
the omission in the PR. GitHub Actions runs the Go SDK checks.

## Pull Request Expectations

- Keep generated artifacts out of the commit.
- Do not commit `plan/`; it is local planning history, not public source.
- Update docs and tests with behavior changes.
- Preserve fail-closed behavior for auth, config validation, migration planning
  and storage corruption paths.
- Keep `docs/support-matrix.md` aligned with user-visible support claims.

## Review And Merge Policy

All pull requests require review from the repository owner before they can be
merged into `main`. The repository uses CODEOWNERS so that changes across the
tree request review from `@piotrwozn`.

## Development Notes

The project is licensed under the MIT License. By contributing, you agree that
your contribution is available under the MIT License.
