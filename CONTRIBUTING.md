# Contributing

This page shows how to build `rivetkit` from a checkout, run its tests and checks, and build its wheels. Run every command from the repository root.

## Requirements

- Python 3.10 or later.
- A Rust toolchain from [rustup](https://rustup.rs). `rust-toolchain.toml` selects the version.
- Node 24.5 or later, for the differential tests only.

`Cargo.toml` pins Rivet's core at 3.1.4. It takes `rivetkit-core` and `rivet-error` from crates.io at exactly that version. To build against another Rivet version, change those two version numbers.

The package has two halves. The Rust half, in `src/`, binds `rivetkit-core` through PyO3. The Python half, in `python/rivetkit/`, runs actor classes on `asyncio`.

## Build

1. Create a virtual environment and install the build, test and lint tools:

	```sh
	python3 -m venv .venv
	.venv/bin/pip install 'maturin>=1.16,<2' 'ruff>=0.15,<0.16' 'mypy>=1.13' cbor2 httpx opentelemetry-api opentelemetry-sdk pytest websockets
	```

2. Build the Rust half and install `rivetkit` into the virtual environment:

	```sh
	.venv/bin/maturin develop
	```

	The first build compiles `rivetkit-core` and its dependencies. Run the same command again after you change a `.rs` file.

## Run the tests

These tests need no engine:

```sh
.venv/bin/python -m pytest -q
PYO3_PYTHON=$PWD/.venv/bin/python cargo test --lib
```

`tests/test_parity_doc.py` checks [docs/parity.md](docs/parity.md) against this repository. It fails when the doc cites a test, file or symbol that no longer exists.

## Run the engine tests

The tests in `tests/engine` run a host process behind a real local Rivet engine. They run only with `RIVETKIT_ENGINE_TEST=1`, and they refuse to run without `RIVETKIT_STORAGE_PATH`, so the engine never writes to your home directory.

The local engine binds ports 6420 and 6421, so only one engine runs on a machine at a time. Run every command that starts an engine under `.agent/skills/verify-rivetkit/scripts/engine-lock.sh`. The script waits while another run holds the lock. It exits with code 3 when something outside the lock already serves port 6420, and it stops the engine that its command started.

```sh
RIVETKIT_ENGINE_TEST=1 RIVETKIT_ENGINE_AUTO_DOWNLOAD=1 RIVETKIT_STORAGE_PATH=$(mktemp -d) \
	.agent/skills/verify-rivetkit/scripts/engine-lock.sh .venv/bin/python -m pytest -q tests/engine
```

The first run downloads the engine binary.

## Run the differential tests

The tests in `tests/parity` run Rivet's TypeScript SDK 3.1.4 and this SDK side by side on one local engine, and compare what each answers. They run only with `RIVETKIT_PARITY_TEST=1`. `tests/parity/expected.py` lists the differences they expect, and each one must match the TypeScript column of a DIVERGENCE row in [docs/parity.md](docs/parity.md).

1. Install the TypeScript host's packages:

	```sh
	(cd tests/parity/ts_host && npm ci)
	```

2. Run the tests under the engine lock:

	```sh
	RIVETKIT_PARITY_TEST=1 RIVETKIT_ENGINE_AUTO_DOWNLOAD=1 RIVETKIT_STORAGE_PATH=$(mktemp -d) \
		.agent/skills/verify-rivetkit/scripts/engine-lock.sh .venv/bin/python -m pytest -q tests/parity
	```

The module docstrings of `tests/parity/conftest.py` and `tests/parity/expected.py` describe the setup.

## Drive a change by hand

[`.agent/skills/verify-rivetkit/SKILL.md`](.agent/skills/verify-rivetkit/SKILL.md) launches a host script on a local engine, calls its actors over the gateway or with `rivetkit.client`, and records each call. Use it to show that a change works the way a user calls it.

## Check the format and the lints

```sh
cargo fmt --check
cargo clippy --all-targets -- -D warnings
.venv/bin/ruff format --check .
.venv/bin/ruff check .
.venv/bin/mypy
```

## Build a wheel

1. Build the wheel with the tools from [Build](#build). On macOS:

	```sh
	.venv/bin/maturin build --release
	```

	On Linux, build against glibc 2.28 with zig, as CI does. Without `--zig`, the wheel needs a glibc at least as new as the build machine's:

	```sh
	.venv/bin/pip install 'ziglang==0.17.1'
	.venv/bin/maturin build --release --zig --compatibility manylinux_2_28
	```

	For musl, run `rustup target add x86_64-unknown-linux-musl` and build with `--zig --compatibility musllinux_1_2 --target x86_64-unknown-linux-musl`. zig cross-compiles, so this works on macOS too.

	The wheel lands in `target/wheels`, built for the build machine's CPU. To build for another CPU, run `rustup target add <target>` and add `--target <target>`, with a target such as `aarch64-unknown-linux-gnu` or `x86_64-apple-darwin`.

2. Install it with the other environment's pip:

	```sh
	/path/to/app/.venv/bin/pip install target/wheels/rivetkit-0.1.0-cp310-abi3-*.whl
	```

To build the source package, run `.venv/bin/maturin sdist`. It lands in `target/wheels` as `rivetkit-0.1.0.tar.gz`, and installing it compiles the Rust half.

## What CI runs

[`.github/workflows/ci.yml`](.github/workflows/ci.yml) runs these jobs on every push to `main` and on every pull request:

- `lint` runs the format and lint checks above and `cargo test --lib`.
- `wheel` builds the six wheels in [Install](README.md#from-a-wheel), and `sdist` builds the source package. Both upload what they build as workflow artifacts.
- `test` runs the tests against each glibc and macOS wheel on Python 3.10 to 3.14. `test-musl` does the same for the musl wheels in Alpine's Python images.
- `engine` runs the engine tests on Linux x86_64.
- `parity` runs the differential tests on Linux x86_64.
