# Scratch runtime packaging

`Dockerfile` builds the existing GNU/glibc FlareDB executable with Rust 1.98.0
(above the Cargo minimum 1.95, matching PR validation) on Debian trixie. The Rust
image is pinned by its multi-platform manifest digest; both linux/amd64 and
linux/arm64 use that manifest's native builder. This changes packaging only:
existing native dependencies and storage/execution/coordination behavior remain
unchanged. Native builds or emulated native builds are required; this collector
is not a cross-linker.

`scripts/package-runtime.py` runs in that same builder after the locked release
build. It reads the executable's ELF interpreter with `readelf` and resolves the
transitive shared-library closure with the native `ldd`. Every collected ELF
must be ELF64 with the requested CPU architecture; every `DT_NEEDED` name must
resolve. Missing interpreters, libraries, certificates, unsupported architectures,
and a nonempty destination fail the build. The collector preserves absolute
paths and both directory and library symlink chains, copying their targets into
the root filesystem. The executable stays at its original absolute path and
`/usr/local/bin/flaredb` is a symlink to it, preserving executable `$ORIGIN`
RPATH/RUNPATH lookups. Parent directories are root-owned and traversable (0755);
only the executable and required libraries are copied, not build-directory
contents. It is intended only for trusted binaries built here: `ldd`
can execute code from an untrusted ELF executable.

The scratch image contains the executable, loader, required libraries, CA bundle,
numeric user/group records, and an NSS configuration using `hosts: files dns`.
Debian trixie's glibc includes the files/DNS NSS backends in libc; this does not
rely on optional external NSS modules. `/etc/hosts` contains localhost entries;
`/etc/resolv.conf` is a placeholder. Docker/Podman must supply their normal
runtime hosts and DNS files, rather than inheriting the builder's network config.
`SSL_CERT_FILE` points to `/etc/ssl/certs/ca-certificates.crt`.

The process runs as UID/GID **10001:10001**. `/data` and `/config` are owned by that
identity with mode **0750**; `/tmp` is root-owned with mode **1777** and is the
configured home/temp directory. Bind mounts replace image permissions, so prepare
mounted data/config directories for UID/GID 10001 (including deployments moving
from the former Debian system user's IDs). Read-only configuration mounts are
supported. Entrypoint `/usr/local/bin/flaredb`, ports 8099/8815, `IMAGE_TAG`, and
`MALLOC_ARENA_MAX=2` retain their existing behavior.

The image sets `FLAREDB_HTTP=0.0.0.0:8099`, so `docker run <image>` needs no
arguments: it serves HTTP, sizes its memory from the container's cgroup limit and
keeps its data in `/data`. Other arguments do not remove the listener; `--http`
replaces the address. With `docker run -it` the REPL runs as well. Flight SQL
is off unless `--flight` is given.

The HTTP listener has no authentication, and a container started with only
`--flight` has it too: `--flight-token` does not protect it. It is reachable from
the container's network, and from every host interface with `--network host`.
`--http 127.0.0.1:8099` limits it to the container itself.

For certificate or library security updates, rebuild the entire image with
`--pull --no-cache` through `scripts/dev-build podman build`, keeping the GNU binary
and collected libraries together. Build-time apt installs obtain the current
trixie build dependencies and CA package. When the base itself needs updating,
review and update the manifest digest (and toolchain tag if appropriate), then
rebuild and requalify both architectures. There is no package manager or shell
inside the runtime; patching a running container is not supported. The manifest
pin fixes the base, not a Debian package snapshot or a bit-for-bit reproducible
Rust compilation.

Run fast packaging regressions with:

```sh
python3 -m unittest discover -s scripts/tests -p test_package_runtime.py -v
python3 -m py_compile scripts/package-runtime.py scripts/tests/test_package_runtime.py
# Also build/run a tiny native scratch fixture image (requires Podman):
FLAREDB_TEST_CONTAINER=1 python3 -m unittest discover -s scripts/tests -p test_package_runtime.py -v
```

These compile tiny native C ELF fixtures through `scripts/dev-build`, then verify
closure, retained symlinks, runtime file/mode contents, and failures for missing direct/transitive libraries,
missing interpreter, wrong architecture, empty certificates, and overwrite attempts.
The opt-in Podman case uses the exact production final Dockerfile stage, executes
the real entrypoint with the original host libraries hidden, checks UID/GID 10001
and writes to data/config/tmp, and checks directory IDs/modes in an exported
filesystem. It uses no injected loader paths. These tests do not compile the
database or establish arm64 execution on an amd64 host.
Batch QA must still build the clean FlareDB image and qualify both architectures,
nonroot startup, writable mounts and temporary files, persistence/restart, and
outbound DNS/TLS. Shell-free health checks and platform publication CI are separate
follow-up work.
