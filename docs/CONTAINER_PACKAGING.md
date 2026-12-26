# Scratch runtime packaging

`Dockerfile` builds the existing GNU/glibc FlareDB executable with Rust 1.98.0
(above the Cargo minimum 1.95, matching PR validation) on Debian trixie. The Rust
image is pinned by its multi-platform manifest digest; both linux/amd64 and
linux/arm64 use that manifest's native builder. This changes packaging only:
existing native dependencies and storage/execution/coordination behavior remain
unchanged. Native builds or emulated native builds are required; this collector
is not a cross-linker.

## Allocator and page size

On Linux the executable allocates through jemalloc (`tikv-jemallocator`, linked
statically), for Rust and C code alike; the image adds no library for it and sets
no allocator variable. The build compiles in `narenas:2` (`.cargo/config.toml`):
jemalloc keeps freed memory per arena and makes 4 arenas per CPU by default. Its
other options are the defaults. `MALLOC_CONF` in the environment reaches jemalloc
and overrides the built-in setting.

jemalloc fixes its page size when it is built and runs on kernels whose page size
is that or smaller. On a larger one it prints `<jemalloc>: Unsupported system page
size` and the process does not start.

- **arm64** is built for 64 KiB pages (`.cargo/config.toml`), so it runs on 4, 16
  and 64 KiB kernels. The owner chose this on 2026-12-23 because it starts on
  every arm64 kernel. Its measured cost on a 4 KiB kernel (1M rows, 8 concurrent
  clients): about 270 MiB more resident memory when idle after heavy querying,
  and 200 MiB more at peak, than a 4 KiB build, with no consistent speed
  difference. Memory while loading was the same. The jemalloc figures in FLA-262
  were measured with Debian's arm64 library, which is also a 64 KiB build.
- **amd64** takes the build machine's page size, 4 KiB, which is the only page size
  x86-64 Linux uses.

## Packaging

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
supported. Entrypoint `/usr/local/bin/flaredb`, ports 8099/8815 and `IMAGE_TAG`
retain their existing behavior.

The image sets `FLAREDB_DEFAULT_HTTP=0.0.0.0:8099`, the HTTP address used when
neither `--http` nor `--flight` is given. So `docker run <image>` needs no
arguments: it serves HTTP, sizes its memory from the container's cgroup limit and
keeps its data in `/data`. Other arguments do not remove the listener, `--http`
replaces the address, and `--flight` alone starts Flight SQL without HTTP. The
HTTP listener has no authentication. With `docker run -it` the REPL runs as well.
In server mode `docker stop` (SIGTERM) shuts the server down in order.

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
