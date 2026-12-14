# syntax=docker/dockerfile:1.7

# Dockerfile for abx-dl. This image owns the shared downloader runtime layer:
# Python, Node, abx-dl/abxpkg/abx-plugins, Chromium, and downloader plugin-managed tools.
# WHY: abx-dl is the reusable downloader runtime. Only extraction dependencies
# belong here. ArchiveBox-only services (Sonic, OpenCode, supervisor, Django)
# must be installed in ArchiveBox's added layers, never this shared base.
# REQUIRED INSTALLATION CONTRACT — do not work around failures:
# 1. IMAGE CONSTRUCTION: preinstall ALL plugins supported by runtime="abx-dl"
#    and ALL their required_binaries, including disabled-by-default plugins
#    (Java/OpenDataLoader, TLSNotary, OpenTimestamps, Claude capture tools).
#    Use the normal plugin dependency pipeline: abx-dl install -> config.json
#    required_binaries -> abxpkg. Enabled defaults control captures, NOT image
#    contents. Never add manual apt/pip/npm installs to hide pipeline failures.
#    OS/interpreter bootstrap needed to run that pipeline is a separate concern;
#    it must not become a second hand-maintained list of plugin dependencies.
# 2. FINISHED IMAGE: every dependency is already present in the image layers.
#    Verify the ENTIRE supported catalog offline as UID 911. Installation must
#    discover the existing binaries and be a no-op: no downloads, package
#    installs, sudo, or root repair. A missing dependency means the image build
#    or dependency discovery is broken; fix that cause and rebuild the image.
#    Never change the runtime verification to root or preinstall before it.
# 3. NON-CONTAINER CI: test real runtime auto-installation through the same
#    CLI/required_binaries/abxpkg path users invoke. GitHub's runner has
#    passwordless sudo; abxpkg must escalate automatically when needed. Never
#    preinstall test dependencies manually or wrap the tested command in sudo
#    to conceal a broken installer. This is distinct from the image no-op test.
# 4. SIZE: the complete compressed image budget is 950 MiB. Only mechanical or
#    internal optimizations preserving ALL user-facing functionality are allowed.
#    Never remove dependencies, disable plugins/features, weaken assertions, or
#    skip checks to pass. If the complete image exceeds the limit, LET CI FAIL
#    and explicitly ask the maintainer what to do. Do not raise it unilaterally.
#
# Build from the abx-dl package directory:
#   docker buildx build ./abx-dl -f ./abx-dl/Dockerfile \
#       --build-context abxbus=./abxbus \
#       --build-context abxpkg=./abxpkg \
#       --build-context abx-plugins=./abx-plugins \
#       -t archivebox/abx-dl:dev

ARG NODE_VERSION=26
ARG UV_VERSION=0.13.5
ARG ARCHIVEBOX_BUILD_PROXY_REQUIRED=0

FROM --platform=$TARGETPLATFORM node:${NODE_VERSION}-trixie-slim AS node-runtime
ARG ARCHIVEBOX_BUILD_PROXY_REQUIRED
# Drop non-runtime ELF symbols before copying Node into the runtime base.
# Dynamic symbols required by native addons remain; binutils stays in this stage.
RUN --mount=type=secret,id=archivebox_build_proxy_env \
    --mount=type=secret,id=archivebox_build_proxy_ca,mode=0444 \
    --mount=type=secret,id=archivebox_build_proxy_apt,mode=0444 \
    --mount=type=secret,id=archivebox_build_proxy_wget,mode=0444 \
    if [ "$ARCHIVEBOX_BUILD_PROXY_REQUIRED" = 1 ]; then . /run/secrets/archivebox_build_proxy_env; fi \
    && apt-get update \
    && apt-get install -y --no-install-recommends binutils \
    && strip --strip-unneeded /usr/local/bin/node

FROM --platform=$TARGETPLATFORM debian:trixie-slim AS abx-dl-runtime-base
ARG ARCHIVEBOX_BUILD_PROXY_REQUIRED

ARG UV_VERSION
ARG NODE_VERSION

LABEL name="abx-dl" \
    maintainer="Nick Sweeting <dockerfile@archivebox.io>" \
    description="All-in-one CLI tool to download and extract content from URLs" \
    homepage="https://github.com/ArchiveBox/abx-dl" \
    documentation="https://github.com/ArchiveBox/abx-dl" \
    org.opencontainers.image.title="abx-dl" \
    org.opencontainers.image.vendor="ArchiveBox" \
    org.opencontainers.image.description="All-in-one CLI tool to download and extract content from URLs" \
    org.opencontainers.image.source="https://github.com/ArchiveBox/abx-dl"

ARG TARGETPLATFORM
ARG TARGETOS
ARG TARGETARCH
ARG TARGETVARIANT

ENV TZ=UTC \
    LANGUAGE=en_US:en \
    LC_ALL=C.UTF-8 \
    LANG=C.UTF-8 \
    DEBIAN_FRONTEND=noninteractive \
    APT_KEY_DONT_WARN_ON_DANGEROUS_USAGE=1 \
    PYTHONIOENCODING=UTF-8 \
    PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1 \
    PIP_DISABLE_PIP_VERSION_CHECK=1 \
    PIP_NO_COMPILE=1 \
    PIP_ONLY_BINARY=aiohttp \
    npm_config_loglevel=error

ENV PYTHON_VERSION=3.13.17 \
    NODE_VERSION=${NODE_VERSION}

ENV ARCHIVEBOX_USER=archivebox \
    DEFAULT_ARCHIVEBOX_UID=911 \
    DEFAULT_ARCHIVEBOX_GID=911 \
    IN_DOCKER=True

ENV CODE_DIR=/app \
    DATA_DIR=/out \
    CONFIG_DIR=/opt/archivebox \
    ABXPKG_LIB_DIR=/opt/archivebox/lib \
    PERSONAS_DIR=/data/personas \
    CHROME_HEADLESS=true \
    CHROME_SANDBOX=false \
    CHROME_ISOLATION=crawl

ENV UV_COMPILE_BYTECODE=false \
    UV_PYTHON_PREFERENCE=managed \
    UV_PYTHON_INSTALL_DIR=/opt/uv/python \
    UV_LINK_MODE=copy \
    UV_PROJECT_ENVIRONMENT=/venv \
    VIRTUAL_ENV=/venv \
    PIP_VENV_PYTHON=/venv/bin/python3 \
    PATH="/venv/bin:/opt/node/bin:$PATH"

ENV HOME=/home/archivebox \
    XDG_CONFIG_HOME=/opt/archivebox \
    XDG_CACHE_HOME=/opt/archivebox/lib/cache

SHELL ["/bin/bash", "-o", "pipefail", "-o", "errexit", "-o", "errtrace", "-o", "nounset", "-c"]
WORKDIR "$CODE_DIR"

RUN echo 'Binary::apt::APT::Keep-Downloaded-Packages "0";' > /etc/apt/apt.conf.d/99keep-cache \
    && echo 'APT::Install-Recommends "0";' > /etc/apt/apt.conf.d/99no-install-recommends \
    && echo 'APT::Install-Suggests "0";' > /etc/apt/apt.conf.d/99no-install-suggests

RUN (echo "[i] Docker build for abx-dl starting..." \
    && echo "PLATFORM=${TARGETPLATFORM} ARCH=$(uname -m) (${TARGETARCH} ${TARGETVARIANT})" \
    && echo "BUILD_START_TIME=$(date +"%Y-%m-%d %H:%M:%S %s") TZ=${TZ} LANG=${LANG}" \
    && uname -a \
    && sed -n '1,7p' /etc/os-release \
    ) | tee -a /VERSION.txt

# Bootstrap packages only. Downloader/browser/media runtimes are installed by
# their owning plugin install hooks in separate layers below.
# Official Node 26 binaries link libatomic; copying /usr/local from the Node
# image does not copy that system library. It must exist before plugin installs.
RUN --mount=type=secret,id=archivebox_build_proxy_env \
    --mount=type=secret,id=archivebox_build_proxy_ca,mode=0444 \
    --mount=type=secret,id=archivebox_build_proxy_apt,mode=0444 \
    --mount=type=secret,id=archivebox_build_proxy_wget,mode=0444 \
    if [ "$ARCHIVEBOX_BUILD_PROXY_REQUIRED" = 1 ]; then . /run/secrets/archivebox_build_proxy_env; fi \
    && echo "[+] APT Installing abx-dl bootstrap dependencies for $TARGETPLATFORM..." \
    && apt-get update -qq \
    && apt-get install -qq -y \
        ca-certificates curl dumb-init findutils util-linux procps openssl unzip xz-utils zlib1g libatomic1 \
    && rm -rf /var/lib/apt/lists/*

COPY --from=node-runtime /usr/local /opt/node

RUN export PATH="/opt/node/bin:$PATH" \
    && (which node && which npm && node --version && npm --version) | tee -a /VERSION.txt

RUN --mount=type=secret,id=archivebox_build_proxy_env \
    --mount=type=secret,id=archivebox_build_proxy_ca,mode=0444 \
    --mount=type=secret,id=archivebox_build_proxy_apt,mode=0444 \
    --mount=type=secret,id=archivebox_build_proxy_wget,mode=0444 \
    if [ "$ARCHIVEBOX_BUILD_PROXY_REQUIRED" = 1 ]; then . /run/secrets/archivebox_build_proxy_env; fi \
    && curl -LsSf "https://astral.sh/uv/${UV_VERSION}/install.sh" | env UV_INSTALL_DIR=/bin sh

# uv uses XDG_CACHE_HOME/uv here. Mount its actual cache directory so
# Python downloads and wheel/build caches survive without entering image layers.
RUN --mount=type=secret,id=archivebox_build_proxy_env \
    --mount=type=secret,id=archivebox_build_proxy_ca,mode=0444 \
    --mount=type=secret,id=archivebox_build_proxy_apt,mode=0444 \
    --mount=type=secret,id=archivebox_build_proxy_wget,mode=0444 \
    --mount=type=cache,target=/opt/archivebox/lib/cache/uv,sharing=locked,id=uv-$TARGETARCH$TARGETVARIANT \
    if [ "$ARCHIVEBOX_BUILD_PROXY_REQUIRED" = 1 ]; then . /run/secrets/archivebox_build_proxy_env; fi \
    && echo "[+] UV Creating /venv using python ${PYTHON_VERSION} for ${TARGETPLATFORM}..." \
    && uv venv /venv --python "${PYTHON_VERSION}" \
    # Keep the interpreter and its bytecode in the same OCI layer. Bundled pip
    # and desktop GUI tooling do not need precompiled caches in this image.
    && STDLIB_DIR="$(/venv/bin/python -c 'import sysconfig; print(sysconfig.get_path("stdlib"))')" \
    && /venv/bin/python -m compileall --invalidation-mode checked-hash -q -x '/(site-packages|idlelib|tkinter|turtledemo)/' "$STDLIB_DIR" \
    && (which python3 && which uv && uv python find) | tee -a /VERSION.txt

########################################################################################################
FROM abx-dl-runtime-base AS abx-dl-install-context

# Installation uses manifests, plugin installer entrypoints and shared base
# utilities, not capture hooks.
# Derive this package tree in a separate stage: BuildKit compares its output
# files, so editing an excluded hook does not invalidate the tool installation.
# Keep all abx-dl, abxpkg and abxbus code: any installer/provider change must
# invalidate installation. Only temporary package metadata is canonicalized;
# the finished image installs the original source and exact metadata below.
RUN --mount=type=bind,from=abxbus,source=.,target=/input/abxbus \
    --mount=type=bind,from=abxpkg,source=.,target=/input/abxpkg \
    --mount=type=bind,from=abx-plugins,source=.,target=/input/abx-plugins \
    --mount=type=bind,source=.,target=/input/abx-dl \
    /venv/bin/python3 - <<'PYTHON'
from pathlib import Path
import re
import shutil

packages = {"abxbus": "abxbus", "abxpkg": "abxpkg", "abx-plugins": "abx_plugins", "abx-dl": "abx_dl"}
for name, module in packages.items():
    source = Path("/input") / name
    target = Path("/src") / name
    target.mkdir(parents=True)
    metadata = (source / "pyproject.toml").read_text()
    metadata = re.sub(r'(?m)^version = "[^"\n]+"', 'version = "0.0.0"', metadata, count=1)
    metadata = re.sub(r'(?m)^current_version = "[^"\n]+"', 'current_version = "0.0.0"', metadata)
    metadata = re.sub(r'"(abxbus|abxpkg|abx-plugins|abx-dl)==[^"\n]+"', r'"\1==0.0.0"', metadata)
    (target / "pyproject.toml").write_text(metadata)
    # Package descriptions do not influence dependency installation.
    (target / "README.md").write_text("")
    shutil.copy2(source / "LICENSE", target / "LICENSE")
    # Wheel metadata generation is part of installation, so its build hook
    # must accompany the provider sources in this temporary package tree.
    build_hook = source / "hatch_build.py"
    if build_hook.is_file():
        shutil.copy2(build_hook, target / build_hook.name)
    if name != "abx-plugins":
        shutil.copytree(source / module, target / module, ignore=shutil.ignore_patterns("__pycache__", "*.pyc"))
        continue
    (target / module / "plugins").mkdir(parents=True)
    for relative in ("__init__.py", "plugins/__init__.py"):
        shutil.copy2(source / module / relative, target / module / relative)
    shutil.copytree(source / module / "plugins/base", target / module / "plugins/base", ignore=shutil.ignore_patterns("__pycache__", "*.pyc"))
    for manifest in sorted((source / module / "plugins").glob("*/config.json")):
        destination = target / module / manifest.relative_to(source / module)
        destination.parent.mkdir(exist_ok=True)
        shutil.copy2(manifest, destination)
        for installer in sorted(manifest.parent.glob("install_*.py")):
            shutil.copy2(installer, destination.parent / installer.name)
PYTHON

FROM abx-dl-runtime-base AS abx-dl-builder

WORKDIR /src/abx-dl
COPY --from=abx-dl-install-context /src /src
RUN --mount=type=secret,id=archivebox_build_proxy_env \
    --mount=type=secret,id=archivebox_build_proxy_ca,mode=0444 \
    --mount=type=secret,id=archivebox_build_proxy_apt,mode=0444 \
    --mount=type=secret,id=archivebox_build_proxy_wget,mode=0444 \
    --mount=type=cache,target=/opt/archivebox/lib/cache/uv,sharing=locked,id=uv-$TARGETARCH$TARGETVARIANT \
    if [ "$ARCHIVEBOX_BUILD_PROXY_REQUIRED" = 1 ]; then . /run/secrets/archivebox_build_proxy_env; fi \
    && echo "[+] UV Installing external Python dependencies from local package metadata..." \
    && /venv/bin/python3 -c 'import re, tomllib; paths = ["/src/abxbus/pyproject.toml", "/src/abxpkg/pyproject.toml", "/src/abx-plugins/pyproject.toml", "/src/abx-dl/pyproject.toml"]; skip = {"abxbus", "abxpkg", "abx-plugins", "abx-dl"}; deps = []; [deps.extend(tomllib.load(open(path, "rb"))["project"].get("dependencies", [])) for path in paths]; seen = set(); print("\n".join(dep for dep in deps if (name := re.split(r"[<>=!~;\\[]", dep, 1)[0].strip().lower()) not in skip and not (dep in seen or seen.add(dep))))' > /tmp/abx-dl-requirements.txt \
    && uv pip install --refresh -r /tmp/abx-dl-requirements.txt

RUN --mount=type=secret,id=archivebox_build_proxy_env \
    --mount=type=secret,id=archivebox_build_proxy_ca,mode=0444 \
    --mount=type=secret,id=archivebox_build_proxy_apt,mode=0444 \
    --mount=type=secret,id=archivebox_build_proxy_wget,mode=0444 \
    --mount=type=cache,target=/opt/archivebox/lib/cache/uv,sharing=locked,id=uv-$TARGETARCH$TARGETVARIANT \
    if [ "$ARCHIVEBOX_BUILD_PROXY_REQUIRED" = 1 ]; then . /run/secrets/archivebox_build_proxy_env; fi \
    && echo "[*] Installing local abxbus/abxpkg/abx-plugins/abx-dl Python source code..." \
    && uv pip install --no-deps /src/abxbus /src/abxpkg /src/abx-plugins /src/abx-dl \
    && /usr/bin/uv pip show abx-dl | tee -a /VERSION.txt \
    && rm -f /venv/bin/uv /venv/bin/uvx \
    && rm -rf /venv/lib/python3.*/site-packages/pip* /venv/lib/python3.*/site-packages/setuptools* /venv/lib/python3.*/site-packages/wheel* /venv/bin/pip /venv/bin/pip3 /venv/bin/pip3.* /venv/bin/wheel \
    && (which abx-dl && abx-dl --version) | tee -a /VERSION.txt

# Install complete packages with their original versions, requirements, hooks,
# and wheel RECORDs. This stage shares installed external Python dependencies,
# but its source changes cannot invalidate the temporary installer above.
FROM abx-dl-builder AS abx-dl-packages
RUN --mount=type=secret,id=archivebox_build_proxy_env \
    --mount=type=secret,id=archivebox_build_proxy_ca,mode=0444 \
    --mount=type=secret,id=archivebox_build_proxy_apt,mode=0444 \
    --mount=type=secret,id=archivebox_build_proxy_wget,mode=0444 \
    --mount=type=cache,target=/opt/archivebox/lib/cache/uv,sharing=locked,id=uv-$TARGETARCH$TARGETVARIANT \
    --mount=type=bind,from=abxbus,source=.,target=/input/abxbus,rw \
    --mount=type=bind,from=abxpkg,source=.,target=/input/abxpkg,rw \
    --mount=type=bind,from=abx-plugins,source=.,target=/input/abx-plugins,rw \
    --mount=type=bind,source=.,target=/input/abx-dl,rw \
    if [ "$ARCHIVEBOX_BUILD_PROXY_REQUIRED" = 1 ]; then . /run/secrets/archivebox_build_proxy_env; fi \
    && uv pip install --no-deps --reinstall /input/abxbus /input/abxpkg /input/abx-plugins /input/abx-dl \
    && rm -f /venv/bin/uv /venv/bin/uvx \
    && rm -rf /venv/lib/python3.*/site-packages/pip* /venv/lib/python3.*/site-packages/setuptools* /venv/lib/python3.*/site-packages/wheel* /venv/bin/pip /venv/bin/pip3 /venv/bin/pip3.* /venv/bin/wheel \
    # Put package source and checked-hash bytecode in the same compressed layer.
    && PURELIB_DIR="$(/venv/bin/python -c 'import sysconfig; print(sysconfig.get_path("purelib"))')" \
    && /venv/bin/python -m compileall --invalidation-mode checked-hash -q "$PURELIB_DIR"

########################################################################################################
FROM abx-dl-runtime-base

RUN echo "[*] Setting up $ARCHIVEBOX_USER user uid=${DEFAULT_ARCHIVEBOX_UID}..." \
    && groupadd --system "$ARCHIVEBOX_USER" \
    && useradd --system --create-home --gid "$ARCHIVEBOX_USER" --groups audio,video "$ARCHIVEBOX_USER" \
    && usermod -u "$DEFAULT_ARCHIVEBOX_UID" "$ARCHIVEBOX_USER" \
    && groupmod -g "$DEFAULT_ARCHIVEBOX_GID" "$ARCHIVEBOX_USER" \
    && install -d -o "$DEFAULT_ARCHIVEBOX_UID" -g "$DEFAULT_ARCHIVEBOX_GID" "$DATA_DIR" "$CONFIG_DIR" "$ABXPKG_LIB_DIR" \
    && echo "ARCHIVEBOX_USER=$ARCHIVEBOX_USER ARCHIVEBOX_UID=$(id -u "$ARCHIVEBOX_USER") ARCHIVEBOX_GID=$(id -g "$ARCHIVEBOX_USER")" | tee -a /VERSION.txt

# abxpkg fingerprints use the timestamp precision preserved by OCI exports;
# leave installed file timestamps intact to avoid unnecessary layer copy-up.
# This one scratch mount intentionally backs HOME,
# XDG_CACHE_HOME, and ABXPKG_TMP_CACHE_DIR: package managers disagree about
# cache locations, and leaving XDG pointed at /opt would silently bake their
# downloads into the runtime image despite the BuildKit mount. Installed tools
# and abxpkg's derived state remain under ABXPKG_LIB_DIR; only disposable
# download state goes into this mount. After cleanup, the last in-layer install
# uses the real runtime cache path once so uv may seed its tiny interpreter
# index; a strict size cap prevents package payloads from slipping back in.
# The installer venv is a build input, not a permanent image layer. Tool
# providers persist installations under ABXPKG_LIB_DIR or system package paths.
RUN --mount=type=secret,id=archivebox_build_proxy_env \
    --mount=type=secret,id=archivebox_build_proxy_ca,mode=0444 \
    --mount=type=secret,id=archivebox_build_proxy_apt,mode=0444 \
    --mount=type=secret,id=archivebox_build_proxy_wget,mode=0444 \
    --mount=type=bind,from=abx-dl-builder,source=/venv,target=/venv,rw \
    --mount=type=cache,target=/var/tmp/abxpkg-cache,sharing=locked,mode=1777,id=abxpkg-tmp-$TARGETARCH$TARGETVARIANT \
    if [ "$ARCHIVEBOX_BUILD_PROXY_REQUIRED" = 1 ]; then . /run/secrets/archivebox_build_proxy_env; fi \
    && echo "[+] Installing Chrome, then the complete downloader plugin catalog..." \
    && export HOME=/var/tmp/abxpkg-cache XDG_CACHE_HOME=/var/tmp/abxpkg-cache ABXPKG_TMP_CACHE_DIR=/var/tmp/abxpkg-cache \
    # Let uv compile each tool with its own interpreter during installation.
    # Wheels can include source for other Python versions that is never imported;
    # compileall's all-files success requirement rejects otherwise valid tools.
    # SOURCE_DATE_EPOCH selects checked-hash caches. Runtime writes stay off.
    && export UV_COMPILE_BYTECODE=true SOURCE_DATE_EPOCH=946684800 \
    && export ABX_DOCKER_PLUGINS="$(/venv/bin/python3 -c 'from abx_dl.catalog import PluginCatalog; print(" ".join(PluginCatalog.discover(runtime="abx-dl")))')" \
    # Apply native sharing before the first install, including Chrome's Node
    # dependencies. Later installs cannot deduplicate an existing copied tree.
    && export UV_LINK_MODE=hardlink npm_config_package_import_method=hardlink \
    && abx-dl install chrome \
    # Explicit names install every downloader plugin, including disabled opt-ins.
    # Keep package caches on this layer's filesystem until installs finish.
    && abx-dl install --debug $ABX_DOCKER_PLUGINS \
    # Wheels and native addons may ship compiler debug data (curl-cffi adds 32 MiB).
    # Remove debug data and addon-local symbols before fingerprints and OCI export.
    && strip_lib=/tmp/abx-dl-strip \
    && ABXPKG_NO_CACHE=True abxpkg env --install --binproviders=env,apt --lib="$strip_lib" --overrides='{"apt":{"install_args":["binutils"]}}' strip >/dev/null \
    # pnpm packages may bundle addons for other CPUs alongside their declared
    # platform dependencies. Keep every ELF matching this image's Node runtime.
    && node_machine="$(readelf -h /opt/node/bin/node | sed -n 's/.*Machine: *//p')" \
    && test -n "$node_machine" \
    && find "$ABXPKG_LIB_DIR/pnpm" -type f -name '*.node' -print0 > /tmp/abx-dl-node-addons \
    && while IFS= read -r -d '' native_addon; do \
        magic=''; \
        if IFS= read -r -N 4 magic < "$native_addon" && [[ "$magic" == $'\x7fELF' ]]; then \
            addon_machine="$(readelf -h "$native_addon" | sed -n 's/.*Machine: *//p')"; \
            test -n "$addon_machine" || exit 1; \
            if [[ "$addon_machine" != "$node_machine" ]]; then \
                rm "$native_addon"; \
            else \
                "$strip_lib/env/bin/strip" --strip-unneeded "$native_addon" || exit $?; \
            fi; \
        fi; \
    done < /tmp/abx-dl-node-addons \
    && find "$ABXPKG_LIB_DIR/uv" -type f -name '*.so*' -print0 > /tmp/abx-dl-native-libraries \
    && while IFS= read -r -d '' native_library; do \
        magic=''; \
        if IFS= read -r -N 4 magic < "$native_library" && [[ "$magic" == $'\x7fELF' ]]; then \
            "$strip_lib/env/bin/strip" --strip-debug "$native_library" || exit $?; \
        fi; \
    done < /tmp/abx-dl-native-libraries \
    && abxpkg run --binproviders=env --lib="$strip_lib" apt-get purge -y binutils \
    && abxpkg run --binproviders=env --lib="$strip_lib" apt-get autoremove -y \
    && rm -rf "$strip_lib" /tmp/abx-dl-native-libraries /tmp/abx-dl-node-addons \
    # The locked provider still predates abxpkg's libc-selection fix. Retain
    # this cleanup until the normal dependency cascade reaches 1.13.89.
    && find "$ABXPKG_LIB_DIR/pnpm/packages/claudecode/node_modules" -type l -name 'claude-code-linux-*-musl' -delete \
    && find "$ABXPKG_LIB_DIR/pnpm/packages/claudecode/node_modules/.pnpm" -maxdepth 1 -type d -name '@anthropic-ai+claude-code-linux-*-musl@*' -exec rm -rf {} + \
    # Some upstream distributions include identical compiled assets at multiple
    # paths. Retain every path and byte, sharing their immutable file contents.
    && hardlink --ignore-time --respect-xattrs --include '\.(so(\.[0-9]+)*|wasm)$' "$ABXPKG_LIB_DIR" \
    && hardlink --respect-xattrs --include '^/usr/(bin|lib/git-core)/(git|git-shell|scalar)$' /usr/bin /usr/lib/git-core \
    && rm -rf /usr/lib/*-linux-gnu/dri /usr/lib/*-linux-gnu/libLLVM*.so* /usr/lib/*-linux-gnu/libz3.so.* \
    && rm -rf /usr/share/icons /usr/share/doc /usr/share/man /usr/share/bash-completion /usr/share/zsh /usr/share/info /usr/share/lintian /usr/share/bug \
    && install -d -m 755 /usr/share/man/man1 \
    && rm -f /usr/lib/jvm/java-*-openjdk-*/lib/server/classes*.jsa \
    && find "$ABXPKG_LIB_DIR" \( ! -user "$DEFAULT_ARCHIVEBOX_UID" -o ! -group "$DEFAULT_ARCHIVEBOX_GID" \) -exec chown -h "$DEFAULT_ARCHIVEBOX_UID:$DEFAULT_ARCHIVEBOX_GID" {} + \
    && env HOME=/home/archivebox XDG_CACHE_HOME=/var/tmp/abxpkg-cache setpriv --reuid="$ARCHIVEBOX_USER" --regid="$ARCHIVEBOX_USER" --init-groups abx-dl install $ABX_DOCKER_PLUGINS \
    # Execution plans from root provisioning cannot serve the runtime user.
    # Discard only those plans; keep valid runtime plans and binary provenance.
    # uv must use that user's writable cache, not root's installation cache.
    && env HOME=/home/archivebox XDG_CACHE_HOME="$ABXPKG_LIB_DIR/cache" \
        setpriv --reuid="$ARCHIVEBOX_USER" --regid="$ARCHIVEBOX_USER" --init-groups \
        /usr/bin/uv run --no-project python -c 'import os; from pathlib import Path; from abxpkg.config import load_derived_cache, save_derived_cache; path = Path(os.environ["ABXPKG_LIB_DIR"]) / "env/derived.env"; records = load_derived_cache(path); [record.update(request_exec_projections={key: projection for key, projection in record["request_exec_projections"].items() if projection["validation"]["euid"] == os.geteuid()}) for record in records.values() if "request_exec_projections" in record]; save_derived_cache(path, records)' \
    && find "$ABXPKG_LIB_DIR/cache" -mindepth 1 -maxdepth 1 -exec rm -rf {} + \
    && env -u ABXPKG_TMP_CACHE_DIR HOME=/home/archivebox XDG_CACHE_HOME="$ABXPKG_LIB_DIR/cache" setpriv --reuid="$ARCHIVEBOX_USER" --regid="$ARCHIVEBOX_USER" --init-groups abx-dl install $ABX_DOCKER_PLUGINS \
    && CACHE_BYTES="$(du -sb "$ABXPKG_LIB_DIR/cache" | cut -f1)" \
    && (( CACHE_BYTES < 1048576 )) \
    && rm -rf /var/lib/apt/lists/* /tmp/*

# Copy the full venv only once, after the tool layer. Capture source and its
# bytecode can now change without rebuilding or redownloading installed tools.
COPY --from=abx-dl-packages /venv /venv
COPY --chown=root:root --chmod=755 bin/docker_entrypoint.sh /usr/local/bin/abx-dl-docker-entrypoint
# Existing callers may pass exact source versions. Validate rather than rewrite
# installed metadata: wheels retain their real Requires-Dist and RECORD fields.
ARG ABXBUS_VERSION
ARG DIST_ABXPKG_VERSION
ARG ABX_PLUGINS_VERSION
ARG ABX_DL_VERSION
ARG ABX_DL_COMMIT_HASH=""
RUN /venv/bin/python - <<'PYTHON'
import os
from importlib.metadata import version
for name, key in (("abxbus", "ABXBUS_VERSION"), ("abxpkg", "DIST_ABXPKG_VERSION"), ("abx-plugins", "ABX_PLUGINS_VERSION"), ("abx-dl", "ABX_DL_VERSION")):
    expected = os.environ.get(key)
    if expected and version(name) != expected:
        raise SystemExit(f"{name}: expected {expected}, installed {version(name)}")
PYTHON
# Metadata inspection runs as root after runtime ownership is finalized. Do not
# let uv create a root-owned cache that the runtime user cannot open for writes.
RUN /usr/bin/uv --no-cache pip show abx-dl | tee -a /VERSION.txt \
    && if [[ "$ABX_DL_COMMIT_HASH" =~ ^[0-9a-fA-F]{40}$ ]]; then echo "COMMIT_HASH=$ABX_DL_COMMIT_HASH" | tee -a /VERSION.txt; fi

# The diagnostics below do not install binaries, but they exercise both
# check-mode and install-mode projections, whose derived cache shapes differ.
# Stabilize once after all checks and only then take the baseline hash. The
# final install is intentional and must not be removed as redundant: with
# networking disabled, both abxpkg's derived records and uv's small runtime
# index must remain byte-for-byte unchanged. If it repairs metadata or attempts
# an install, the image build fails.
RUN --network=none export ABX_DOCKER_PLUGINS="$(/venv/bin/python3 -c 'from abx_dl.catalog import PluginCatalog; print(" ".join(PluginCatalog.discover(runtime="abx-dl")))')" \
    && env -u ABXPKG_TMP_CACHE_DIR HOME=/home/archivebox \
    setpriv --reuid="$ARCHIVEBOX_USER" --regid="$ARCHIVEBOX_USER" --init-groups \
    bash -c '(echo -e "\n\n[+] abx-dl runtime versions" \
        && abx-dl version \
        && test -f "$(/venv/bin/python -c "import json; print(json.__cached__)")" \
        && test -f "$(/venv/bin/python -c "import abxpkg.cli; print(abxpkg.cli.__cached__)")" \
        && test -f "$(/venv/bin/python -c "import pydantic; print(pydantic.__cached__)")" \
        && abxpkg load /opt/node/bin/node \
        && abxpkg load /venv/bin/python3 \
        && abx-dl plugins \
        && abxpkg load rg \
        && abxpkg load --binproviders=env --min-version=11.0.0 java \
        && abxpkg run --binproviders=uv opendataloader-pdf --help \
        && abxpkg run --binproviders=uv papers-dl --help \
        && "$ABXPKG_LIB_DIR/pnpm/packages/claudecode/node_modules/.bin/claude" --version \
        && /venv/bin/python3 -c "import os, subprocess; from pathlib import Path; from abx_plugins.plugins import opencode; from abx_plugins.plugins.base.utils import load_required_binary_from_config; binary = load_required_binary_from_config(\"opencode\", Path(opencode.__file__).with_name(\"config.json\"), install=False); path = Path(binary.loaded_abspath); assert path.resolve().is_relative_to(Path(os.environ[\"ABXPKG_LIB_DIR\"]).resolve()), path; subprocess.run([str(path), \"--version\"], check=True)" \
        && ! command -v gcc \
        && ! command -v g++ \
        && ! command -v make \
        && ! command -v cargo \
        && ! command -v sonic \
        && ! command -v supervisord \
        && abx-dl install $ABX_DOCKER_PLUGINS \
        && /usr/bin/uv run --no-project python -c "import abx_dl, abxpkg" \
        && (find "$ABXPKG_LIB_DIR" -name derived.env -type f -exec sha256sum {} +; find "$XDG_CACHE_HOME" -type f -exec sha256sum {} +) | sort > /tmp/cache-before \
        && abx-dl install $ABX_DOCKER_PLUGINS \
        && (find "$ABXPKG_LIB_DIR" -name derived.env -type f -exec sha256sum {} +; find "$XDG_CACHE_HOME" -type f -exec sha256sum {} +) | sort > /tmp/cache-after \
        && diff -u /tmp/cache-before /tmp/cache-after \
        && rm -f /tmp/cache-before /tmp/cache-after \
        && echo -e "\n\n[√] Finished abx-dl Docker build successfully." \
        && echo -e "BUILD_END_TIME=$(date +"%Y-%m-%d %H:%M:%S %s")\n\n" \
        )' | tee -a /VERSION.txt

# Plugin constraints must reuse the supplied runtime. A second executable means
# a provider installed another Node version instead of projecting /opt/node.
RUN --network=none node_files="$(find /opt /usr /venv /home /root -type f -name node -executable -print)" \
    && printf '%s\n' "$node_files" \
    && test "$node_files" = /opt/node/bin/node \
    && test "$(node -p 'process.versions.node.split(".")[0]')" = "${NODE_VERSION%%.*}" \
    && test "$(readlink -f "$ABXPKG_LIB_DIR/env/bin/node")" = /opt/node/bin/node

# Plugin installation projects this default into the cached hook environment.
# Export it for direct hook invocations so they can reuse that projection.
ENV NODE_BINARY=node

WORKDIR /out
# Do not declare /data/personas: an anonymous nested volume hides personas in
# ArchiveBox's documented bind mount of the parent /data collection directory.
VOLUME ["/out"]
ENTRYPOINT ["dumb-init", "--", "abx-dl-docker-entrypoint"]
CMD ["--help"]
