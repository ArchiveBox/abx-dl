"""Recompress a local BuildKit cache before the final build generates provenance."""

from hashlib import file_digest, sha256
import json
from pathlib import Path
import sys

# The package supports older Python versions. Only the CI compressor needs 3.14.
if sys.version_info >= (3, 14):
    from compression import zstd
else:
    raise SystemExit("Docker layer compression requires Python 3.14 or later")


def compress_layer(path: Path, diff_id: str) -> Path:
    with path.open("rb") as source:
        # BuildKit streams new layers without a pledged size. Reuse native
        # frames from the previous release instead of recompressing them.
        if zstd.get_frame_info(source.read(18)).decompressed_size is not None:
            return path

    # Bound memory even for the multi-GiB browser layer. Counting first lets
    # zstd record the exact content size without buffering the tar in RAM.
    with zstd.open(path) as source:
        size = sum(len(chunk) for chunk in iter(lambda: source.read(1024 * 1024), b""))
    parameter = zstd.CompressionParameter
    # Level 19 spent over eight minutes on the amd64 tool layer alone.
    # Level 12 keeps long-distance matches across the browser and native
    # tools while avoiding the expensive optimal parser on multi-GiB input.
    encoder = zstd.ZstdCompressor(
        options={
            parameter.compression_level: 12,
            parameter.window_log: 25,
            parameter.enable_long_distance_matching: 1,
            parameter.nb_workers: 4,
            parameter.checksum_flag: 1,
        },
    )
    encoder.set_pledged_input_size(size)
    candidate = path.with_suffix(".zst")
    with zstd.open(path) as source, candidate.open("wb") as output:
        while chunk := source.read(1024 * 1024):
            output.write(encoder.compress(chunk))
        output.write(encoder.flush())
    with zstd.open(candidate) as check:
        if "sha256:" + file_digest(check, "sha256").hexdigest() != diff_id:
            raise ValueError(f"Recompression changed the uncompressed layer {diff_id}")
    if candidate.stat().st_size >= path.stat().st_size:
        candidate.unlink()
        return path
    with candidate.open("rb") as compressed:
        digest = file_digest(compressed, "sha256").hexdigest()
    print(f"{diff_id}: {path.stat().st_size} -> {candidate.stat().st_size} bytes", flush=True)
    return candidate.replace(path.with_name(digest))


def main(cache: Path) -> None:
    blobs = cache / "blobs/sha256"

    def read(descriptor: dict) -> dict:
        return json.loads((blobs / descriptor["digest"].removeprefix("sha256:")).read_bytes())

    def write(descriptor: dict, data: dict) -> None:
        content = json.dumps(data, separators=(",", ":")).encode()
        digest = sha256(content).hexdigest()
        (blobs / digest).write_bytes(content)
        descriptor.update(digest=f"sha256:{digest}", size=len(content))

    index = json.loads((cache / "index.json").read_bytes())
    (descriptor,) = index["manifests"]
    manifest = read(descriptor)
    config = read(manifest["config"])
    replacements = {}
    for layer in manifest["layers"]:
        if layer["size"] < 1024 * 1024 or not layer["mediaType"].endswith("+zstd"):
            continue
        old = layer["digest"]
        path = compress_layer(blobs / old.removeprefix("sha256:"), layer["annotations"]["containerd.io/uncompressed"])
        layer.update(digest=f"sha256:{path.name}", size=path.stat().st_size)
        replacements[old] = layer["digest"]

    # Cache records refer to compressed blobs, while layer order, filesystem
    # hashes and build instructions must remain exactly as BuildKit wrote them.
    for entry in config["layers"]:
        entry["blob"] = replacements.get(entry["blob"], entry["blob"])
    write(manifest["config"], config)
    write(descriptor, manifest)
    (cache / "index.json").write_text(json.dumps(index))


if __name__ == "__main__":
    main(Path(sys.argv[1]))
