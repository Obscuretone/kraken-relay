#!/usr/bin/env python3
"""Reproduce the browser assets and notices with npm ci --ignore-scripts in this folder."""
import argparse
import json
from pathlib import Path
import re
import subprocess
import tempfile

HERE = Path(__file__).resolve().parent
ROOT = HERE.parents[1]
WEB = ROOT / "web/sync"
DEPS = HERE / "node_modules"
FRAME = ROOT / "engine/proto/kraken/sync/v1/frame.proto"


def notices(packages):
    out = ["# Third-party web assets", "The following notices accompany the packaged JavaScript. "
           "The Rust dependencies are recorded in Cargo.lock. See engine/vendor/syntect for the patched dependency."]
    for name in sorted(packages):
        package = DEPS / name
        meta = json.loads((package / "package.json").read_text())
        out.append(f"## {name} {meta['version']}")
        files = [f for f in sorted(package.iterdir()) if re.match(r"^(license|notice|copying)", f.name, re.I)]
        if not files:
            raise SystemExit(f"Missing license for {name}.")
        out.extend("~~~~text\n" + f.read_text().rstrip() + "\n~~~~" for f in files)
    return "\n\n".join(out) + "\n"


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--write", action="store_true", help="Replace generated files instead of comparing them")
    args = parser.parse_args()
    if not FRAME.is_file() or not (DEPS / ".bin/pbjs").exists():
        raise SystemExit("Initialize the server submodule and run npm ci --ignore-scripts in tools/wire.")
    with tempfile.TemporaryDirectory(dir=HERE) as tmp:
        work = Path(tmp)
        (work / "protobuf-codec.mjs").write_bytes((WEB / "protobuf-codec.mjs").read_bytes())
        subprocess.run([DEPS / ".bin/pbjs", "-t", "static-module", "-w", "es6", "--keep-case",
                        "-o", "protobuf-schema.generated.mjs", FRAME], cwd=work, check=True)
        subprocess.run([DEPS / ".bin/esbuild", "protobuf-codec.mjs", "--bundle", "--format=esm",
                        "--minify", "--legal-comments=inline", "--metafile=inputs.json",
                        "--outfile=protobuf.mjs"], cwd=work, check=True)
        inputs = json.loads((work / "inputs.json").read_text())["inputs"]
        packages = {key.split("node_modules/")[-1].split("/")[0] for key in inputs if "node_modules/" in key}
        if packages != {"long", "protobufjs"}:
            raise SystemExit("Unexpected Protobuf dependencies. Review the licenses before proceeding.")
        md = DEPS / "markdown-it"
        dependencies = json.loads((md / "package.json").read_text())["dependencies"]
        packages.update({"markdown-it", *dependencies})
        markdown = "/*!\n" + (md / "LICENSE").read_text().rstrip() + "\n*/\n"
        markdown += (md / "dist/markdown-it.min.js").read_text().split("//# sourceMappingURL")[0].rstrip() + "\n"
        assets = {WEB / "protobuf.mjs": (work / "protobuf.mjs").read_bytes(),
                  WEB / "markdown-it.mjs": markdown.encode(),
                  ROOT / "THIRD_PARTY_NOTICES.md": notices(packages).encode()}
        for path, data in assets.items():
            if args.write:
                path.write_bytes(data)
            if not path.is_file() or path.read_bytes() != data:
                raise SystemExit(f"Rebuild and review {path.name} with --write.")
            print("PASS ", path.name)


if __name__ == "__main__":
    main()
