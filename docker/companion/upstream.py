"""Extract only the pinned OpenAI transport and its distribution notices."""
import hashlib
import io
import json
import platform
import ssl
import urllib.request
import zipfile
from pathlib import Path

if platform.machine() != "x86_64":
    raise SystemExit("Companion currently ships the Linux amd64 client only")

pin = json.loads(Path("companion-upstream-pin.json").read_text())
release = f"tunnel-client-{pin['version']}-linux-amd64"
url = f"https://github.com/openai/tunnel-client/releases/download/{pin['version']}/{release}.zip"
if pin["archive_url"] != url:
    raise SystemExit("unexpected upstream release URL")

context = ssl.create_default_context()
extra_ca = Path("/run/secrets/build_ca")
if extra_ca.exists():
    context.load_verify_locations(cafile=extra_ca)
with urllib.request.urlopen(url, timeout=120, context=context) as response:
    archive = response.read()
if hashlib.sha256(archive).hexdigest() != pin["archive_sha256"]:
    raise SystemExit("upstream archive digest mismatch")

with zipfile.ZipFile(io.BytesIO(archive)) as source:
    executable = source.read("tunnel-client")
    if hashlib.sha256(executable).hexdigest() != pin["executable_sha256"]:
        raise SystemExit("upstream executable digest mismatch")
    dest = Path("/payload")
    (dest / "bin").mkdir(parents=True)
    (dest / "bin/tunnel-client").write_bytes(executable)
    notices = dest / "licenses/openai"
    notices.mkdir(parents=True)
    for name in ("LICENSE", "NOTICE", f"{release}-licenses.txt", f"{release}.spdx.json"):
        (notices / name).write_bytes(source.read(name))
