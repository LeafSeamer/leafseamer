"""从固定的 IANA 紧凑源文件编译单次排期使用的 UTC 偏移区间。"""
import argparse
import calendar
from datetime import datetime, timezone
import hashlib
import json
import os
from pathlib import Path
import re
import subprocess
import tempfile


def offset_seconds(text):
    match = re.fullmatch(r"([+-])(\d\d)(\d\d)?(\d\d)?", text)
    if not match:
        raise ValueError("unexpected zdump offset: " + text)
    sign, h, m, s = match.groups()
    return (1 if sign == "+" else -1) * (3600 * int(h) + 60 * int(m or 0) + int(s or 0))


def compile_calendar(source):
    raw = source.read_bytes()
    checksum = hashlib.sha256(raw).hexdigest()
    if checksum != "adf7e5b6f7b7768d418d9e03fab049da56a905207c78b71ff6a51b8925fac550":
        raise ValueError("unexpected tzdata.zi digest")
    lines = [line.split() for line in raw.decode("utf-8").splitlines()]
    zones = sorted(line[1] for line in lines if line[:1] == ["Z"] and line[1] != "Factory")
    links = {line[2]: line[1] for line in lines if line[:1] == ["L"]}
    with tempfile.TemporaryDirectory() as tmp:
        subprocess.run(["zic", "-b", "fat", "-d", tmp, str(source)], check=True)
        listing = subprocess.check_output(
            ["zdump", "-i", "-c", "1968,2102", *(str(Path(tmp) / name) for name in zones)],
            env={**os.environ, "LC_ALL": "C"}, text=True)
    records = {}
    for line in listing.splitlines():
        if not line:
            continue
        if line.startswith('TZ="') and line.endswith('"'):
            name = Path(line[4:-1]).relative_to(tmp).as_posix()
            records[name] = []
            continue
        day, clock, offset, *_ = line.split("\t")
        seconds = offset_seconds(offset)
        if day == "-":
            records[name].append(seconds)
        elif records[name][-1] != seconds:
            # zdump -i 给出转换后本地时间及新偏移，由此还原转换瞬间。
            hour, minute, second = (clock.split(":") + ["00", "00"])[:3]
            wall = datetime.fromisoformat(f"{day}T{hour}:{minute}:{second}").replace(tzinfo=timezone.utc)
            records[name].extend([calendar.timegm(wall.utctimetuple()) - seconds, seconds])
    if set(records) != set(zones) or any(not row or row[1::2] != sorted(set(row[1::2])) for row in records.values()):
        raise ValueError("incomplete zone transitions")
    return {"format": "leafseamer.zone-offsets/1", "tzdb": "2026f", "source_sha256": checksum,
            "local_years": [1970, 2099], "zones": records, "aliases": links}


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("source", type=Path)
    parser.add_argument("output", type=Path)
    args = parser.parse_args()
    data = compile_calendar(args.source)
    args.output.write_bytes((json.dumps(data, sort_keys=True, separators=(",", ":")) + "\n").encode())
