"""Explicit native destination parsing; no implicit broadcast."""
import re

def parse_destination(address: str) -> tuple[str, int]:
    if re.fullmatch(r"node:![0-9a-fA-F]{8}", address):
        return address[5:], 0
    if re.fullmatch(r"channel:[0-7]", address):
        return "^all", int(address[-1])
    raise ValueError("expected node:!xxxxxxxx or channel:0 through channel:7")
