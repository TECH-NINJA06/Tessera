"""Print the top-level atoms of an MP4/MOV file and where `moov` sits.

E4 needs files whose index (moov) is at the end; this confirms it without
reading the media payload.
"""
import struct
import sys


def atoms(path):
    out = []
    with open(path, "rb") as f:
        f.seek(0, 2)
        end = f.tell()
        pos = 0
        while pos < end:
            f.seek(pos)
            hdr = f.read(8)
            if len(hdr) < 8:
                break
            size, kind = struct.unpack(">I4s", hdr)
            if size == 1:
                size = struct.unpack(">Q", f.read(8))[0]
            elif size == 0:
                size = end - pos
            out.append((kind.decode("latin-1"), pos, size))
            pos += size
    return out, end


if __name__ == "__main__":
    for path in sys.argv[1:]:
        found, end = atoms(path)
        print(path)
        for kind, pos, size in found:
            print(f"  {kind}  offset {pos:>14,}  size {size:>14,}")
        moov = [a for a in found if a[0] == "moov"]
        if moov:
            kind, pos, size = moov[0]
            where = "END" if pos + size == end else ("START" if pos < 1024 else "MIDDLE")
            print(f"  -> moov at {where} ({100 * pos / end:.2f}% into file), {size:,} bytes")
