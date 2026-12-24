import argparse
import struct
import sys
from typing import Iterator, Tuple

from protocol.header import HEADER_SIZE, MsgType, ProtocolError, ReceiptStatus, unpack_health
from protocol.messages import decode_message

Record = Tuple[float, str, int, str, int, bytes]


def _strip_link(linktype: int, data: bytes):
    if linktype == 1:
        if len(data) < 14:
            return None
        et, off = struct.unpack("!H", data[12:14])[0], 14
        while et in (0x8100, 0x88A8) and len(data) >= off + 4:
            et, off = struct.unpack("!H", data[off + 2:off + 4])[0], off + 4
        return data[off:] if et == 0x0800 else None
    if linktype == 0:
        fam = struct.unpack("<I", data[:4])[0] if len(data) >= 4 else 0
        return data[4:] if fam == 2 else None
    if linktype == 108:
        fam = struct.unpack("!I", data[:4])[0] if len(data) >= 4 else 0
        return data[4:] if fam == 2 else None
    if linktype == 113:
        if len(data) < 16:
            return None
        return data[16:] if struct.unpack("!H", data[14:16])[0] == 0x0800 else None
    if linktype in (12, 101):
        return data
    return None


def _udp_from_ip(ip: bytes):
    if len(ip) < 20 or ip[0] >> 4 != 4:
        return None
    ihl = (ip[0] & 0x0F) * 4
    if ip[9] != 17 or len(ip) < ihl + 8:
        return None
    sport, dport, ulen = struct.unpack("!HHH", ip[ihl:ihl + 6])
    payload = ip[ihl + 8:ihl + ulen] if ulen >= 8 else ip[ihl + 8:]
    ipstr = lambda b: ".".join(str(x) for x in b)
    return ipstr(ip[12:16]), sport, ipstr(ip[16:20]), dport, payload


def read_capture(path: str) -> Iterator[Record]:
    with open(path, "rb") as fh:
        raw = fh.read()
    magic = raw[:4]
    if magic == b"\x0a\x0d\x0d\x0a":
        yield from _read_pcapng(raw)
        return
    table = {b"\xd4\xc3\xb2\xa1": ("<", 1e-6), b"\xa1\xb2\xc3\xd4": (">", 1e-6),
             b"\x4d\x3c\xb2\xa1": ("<", 1e-9), b"\xa1\xb2\x3c\x4d": (">", 1e-9)}
    if magic not in table:
        raise ValueError("not a pcap/pcapng file")
    end, unit = table[magic]
    linktype = struct.unpack(end + "I", raw[20:24])[0]
    pos = 24
    while pos + 16 <= len(raw):
        sec, frac, incl, _orig = struct.unpack(end + "IIII", raw[pos:pos + 16])
        frame = raw[pos + 16:pos + 16 + incl]
        pos += 16 + incl
        rec = _record(sec + frac * unit, linktype, frame)
        if rec:
            yield rec


def _read_pcapng(raw: bytes) -> Iterator[Record]:
    end, pos, ifaces = "<", 0, []
    while pos + 12 <= len(raw):
        if raw[pos:pos + 4] == b"\x0a\x0d\x0d\x0a":
            end = "<" if raw[pos + 8:pos + 12] == b"\x4d\x3c\x2b\x1a" else ">"
            ifaces = []
        btype, blen = struct.unpack(end + "II", raw[pos:pos + 8])
        if blen < 12:
            break
        body = raw[pos + 8:pos + blen - 4]
        if btype == 1:
            linktype = struct.unpack(end + "H", body[:2])[0]
            unit, o = 1e-6, 8
            while o + 4 <= len(body):
                code, olen = struct.unpack(end + "HH", body[o:o + 4])
                if code == 0:
                    break
                if code == 9 and olen >= 1:
                    v = body[o + 4]
                    unit = 10.0 ** -(v & 0x7F) if not v & 0x80 else 2.0 ** -(v & 0x7F)
                o += 4 + ((olen + 3) & ~3)
            ifaces.append((linktype, unit))
        elif btype == 6 and ifaces:
            iid, th, tl, cap, _orig = struct.unpack(end + "IIIII", body[:20])
            if iid < len(ifaces):
                linktype, unit = ifaces[iid]
                rec = _record(((th << 32) | tl) * unit, linktype, body[20:20 + cap])
                if rec:
                    yield rec
        pos += blen


def _record(ts: float, linktype: int, frame: bytes):
    ip = _strip_link(linktype, frame)
    udp = _udp_from_ip(ip) if ip else None
    return (ts,) + udp if udp else None


def describe(packet: bytes, verbose: bool = False) -> str:
    try:
        m = decode_message(packet)
    except ProtocolError as e:
        return f"INVALID ({type(e).__name__}: {e})"
    h = m.header
    line = h.summary()
    extra = []
    if h.flags & 1:
        extra.append("RETRANSMISSION")
    if h.msg_type == MsgType.HEARTBEAT:
        extra.append("health=" + ",".join(f"{k}={v}" for k, v in unpack_health(h.health).items()))
    if h.msg_type == MsgType.ACK_RESULT:
        try:
            extra.append("receipt=" + ReceiptStatus(h.receipt_status).name)
        except ValueError:
            extra.append(f"receipt={h.receipt_status}")
    if verbose and m.fields:
        extra.append(str(m.fields))
    return line + (("  [" + "; ".join(extra) + "]") if extra else "")


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(description="Decode FleetPulse-RJDAP packets")
    ap.add_argument("--hex", help="one packet as hex (spaces allowed)")
    ap.add_argument("--pcap", help="capture file (.pcap or .pcapng)")
    ap.add_argument("--port", type=int, help="only UDP packets with this src or dst port")
    ap.add_argument("--verbose", action="store_true", help="also print decoded payload fields")
    a = ap.parse_args(argv)

    if a.hex:
        print(describe(bytes.fromhex(a.hex.replace(" ", "")), a.verbose))
    elif a.pcap:
        t0, n, bad = None, 0, 0
        for ts, src, sp, dst, dp, payload in read_capture(a.pcap):
            if a.port and a.port not in (sp, dp):
                continue
            t0 = ts if t0 is None else t0
            text = describe(payload, a.verbose)
            n += 1
            bad += text.startswith("INVALID")
            print(f"{ts - t0:10.6f}s {src}:{sp} -> {dst}:{dp} {len(payload):>3}B  {text}")
        print(f"-- {n} UDP packets shown, {bad} not valid RJDAP", file=sys.stderr)
    else:
        for line in sys.stdin:
            line = line.strip()
            if line:
                print(describe(bytes.fromhex(line.replace(" ", "")), a.verbose))
    return 0


if __name__ == "__main__":
    sys.exit(main())
