#!/usr/bin/env python3
"""Looks whether the libraries really have the same settings, and prints what they have: ./check.py [settings]

It relays connections of each library over QUIC and WebTransport, and reads their first packets, which aren't secret: anybody on the way can read
what the subscriber says it accepts. It also reads the buffers of the sockets. The algorithm for congestion control can't be seen like this."""
import collections
import ctypes
import hashlib
import hmac
import os
import select
import socket
import subprocess
import sys
import time

from harness import EQUAL, LIBRARIES, SETTINGS, Programs

CIPHERS = {0x1301: "AES-128", 0x1302: "AES-256", 0x1303: "ChaCha20"}
INITIAL_SALT = bytes.fromhex("38762cf7f55934b34d179ae6a4c80cadccbb7f0a")  # RFC 9001, section 5.2
# RFC 9000, section 18.2
CONNECTION_WINDOW, STREAM_WINDOW, STREAMS = 0x04, 0x07, 0x09
QUIC_PARAMETERS = 0x39
LONG_HEADER = 0x80


def derive(secret, label, length):
    label = b"tls13 " + label
    return hmac.digest(secret, length.to_bytes(2, "big") + bytes([len(label)]) + label + b"\0\1", hashlib.sha256)[:length]


def aes(mode, key, data, *options):
    command = ["openssl", "enc", f"-aes-128-{mode}", "-nopad", "-K", key.hex(), *options]
    return subprocess.run(command, input=data, stdout=subprocess.PIPE, check=True).stdout


def number(data, place):
    """A number of variable length, and the place after it."""
    length = 1 << (data[place] >> 6)
    return int.from_bytes(data[place:place + length], "big") & ((1 << (8 * length - 2)) - 1), place + length


class Handshake:
    """What one side says in its first packets."""

    def __init__(self, connection_id, side):
        secret = derive(hmac.digest(INITIAL_SALT, connection_id, hashlib.sha256), side, 32)
        self._key, self._iv, self._mask_key = derive(secret, b"quic key", 16), derive(secret, b"quic iv", 12), derive(secret, b"quic hp", 16)
        self._parts = {}

    def read(self, datagram):
        place = 0
        while place < len(datagram) and datagram[place] & LONG_HEADER:
            start = place
            place += 5
            for _ in range(2):  # The connection IDs.
                place += 1 + datagram[place]
            if datagram[start] & 0x30:
                return  # What follows the first packets is secret.
            token, place = number(datagram, place)
            length, place = number(datagram, place + token)
            self._read_packet(datagram[start], datagram[place:place + length])
            place += length

    def _read_packet(self, first, packet):
        mask = aes("ecb", self._mask_key, packet[4:20])
        length = ((first ^ mask[0]) & 3) + 1
        packet_number = bytes(a ^ b for a, b in zip(packet[:length], mask[1:]))
        nonce = bytes(a ^ b for a, b in zip(self._iv, packet_number.rjust(12, b"\0")))
        frames = aes("ctr", self._key, packet[length:-16], "-iv", (nonce + b"\0\0\0\2").hex())
        place = 0
        while place < len(frames):
            kind, place = frames[place], place + 1
            if kind in (2, 3):  # ACK
                _, place = number(frames, place)
                _, place = number(frames, place)
                ranges, place = number(frames, place)
                for _ in range(1 + 2 * ranges + (3 if kind == 3 else 0)):
                    _, place = number(frames, place)
            elif kind == 6:  # CRYPTO
                offset, place = number(frames, place)
                size, place = number(frames, place)
                self._parts[offset] = frames[place:place + size]
                place += size
            elif kind > 1:  # Neither PADDING nor PING.
                return

    def _message(self):
        """The message from its session ID on, after the type, the length, the version and the random bytes."""
        message = b""
        for offset, part in sorted(self._parts.items()):
            message = message[:offset] + part
        return message[4 + 2 + 32:]

    def cipher(self):
        """The one that the server chose."""
        message = self._message()
        place = 1 + message[0]
        return CIPHERS[int.from_bytes(message[place:place + 2], "big")]

    def parameters(self):
        """The numbers that the client sends about QUIC."""
        message = self._message()
        place = 1 + message[0]
        place += 2 + int.from_bytes(message[place:place + 2], "big")
        place += 1 + message[place] + 2
        found = {}
        while place < len(message):
            kind, size = int.from_bytes(message[place:place + 2], "big"), int.from_bytes(message[place + 2:place + 4], "big")
            place += 4
            if kind == QUIC_PARAMETERS:
                inside, end = place, place + size
                while inside < end:
                    name, inside = number(message, inside)
                    length, inside = number(message, inside)
                    if length in (1, 2, 4, 8) and 1 << (message[inside] >> 6) == length:
                        found[name] = number(message, inside)[0]
                    inside += length
            place += size
        return found


def udp_buffers(process):
    """The smallest buffer for receiving and for sending of the program's UDP sockets, in bytes. It takes a copy of each socket to ask it."""
    system = ctypes.CDLL(None, use_errno=True)
    pidfd_open, pidfd_getfd = 434, 438
    handle = system.syscall(pidfd_open, process.pid, 0)
    found = []
    for name in os.listdir(f"/proc/{process.pid}/fd"):
        try:
            if not os.readlink(f"/proc/{process.pid}/fd/{name}").startswith("socket:"):
                continue
        except FileNotFoundError:
            continue
        copy = system.syscall(pidfd_getfd, handle, int(name), 0)
        if copy < 0:
            raise OSError(ctypes.get_errno(), "The sockets can't be read.")
        with socket.socket(fileno=copy) as udp:
            if udp.type == socket.SOCK_DGRAM and udp.family in (socket.AF_INET, socket.AF_INET6) and udp.getsockname()[1]:
                found.append((udp.getsockopt(socket.SOL_SOCKET, socket.SO_RCVBUF), udp.getsockopt(socket.SOL_SOCKET, socket.SO_SNDBUF)))
    os.close(handle)
    return tuple(min(side) for side in zip(*found))


def look(library, settings, transport="quic", port=5000, seconds=1):
    with Programs() as programs:
        shared = programs.shared(4 << 20)
        load = {"size": 20_000, "group": 60, "rate": 200, "transport": transport, "settings": settings}
        publisher = programs.start(library, "pub", port, shared, **load)
        time.sleep(0.7)
        with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as front, socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as back:
            front.bind(("127.0.0.1", port + 1))
            back.connect(("127.0.0.1", port))
            for side in (front, back):
                side.setsockopt(socket.SOL_SOCKET, socket.SO_RCVBUF, 4 << 20)
            subscriber = programs.start(library, "sub", port + 1, shared, **load)
            client = server = address = None
            packets = collections.Counter()
            end = time.time() + 1 + seconds
            while time.time() < end:
                for side in select.select([front, back], [], [], 0.1)[0]:
                    if side is front:
                        datagram, address = front.recvfrom(65535)
                        if client is None:
                            connection_id = datagram[6:6 + datagram[5]]
                            client, server = Handshake(connection_id, b"client in"), Handshake(connection_id, b"server in")
                        client.read(datagram)
                        back.send(datagram)
                    else:
                        datagram = back.recv(65535)
                        server.read(datagram)
                        packets[len(datagram)] += 1
                        front.sendto(datagram, address)
            programs.check()
            parameters = client.parameters()
            receive, send = zip(udp_buffers(publisher), udp_buffers(subscriber))
            return {"stream window": parameters[STREAM_WINDOW], "connection window": parameters[CONNECTION_WINDOW], "groups at once": parameters[STREAMS],
                    "receive buffers": receive, "send buffers": send, "largest packet": max(packets), "cipher": server.cipher()}


def differences(found):
    """What isn't as it should be with the same settings, as sentences."""
    wrong = []
    buffers = next(iter(found.values()))["receive buffers"][0]
    for library, has in found.items():
        expected = {"stream window": EQUAL["stream-window"], "connection window": EQUAL["connection-window"], "groups at once": EQUAL["streams"],
                    "receive buffers": (buffers, buffers), "send buffers": (buffers, buffers)}
        wrong += [f"{library}: {name} is {has[name]}, not {value}" for name, value in expected.items() if has[name] != value]
        # Go and MoQT.NET can't be told the size, and end up a little under and over it.
        if abs(has["largest packet"] - EQUAL["max-packet"]) > 20:
            wrong.append(f"{library}: the largest packet is {has['largest packet']} bytes, not about {EQUAL['max-packet']}")
    return wrong


def look_at_all(name):
    found = {}
    for library in LIBRARIES:
        if library != "go" or name != "bbr":
            for transport in ("quic", "webtransport"):
                has = found[f"{library} over {transport}"] = look(library, SETTINGS[name], transport)
                print(f"{library:12}{transport:13}" + ", ".join(f"{what} {value}" for what, value in has.items()), flush=True)
    return found


def stop_if_different():
    wrong = differences(look_at_all("equal")) + differences(look_at_all("bbr"))
    if wrong:
        sys.exit("The settings aren't the same:\n" + "\n".join(wrong))


if __name__ == "__main__":
    chosen = sys.argv[1] if len(sys.argv) > 1 else "equal"
    if chosen not in SETTINGS:
        sys.exit(__doc__)
    results = look_at_all(chosen)
    if chosen != "defaults" and (problems := differences(results)):
        sys.exit("The settings aren't the same:\n" + "\n".join(problems))
