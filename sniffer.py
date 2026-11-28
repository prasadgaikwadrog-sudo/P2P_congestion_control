#!/usr/bin/env python3
"""
detailed_sniffer.py - Multi-Peer Deep Packet Analyzer
Decodes Beacons, Chats, File Transfers with AIMD, and ACKs across all LAN nodes.
"""

import sys
import struct
from colorama import init, Fore, Style
from scapy.all import sniff, IP, UDP, Raw

init(autoreset=True)

APP_HEADER_FORMAT = "!BBHIH"  # type, reserved, session_id, seq_num, cwnd
APP_HEADER_SIZE = struct.calcsize(APP_HEADER_FORMAT)
MONITORED_PORT = 9999

PKT_NAMES = {
    0x01: ("BEACON", Fore.LIGHTBLACK_EX),
    0x02: ("CHAT", Fore.MAGENTA),
    0x03: ("FILE_META", Fore.CYAN),
    0x04: ("FILE_DATA", Fore.GREEN),
    0x05: ("ACK", Fore.YELLOW),
}


def hexdump(data: bytes, width: int = 16) -> str:
    lines = []
    for i in range(0, len(data), width):
        chunk = data[i:i + width]
        hex_bytes = " ".join(f"{b:02X}" for b in chunk)
        ascii_chars = "".join((chr(b) if 32 <= b <= 126 else ".") for b in chunk)
        lines.append(f"    0x{i:04X}:  {hex_bytes:<{width * 3}}  |{ascii_chars}|")
    return "\n".join(lines)


def packet_analyzer(pkt):
    if not (pkt.haslayer(IP) and pkt.haslayer(UDP) and pkt.haslayer(Raw)):
        return

    raw_bytes = bytes(pkt[Raw].load)
    if len(raw_bytes) < APP_HEADER_SIZE:
        return

    pkt_type, _, session_id, seq_num, cwnd = struct.unpack(
        APP_HEADER_FORMAT, raw_bytes[:APP_HEADER_SIZE]
    )
    payload = raw_bytes[APP_HEADER_SIZE:]

    type_name, color = PKT_NAMES.get(pkt_type, ("UNKNOWN", Fore.RED))

    # Optional: Suppress high-frequency beacon logs to keep terminal readable
    # if pkt_type == 0x01: return

    print("\n" + "=" * 80)
    print(f"{color}[L7 PACKET CAPTURED: {type_name}] {pkt[IP].src} -> {pkt[IP].dst}")
    print("=" * 80)

    # Layer 3 & 4
    print(f"{Fore.CYAN}Layer 3/4 : IP {pkt[IP].src} -> {pkt[IP].dst} | UDP {pkt[UDP].sport} -> {pkt[UDP].dport} (Len: {len(pkt)})")

    # Layer 7 Protocol
    print(f"{color}Layer 7   : Custom Mesh Transport Protocol")
    print(f"  ├── Type       : {type_name} (0x{pkt_type:02X})")
    print(f"  ├── Session ID : 0x{session_id:04X} ({session_id})")
    print(f"  ├── Seq / Ack  : {seq_num}")
    print(f"  ├── cwnd       : {cwnd}")
    print(f"  └── Payload Len: {len(payload)} bytes")

    # Hex & ASCII Dump
    if payload:
        print(f"{Fore.WHITE}Payload Inspection (First 96 bytes):")
        print(hexdump(raw_bytes[:96]))


def main():
    print(f"{Fore.CYAN}Sniffing Multi-Peer Traffic on UDP Port {MONITORED_PORT}...")
    try:
        sniff(filter=f"udp port {MONITORED_PORT}", prn=packet_analyzer, store=False)
    except PermissionError:
        print(f"{Fore.RED}Must be run with Admin / sudo rights!")


if __name__ == "__main__":
    main()