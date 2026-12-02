#!/usr/bin/env python3
"""
multi_peer.py - Decentralized Multi-Peer UDP Network Engine
Features:
  - Automatic UDP Broadcast Discovery (No manual IP configuration needed)
  - Real-time LAN Group Chat & Direct Messaging
  - Multi-Client Congestion-Controlled File Transfer (AIMD + Sliding Window)
  - Full-Duplex Multi-threaded Background Processing
"""

import os
import sys
import time
import json
import math
import socket
import struct
import random
import threading
from colorama import init, Fore, Style

init(autoreset=True)

# Packet Types
PKT_BEACON    = 0x01
PKT_CHAT      = 0x02
PKT_FILE_META = 0x03
PKT_FILE_DATA = 0x04
PKT_ACK       = 0x05

# Protocol Parameters
HEADER_FORMAT = "!BBHIH"  # type (1B), reserved (1B), session_id (2B), seq_num (4B), cwnd (2B)
HEADER_SIZE = struct.calcsize(HEADER_FORMAT)  # 10 bytes
CHUNK_SIZE = 1024
DEFAULT_PORT = 9999
BROADCAST_IP = "255.255.255.255"
MAX_CWND = 32
MIN_CWND = 1


def render_ascii_bar(cwnd: int, max_val: int = MAX_CWND, bar_len: int = 20) -> str:
    filled_len = int((cwnd / max_val) * bar_len)
    filled_len = max(1, min(filled_len, bar_len))
    bar = "=" * (filled_len - 1) + ">" if filled_len > 1 else ">"
    bar = bar.ljust(bar_len, " ")
    return f"[{bar}] {cwnd:2d}/{max_val}"


class MultiPeerNode:
    def __init__(self, username: str, port: int = DEFAULT_PORT):
        self.username = username
        self.port = port
        self.active = True

        # Peer directory: {peer_ip: {"name": str, "last_seen": float, "port": int}}
        self.peers = {}
        self.peers_lock = threading.Lock()

        # Active file reception state: {session_id: {...}}
        self.rx_sessions = {}
        self.output_dir = "received_files"
        os.makedirs(self.output_dir, exist_ok=True)

        # Sender sync: {session_id: {"event": Event, "ack": int, "lock": Lock}}
        self.tx_sessions = {}

        # Sockets:
        # 1. Unicast/Listener socket
        self.sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        self.sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        self.sock.setsockopt(socket.SOL_SOCKET, socket.SO_BROADCAST, 1)
        self.sock.bind(("0.0.0.0", self.port))

        # Start Threads
        threading.Thread(target=self._rx_loop, daemon=True).start()
        threading.Thread(target=self._beacon_broadcast_loop, daemon=True).start()
        threading.Thread(target=self._peer_cleanup_loop, daemon=True).start()

    # --------------------------- Background Tasks ---------------------------
    def _beacon_broadcast_loop(self):
        """Announces presence to the LAN every 3 seconds."""
        beacon_payload = json.dumps({"name": self.username, "port": self.port}).encode("utf-8")
        beacon_pkt = struct.pack(HEADER_FORMAT, PKT_BEACON, 0, 0, 0, 1) + beacon_payload

        while self.active:
            try:
                self.sock.sendto(beacon_pkt, (BROADCAST_IP, self.port))
            except Exception:
                pass
            time.sleep(3.0)

    def _peer_cleanup_loop(self):
        """Removes peers from directory if no beacon received for 10 seconds."""
        while self.active:
            time.sleep(4.0)
            now = time.time()
            with self.peers_lock:
                expired = [ip for ip, data in self.peers.items() if now - data["last_seen"] > 10.0]
                for ip in expired:
                    del self.peers[ip]

    def _rx_loop(self):
        """Unified Receiver Loop dispatching Chat, File Transfer, and ACKs."""
        while self.active:
            try:
                packet, addr = self.sock.recvfrom(HEADER_SIZE + CHUNK_SIZE + 256)
                if len(packet) < HEADER_SIZE:
                    continue

                pkt_type, _, session_id, seq_num, peer_cwnd = struct.unpack(
                    HEADER_FORMAT, packet[:HEADER_SIZE]
                )
                payload = packet[HEADER_SIZE:]
                sender_ip = addr[0]

                # 1. Heartbeat Beacon
                if pkt_type == PKT_BEACON:
                    try:
                        info = json.loads(payload.decode("utf-8"))
                        if info["name"] != self.username:  # Ignore self-beacons
                            with self.peers_lock:
                                self.peers[sender_ip] = {
                                    "name": info["name"],
                                    "port": info["port"],
                                    "last_seen": time.time(),
                                }
                    except Exception:
                        pass

                # 2. Chat Message
                elif pkt_type == PKT_CHAT:
                    try:
                        msg_data = json.loads(payload.decode("utf-8"))
                        sender_name = msg_data.get("from", "Unknown")
                        text = msg_data.get("text", "")
                        scope = msg_data.get("scope", "GROUP")
                        tag_color = Fore.MAGENTA if scope == "PRIVATE" else Fore.BLUE
                        print(f"\n{tag_color}[{scope} CHAT] {sender_name}: {Fore.WHITE}{text}\n> ", end="")
                    except Exception:
                        pass

                # 3. File Metadata
                elif pkt_type == PKT_FILE_META:
                    try:
                        meta = json.loads(payload.decode("utf-8"))
                        filename = meta["filename"]
                        total_chunks = meta["total_chunks"]
                        dest = os.path.join(self.output_dir, filename)
                        self.rx_sessions[session_id] = {
                            "file": open(dest, "wb"),
                            "expected_seq": 1,
                            "total_chunks": total_chunks,
                            "buffer": {},
                            "filename": filename,
                            "sender_ip": sender_ip,
                        }
                        print(f"\n{Fore.GREEN}[FILE] Receiving '{filename}' ({total_chunks} chunks) from {sender_ip}...")
                        # ACK Metadata
                        ack_pkt = struct.pack(HEADER_FORMAT, PKT_ACK, 0, session_id, 0, peer_cwnd)
                        self.sock.sendto(ack_pkt, addr)
                    except Exception as e:
                        print(f"{Fore.RED}[RX File Error] {e}")

                # 4. File Data Chunk
                elif pkt_type == PKT_FILE_DATA:
                    if session_id in self.rx_sessions:
                        sess = self.rx_sessions[session_id]
                        # Immediate ACK
                        ack_pkt = struct.pack(HEADER_FORMAT, PKT_ACK, 0, session_id, seq_num, peer_cwnd)
                        self.sock.sendto(ack_pkt, addr)

                        expected = sess["expected_seq"]
                        if seq_num == expected:
                            sess["file"].write(payload)
                            sess["file"].flush()
                            sess["expected_seq"] += 1

                            while sess["expected_seq"] in sess["buffer"]:
                                sess["file"].write(sess["buffer"].pop(sess["expected_seq"]))
                                sess["file"].flush()
                                sess["expected_seq"] += 1

                            if sess["expected_seq"] > sess["total_chunks"]:
                                sess["file"].close()
                                fname = sess["filename"]
                                del self.rx_sessions[session_id]
                                print(f"\n{Fore.GREEN}[SUCCESS] '{fname}' fully saved to '{self.output_dir}/'!\n> ", end="")
                        elif seq_num > expected:
                            sess["buffer"][seq_num] = payload

                # 5. ACK Packet
                elif pkt_type == PKT_ACK:
                    if session_id in self.tx_sessions:
                        tx = self.tx_sessions[session_id]
                        with tx["lock"]:
                            tx["ack"] = seq_num
                            tx["event"].set()

            except Exception:
                pass

    # --------------------------- User Actions ---------------------------
    def send_chat(self, text: str, target_peer_name: str = None):
        """Sends broadcast chat or unicast private message."""
        payload_data = {"from": self.username, "text": text}

        if target_peer_name:
            # Direct Unicast
            target_ip = None
            with self.peers_lock:
                for ip, data in self.peers.items():
                    if data["name"].lower() == target_peer_name.lower():
                        target_ip = ip
                        break
            if not target_ip:
                print(f"{Fore.RED}Peer '{target_peer_name}' not found. Type '/peers' to see active devices.")
                return
            payload_data["scope"] = "PRIVATE"
            pkt = struct.pack(HEADER_FORMAT, PKT_CHAT, 0, 0, 0, 1) + json.dumps(payload_data).encode("utf-8")
            self.sock.sendto(pkt, (target_ip, self.port))
            print(f"{Fore.MAGENTA}[Sent Private to {target_peer_name}] {text}")
        else:
            # Broadcast to all discovered peers
            payload_data["scope"] = "GROUP"
            pkt = struct.pack(HEADER_FORMAT, PKT_CHAT, 0, 0, 0, 1) + json.dumps(payload_data).encode("utf-8")
            self.sock.sendto(pkt, (BROADCAST_IP, self.port))
            print(f"{Fore.BLUE}[Broadcast Sent] {text}")

    def send_file(self, peer_name: str, filepath: str):
        """Sends file using AIMD Sliding Window to a specific discovered peer."""
        target_ip = None
        with self.peers_lock:
            for ip, data in self.peers.items():
                if data["name"].lower() == peer_name.lower():
                    target_ip = ip
                    break

        if not target_ip:
            print(f"{Fore.RED}Target '{peer_name}' not found online.")
            return

        if not os.path.isfile(filepath):
            print(f"{Fore.RED}File '{filepath}' not found.")
            return

        filename = os.path.basename(filepath)
        filesize = os.path.getsize(filepath)
        total_chunks = math.ceil(filesize / CHUNK_SIZE) if filesize > 0 else 1
        session_id = random.randint(1, 65535)

        tx_state = {"event": threading.Event(), "ack": -1, "lock": threading.Lock()}
        self.tx_sessions[session_id] = tx_state

        chunks = {}
        with open(filepath, "rb") as f:
            for i in range(1, total_chunks + 1):
                chunks[i] = f.read(CHUNK_SIZE)

        print(f"\n{Fore.CYAN}Sending '{filename}' ({total_chunks} chunks) to {peer_name} ({target_ip})...")

        # 1. Send Metadata (Seq 0)
        meta_payload = json.dumps({"filename": filename, "total_chunks": total_chunks}).encode("utf-8")
        meta_pkt = struct.pack(HEADER_FORMAT, PKT_FILE_META, 0, session_id, 0, 1) + meta_payload

        meta_acked = False
        while not meta_acked:
            self.sock.sendto(meta_pkt, (target_ip, self.port))
            tx_state["event"].clear()
            if tx_state["event"].wait(timeout=1.0):
                with tx_state["lock"]:
                    if tx_state["ack"] == 0:
                        meta_acked = True
            if not meta_acked:
                print(f"{Fore.YELLOW}[TX] Handshake retry for metadata...")

        # 2. AIMD Transmission
        base = 1
        next_seq = 1
        cwnd = 1.0
        ssthresh = 16
        rto = 0.6
        start_time = time.time()

        while base <= total_chunks:
            while next_seq < base + int(cwnd) and next_seq <= total_chunks:
                pkt = struct.pack(HEADER_FORMAT, PKT_FILE_DATA, 0, session_id, next_seq, int(cwnd)) + chunks[next_seq]
                self.sock.sendto(pkt, (target_ip, self.port))
                next_seq += 1

            tx_state["event"].clear()
            if tx_state["event"].wait(timeout=rto):
                with tx_state["lock"]:
                    ack = tx_state["ack"]

                if ack >= base:
                    base = ack + 1
                    # AIMD Increase
                    if cwnd < ssthresh:
                        cwnd = min(MAX_CWND, cwnd + 1.0)
                    else:
                        cwnd = min(MAX_CWND, cwnd + (1.0 / int(cwnd)))

                    bar = render_ascii_bar(int(cwnd))
                    pct = (base / (total_chunks + 1)) * 100
                    sys.stdout.write(
                        f"\r{Fore.BLUE}[AIMD +] {Fore.YELLOW}{bar} "
                        f"{Fore.GREEN}| Chunk: {base:3d}/{total_chunks} ({pct:5.1f}%)"
                    )
                    sys.stdout.flush()
            else:
                # AIMD Decrease
                old_c = int(cwnd)
                ssthresh = max(2, int(cwnd) // 2)
                cwnd = max(MIN_CWND, float(int(cwnd) // 2))
                bar = render_ascii_bar(int(cwnd))
                print(f"\n{Fore.RED}[AIMD x] TIMEOUT! cwnd: {old_c} -> {int(cwnd)} (ssthresh={ssthresh}). Retransmitting...")
                next_seq = base

        elapsed = time.time() - start_time
        del self.tx_sessions[session_id]
        print(f"\n{Fore.GREEN}[DONE] Sent {filesize} bytes in {elapsed:.2f}s ({(filesize / (elapsed * 1024 + 1e-6)):.2f} KB/s).")

    def print_peers(self):
        with self.peers_lock:
            if not self.peers:
                print(f"{Fore.YELLOW}No other peers discovered yet. Waiting for beacons on LAN...")
                return
            print(f"\n{Fore.CYAN}--- Active Discovered LAN Peers ---")
            for ip, data in self.peers.items():
                print(f"  • {Fore.GREEN}{data['name']:<15} {Fore.WHITE}(IP: {ip}:{data['port']})")
            print()

"""print(f"{Fore.GREEN}Online as '{username}'. Listening on UDP port {DEFAULT_PORT}...")
    print("Commands:")
    print("  /peers                    - List online devices")
    print("  /broadcast <msg>          - Send message to all devices")
    print("  /msg <username> <msg>     - Send private message to device")
    print("  /send <username> <path>   - Send file with AIMD congestion control")
    print("  /quit                     - Exit network\n")"""
def main():
    print(f"{Fore.CYAN}==================================================")
    print(f"{Fore.CYAN}  Multi-Peer Mesh Network (Chat & Congestion File)")
    print(f"{Fore.CYAN}==================================================")

    username = input("Enter your username/handle: ").strip()
    while not username:
        username = input("Username cannot be empty: ").strip()

    node = MultiPeerNode(username=username)
    print(f"{Fore.GREEN}Online as '{username}'. Listening on UDP port {DEFAULT_PORT}...")
    print("Commands:")
    print("  /peers                    - List online devices")
    print("  /broadcast <msg>          - Send message to all devices")
    print("  /msg <username> <msg>     - Send private message to device")
    print("  /send <username> <path>   - Send file with AIMD congestion control")
    print("  /quit                     - Exit network\n")

    try:
        while True:
            cmd = input("> ").strip()
            if not cmd:
                continue

            if cmd == "/peers":
                node.print_peers()
            elif cmd.startswith("/broadcast "):
                node.send_chat(cmd[11:])
            elif cmd.startswith("/msg "):
                parts = cmd.split(" ", 2)
                if len(parts) >= 3:
                    node.send_chat(parts[2], target_peer_name=parts[1])
                else:
                    print("Usage: /msg <username> <text>")
            elif cmd.startswith("/send "):
                parts = cmd.split(" ", 2)
                if len(parts) >= 3:
                    fpath = parts[2].strip('"').strip("'")
                    node.send_file(parts[1], fpath)
                else:
                    print("Usage: /send <username> <filepath>")
            elif cmd == "/quit":
                break
            else:
                # Treat regular text as broadcast message
                node.send_chat(cmd)
    except KeyboardInterrupt:
        pass
    finally:
        node.active = False
        node.sock.close()
        print("\nDisconnected.")


if __name__ == "__main__":
    main()