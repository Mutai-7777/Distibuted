#!/usr/bin/env python3
"""
client.py
Simple CLI chat client with server failover.
Usage:
python3 client.py --name Tracker --servers 127.0.0.1:8000,127.0.0.1:8001
"""

import socket
import threading
import argparse
import time
import sys

class ChatClient:
    def __init__(self, name, servers):
        self.name = name
        # servers: list of (host, port)
        self.servers = servers
        self.sock = None
        self.stop = False

    def start(self):
        threading.Thread(target=self._run_connect_loop, daemon=True).start()
        try:
            while not self.stop:
                time.sleep(0.1)
        except KeyboardInterrupt:
            self.stop = True
            if self.sock:
                try:
                    self.sock.close()
                except:
                    pass
            print("\n[INFO] Client exiting")

    def _run_connect_loop(self):
        idx = 0
        while not self.stop:
            host, port = self.servers[idx % len(self.servers)]
            print(f"[INFO] Trying to connect to {host}:{port} ...")
            try:
                s = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
                s.settimeout(5)
                s.connect((host, port))
                s.settimeout(None)
                self.sock = s
                print(f"[INFO] Connected to {host}:{port}")
                threading.Thread(target=self._listen_server, args=(s,), daemon=True).start()
                self._input_loop(s)
            except Exception as e:
                print(f"[WARN] Could not connect to {host}:{port} -> {e}")
                idx += 1
                time.sleep(2)
            finally:
                if self.sock:
                    try:
                        self.sock.close()
                    except:
                        pass
                    self.sock = None
                # on disconnect, try next server
                idx += 1

    def _input_loop(self, sock):
        print("[INFO] You can start typing messages. Ctrl+C to quit.")
        while not self.stop:
            try:
                line = sys.stdin.readline()
                if not line:
                    break
                line = line.rstrip("\n")
                if not line:
                    continue
                payload = f"{self.name}: {line}"
                try:
                    sock.sendall(payload.encode('utf-8'))
                except Exception as e:
                    print("[ERROR] send failed:", e)
                    break
            except Exception as e:
                print("[ERROR] input loop:", e)
                break

    def _listen_server(self, sock):
        try:
            while not self.stop:
                data = sock.recv(4096)
                if not data:
                    break
                text = data.decode('utf-8').rstrip("\n")
                print(text)
        except Exception as e:
            # socket closed or error
            pass
        finally:
            print("[INFO] Disconnected from server (listener)")

def parse_servers(raw):
    parts = raw.split(",")
    out = []
    for p in parts:
        p = p.strip()
        if ":" in p:
            h, port = p.split(":")
            out.append((h, int(port)))
    return out

if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--name", default="Anon")
    parser.add_argument("--servers", required=True, help="comma separated host:client_port list")
    args = parser.parse_args()
    servers = parse_servers(args.servers)
    if not servers:
        print("No servers provided.")
        sys.exit(1)
    client = ChatClient(args.name, servers)
    client.start()
