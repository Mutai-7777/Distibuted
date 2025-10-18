#!/usr/bin/env python3
"""
server.py
Simple chat server node that:
- accepts client connections (client_port)
- accepts server-peer connections (server_port)
- broadcasts received client messages to local clients
- forwards messages to connected peer servers
- connects to peers given on startup
- appends messages to messages.log for persistence

Usage:
python3 server.py --host 127.0.0.1 --client-port 8000 --server-port 9000 --peers 127.0.0.1:9001,127.0.0.1:9002
"""
import socket
import threading
import argparse
import time

LOCK = threading.Lock()

class ServerNode:
    def __init__(self, host, client_port, server_port, peer_addrs):
        self.host = host
        self.client_port = client_port
        self.server_port = server_port
        self.peer_addrs = peer_addrs  # list of (host, port)
        self.client_sockets = []     # sockets for connected clients
        self.server_sockets = []     # sockets for connected peer servers (incoming)
        self.outgoing_peer_sockets = []  # sockets for outgoing connections to peers
        self.shutdown = False

    def start(self):
        # Start listeners
        threading.Thread(target=self._accept_clients_loop, daemon=True).start()
        threading.Thread(target=self._accept_servers_loop, daemon=True).start()
        # Attempt outgoing connections to peers
        threading.Thread(target=self._connect_to_peers_loop, daemon=True).start()
        print(f"[INFO] Server node started. Client port={self.client_port}, Server port={self.server_port}")
        try:
            while not self.shutdown:
                time.sleep(1)
        except KeyboardInterrupt:
            print("[INFO] Shutting down server...")
            self.shutdown = True
            self._close_all()

    def _accept_clients_loop(self):
        with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
            s.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
            s.bind((self.host, self.client_port))
            s.listen(50)
            print(f"[INFO] Listening for clients on {self.host}:{self.client_port}")
            while not self.shutdown:
                try:
                    client_sock, addr = s.accept()
                    print(f"[INFO] Client connected from {addr}")
                    with LOCK:
                        self.client_sockets.append(client_sock)
                    threading.Thread(target=self._handle_client, args=(client_sock, addr), daemon=True).start()
                except Exception as e:
                    if not self.shutdown:
                        print("[ERROR] Accept client:", e)

    def _accept_servers_loop(self):
        with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
            s.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
            s.bind((self.host, self.server_port))
            s.listen(50)
            print(f"[INFO] Listening for peer servers on {self.host}:{self.server_port}")
            while not self.shutdown:
                try:
                    peer_sock, addr = s.accept()
                    print(f"[INFO] Peer server connected (incoming) from {addr}")
                    with LOCK:
                        self.server_sockets.append(peer_sock)
                    threading.Thread(target=self._handle_server_peer_incoming, args=(peer_sock, addr), daemon=True).start()
                except Exception as e:
                    if not self.shutdown:
                        print("[ERROR] Accept peer:", e)

    def _connect_to_peers_loop(self):
        # Keep trying to establish outgoing connections to peers.
        for host, port in self.peer_addrs:
            if host == "" or port is None:
                continue
            threading.Thread(target=self._maintain_outgoing_peer, args=(host, port), daemon=True).start()

    def _maintain_outgoing_peer(self, host, port):
        while not self.shutdown:
            try:
                sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
                sock.settimeout(5)
                sock.connect((host, port))
                sock.settimeout(None)
                print(f"[INFO] Connected to peer (outgoing) {host}:{port}")
                with LOCK:
                    self.outgoing_peer_sockets.append(sock)
                self._handle_server_peer_outgoing(sock, (host, port))
            except Exception as e:
                # retry after short wait
                # print(f"[DEBUG] Could not connect to peer {host}:{port} -> {e}")
                time.sleep(3)
            finally:
                time.sleep(1)

    def _handle_client(self, client_sock, addr):
        try:
            with client_sock:
                while True:
                    data = client_sock.recv(4096)
                    if not data:
                        break
                    text = data.decode('utf-8').strip()
                    if not text:
                        continue
                    msg = f"[{addr[0]}:{addr[1]}] {text}"
                    print("[RECV client]", msg)
                    self._persist_message(msg)
                    self._broadcast_to_clients(msg, exclude=client_sock)
                    self._forward_to_peers(msg)
        except Exception as e:
            print("[ERROR] client handler:", e)
        finally:
            with LOCK:
                if client_sock in self.client_sockets:
                    self.client_sockets.remove(client_sock)
            print(f"[INFO] Client {addr} disconnected")

    def _handle_server_peer_incoming(self, sock, addr):
        try:
            with sock:
                while True:
                    data = sock.recv(8192)
                    if not data:
                        break
                    text = data.decode('utf-8').strip()
                    if not text:
                        continue
                    msg = f"[peer {addr[0]}:{addr[1]}] {text}"
                    print("[RECV peer-in]", msg)
                    self._persist_message(msg)
                    self._broadcast_to_clients(msg)
                    # forward onwards to outgoing peers (prevent echo? naive approach may re-broadcast; for simplicity we don't dedupe)
                    self._forward_to_peers(text, exclude_sock=sock)
        except Exception as e:
            print("[ERROR] peer incoming handler:", e)
        finally:
            with LOCK:
                if sock in self.server_sockets:
                    self.server_sockets.remove(sock)
            print(f"[INFO] Peer (incoming) {addr} disconnected")

    def _handle_server_peer_outgoing(self, sock, addr):
        try:
            with sock:
                while True:
                    data = sock.recv(8192)
                    if not data:
                        break
                    text = data.decode('utf-8').strip()
                    if not text:
                        continue
                    msg = f"[peer-out {addr[0]}:{addr[1]}] {text}"
                    print("[RECV peer-out]", msg)
                    self._persist_message(msg)
                    self._broadcast_to_clients(msg)
                    self._forward_to_peers(text, exclude_sock=sock)
        except Exception as e:
            # print("[DEBUG] outgoing peer closed or error:", e)
            pass
        finally:
            with LOCK:
                if sock in self.outgoing_peer_sockets:
                    self.outgoing_peer_sockets.remove(sock)
            print(f"[INFO] Outgoing peer {addr} disconnected")

    def _broadcast_to_clients(self, message, exclude=None):
        with LOCK:
            for c in list(self.client_sockets):
                if c is exclude:
                    continue
                try:
                    c.sendall((message + "\n").encode('utf-8'))
                except Exception:
                    try:
                        c.close()
                    except:
                        pass
                    if c in self.client_sockets:
                        self.client_sockets.remove(c)

    def _forward_to_peers(self, message, exclude_sock=None):
        with LOCK:
            # outgoing peers
            for s in list(self.outgoing_peer_sockets):
                if s is exclude_sock:
                    continue
                try:
                    s.sendall((message + "\n").encode('utf-8'))
                except Exception:
                    try:
                        s.close()
                    except:
                        pass
                    if s in self.outgoing_peer_sockets:
                        self.outgoing_peer_sockets.remove(s)
            # incoming server sockets (treat symmetric)
            for s in list(self.server_sockets):
                if s is exclude_sock:
                    continue
                try:
                    s.sendall((message + "\n").encode('utf-8'))
                except Exception:
                    try:
                        s.close()
                    except:
                        pass
                    if s in self.server_sockets:
                        self.server_sockets.remove(s)

    def _persist_message(self, message):
        try:
            with open("messages.log", "a", encoding="utf-8") as f:
                f.write(message + "\n")
        except Exception as e:
            print("[WARN] Could not persist message:", e)

    def _close_all(self):
        with LOCK:
            for s in self.client_sockets + self.server_sockets + self.outgoing_peer_sockets:
                try:
                    s.close()
                except:
                    pass
            self.client_sockets = []
            self.server_sockets = []
            self.outgoing_peer_sockets = []

def parse_peers(raw):
    if not raw:
        return []
    parts = raw.split(",")
    out = []
    for p in parts:
        p = p.strip()
        if not p:
            continue
        if ":" in p:
            h, port = p.split(":")
            out.append((h, int(port)))
        else:
            out.append((p, None))
    return out

if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--host", default="0.0.0.0")
    parser.add_argument("--client-port", type=int, required=True)
    parser.add_argument("--server-port", type=int, required=True)
    parser.add_argument("--peers", default="", help="comma separated host:server_port list for peers")
    args = parser.parse_args()
    peers = parse_peers(args.peers)
    node = ServerNode(args.host, args.client_port, args.server_port, peers)
    node.start()
