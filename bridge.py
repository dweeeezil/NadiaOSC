#!/usr/bin/env python3
"""
nadia_osc_bridge/bridge.py
==========================
Bidirectional OSC <-> CueStation bridge for Meyer Sound NADIA.

Targets port 18033 — CueStation's native OSC server (dmixerd).
No MUSCLE encoding needed. We speak plain OSC, with a 4-byte
big-endian length prefix when using TCP.

                        ┌─────────────┐
  TouchDesigner ──UDP──>│             │──TCP/OSC──> NADIA :18033
  QLab          ──UDP──>│  bridge.py  │
  TouchOSC      ──UDP──>│             │<──TCP/OSC── NADIA replies
                        └──────┬──────┘
                               │ UDP
                               ▼
                      your controllers (replies)

Dependencies:
    pip install python-osc

Usage:
    python bridge.py
    python bridge.py --nadia-host 192.168.1.100 --nadia-port 18033
                     --listen-port 9000
                     --reply-host 127.0.0.1 --reply-port 9001

OSC address convention used by this bridge
------------------------------------------
Your controller sends OSC to this bridge. The bridge maps your
addresses to CueStation's address format before forwarding.

Recommended convention:

  /nadia/set   "Input 1 Level"   -10.0      → set Input 1 to -10 dB
  /nadia/set   "Input 1 Mute"    1           → mute Input 1 (int 1 = muted)
  /nadia/setwf "Input 1 Level"   0.0 5.0 -10.0  → fade to -10 dB over 5s
  /nadia/get   "Input 1 Level"   → request current value (reply on /got)
  /nadia/subscribe "Input 1 Level"  → subscribe to live updates
  /nadia/go                      → press Go on cue list 0
  /nadia/go    1                 → press Go on cue list 1
  /nadia/stop                    → stop all
  /nadia/recall 0 42             → recall cue ID 42
  /nadia/ping                    → ping (reply comes back as /pong)

These are passed straight through to CueStation with the /nadia/ prefix
stripped off, so /nadia/set becomes /set, etc.

Value reference (from Meyer Sound OSC docs)
-------------------------------------------
  Level:    float, dB. 0.0 = unity, -90.0 = silence (-inf)
  Mute:     int.   1 = muted, 0 = unmuted
  Invert:   int.   1 = inverted, 0 = normal
  Delay:    float, seconds
"""

import argparse
import logging
import socket
import struct
import threading
import time
from typing import Optional

from pythonosc import dispatcher, osc_server, udp_client
from pythonosc.osc_message_builder import OscMessageBuilder
from pythonosc.osc_message import OscMessage

# ---------------------------------------------------------------------------
# Defaults — edit these for your setup
# ---------------------------------------------------------------------------
DEFAULT_NADIA_HOST   = "127.0.0.1"   # Virtual NADIA runs locally
DEFAULT_NADIA_PORT   = 28133 #18033         # CueStation's OSC server port
DEFAULT_LISTEN_PORT  = 9000          # UDP port this bridge listens on
DEFAULT_REPLY_HOST   = "127.0.0.1"   # Where to forward NADIA replies
DEFAULT_REPLY_PORT   = 9001          # Port for replies (set this in TD/QLab)
DEFAULT_RECONNECT_S  = 5.0           # Seconds between TCP reconnect attempts
# ---------------------------------------------------------------------------

logging.basicConfig(
    level=logging.DEBUG,
    format="%(asctime)s [%(levelname)s] %(name)s: %(message)s"
)
log = logging.getLogger("nadia_bridge")


# ===========================================================================
# TCP connection to CueStation (OSC-over-TCP)
# ===========================================================================
# CueStation's OSC-over-TCP framing is very simple:
#
#   [4 bytes, big-endian uint32]  length of the OSC packet that follows
#   [N bytes]                     the OSC packet itself (standard OSC encoding)
#
# The OSC packet inside is completely standard — python-osc
# builds and parses it for us. We just wrap it in that length prefix.

class NadiaConnection:
    """
    Persistent, auto-reconnecting TCP connection to CueStation on port DEFAULT_NADIA_PORT.
    Sends OSC packets with the 4-byte length prefix CueStation expects.
    Calls on_osc_message(address, args) for each OSC packet received back.
    """

    def __init__(self, host: str, port: int,
                 on_osc_message=None,
                 reconnect_delay: float = 5.0):
        self.host = host
        self.port = port
        self.on_osc_message = on_osc_message
        self.reconnect_delay = reconnect_delay

        self._sock: Optional[socket.socket] = None
        self._lock = threading.Lock()   # protects self._sock
        self._running = False

    # -----------------------------------------------------------------------
    # Public API
    # -----------------------------------------------------------------------

    def start(self):
        """Start the background connect+receive thread."""
        self._running = True
        t = threading.Thread(target=self._connect_loop, daemon=True)
        t.start()

    def stop(self):
        self._running = False
        with self._lock:
            if self._sock:
                try:
                    self._sock.close()
                except Exception:
                    pass
                self._sock = None

    @property
    def connected(self) -> bool:
        with self._lock:
            return self._sock is not None

    def send_osc(self, address: str, *args) -> bool:
        """
        Build an OSC message and send it to CueStation over TCP.
        Returns True on success, False if not connected or send failed.

        Args can be any mix of: str, int, float, bool
        python-osc will pick the right type tags automatically.
        """
        # Build the OSC packet
        builder = OscMessageBuilder(address=address)
        for arg in args:
            builder.add_arg(arg)
        osc_packet = builder.build().dgram  # raw bytes of the OSC message

        # Wrap in 4-byte big-endian length prefix
        framed = struct.pack(">I", len(osc_packet)) + osc_packet

        with self._lock:
            if self._sock is None:
                log.warning("Cannot send — not connected to NADIA")
                return False
            try:
                self._sock.sendall(framed)
                log.debug("→ NADIA  %s %s", address, args)
                return True
            except Exception as e:
                log.error("Send to NADIA failed: %s", e)
                self._sock = None
                return False

    # -----------------------------------------------------------------------
    # Internal: connect loop and receive loop
    # -----------------------------------------------------------------------

    def _connect_loop(self):
        """Runs in a background thread. Connects, then receives until disconnect."""
        while self._running:
            try:
                log.info("Connecting to NADIA at %s:%d …", self.host, self.port)
                s = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
                s.settimeout(10)
                s.connect((self.host, self.port))
                s.settimeout(None)  # switch to blocking for recv
                with self._lock:
                    self._sock = s
                log.info("✓ Connected to NADIA")
                self._receive_loop(s)
            except Exception as e:
                log.warning("NADIA connection failed: %s", e)

            with self._lock:
                self._sock = None

            if self._running:
                log.info("Reconnecting in %.1fs …", self.reconnect_delay)
                time.sleep(self.reconnect_delay)

    def _recv_exactly(self, sock: socket.socket, n: int) -> Optional[bytes]:
        """Read exactly n bytes. Returns None if the connection closes."""
        buf = b""
        while len(buf) < n:
            try:
                chunk = sock.recv(n - len(buf))
            except Exception:
                return None
            if not chunk:
                return None
            buf += chunk
        return buf

    def _receive_loop(self, sock: socket.socket):
        """
        Reads OSC packets from CueStation until disconnected.
        Each packet is: [4-byte BE length][OSC packet bytes]
        """
        log.debug("Receive loop started")
        while self._running:
            # Read the 4-byte length prefix
            length_bytes = self._recv_exactly(sock, 4)
            if length_bytes is None:
                log.warning("NADIA disconnected (during length read)")
                break

            packet_len, = struct.unpack(">I", length_bytes)

            # Basic sanity check — OSC packets shouldn't be huge
            if packet_len == 0 or packet_len > 1_000_000:
                log.warning("Unexpected packet length %d — dropping connection", packet_len)
                break

            # Read the OSC packet itself
            packet_bytes = self._recv_exactly(sock, packet_len)
            if packet_bytes is None:
                log.warning("NADIA disconnected (during packet read)")
                break

            self._handle_incoming_osc(packet_bytes)

        log.debug("Receive loop ended")

    def _handle_incoming_osc(self, packet_bytes: bytes):
        """Parse a raw OSC packet and call our callback."""
        try:
            msg = OscMessage(packet_bytes)
            address = msg.address
            args = list(msg)   # iterating an OscMessage yields its arguments

            log.debug("← NADIA  %s %s", address, args)

            if self.on_osc_message:
                self.on_osc_message(address, args)

        except Exception as e:
            log.error("Failed to parse OSC from NADIA: %s", e)


# ===========================================================================
# The Bridge
# ===========================================================================

class NadiaOscBridge:
    """
    Listens for OSC from your controllers (UDP),
    forwards to NADIA (TCP/OSC on port 18033),
    and sends NADIA replies back to your controllers (UDP).
    """

    def __init__(self,
                 nadia_host: str, nadia_port: int,
                 listen_port: int,
                 reply_host: str, reply_port: int):

        # Connection to NADIA
        self.nadia = NadiaConnection(
            host=nadia_host,
            port=nadia_port,
            on_osc_message=self._on_nadia_reply,
            reconnect_delay=DEFAULT_RECONNECT_S,
        )

        # UDP client for sending replies back to controllers
        self.reply_client = udp_client.SimpleUDPClient(reply_host, reply_port)

        # OSC server for receiving from controllers
        osc_dispatcher = dispatcher.Dispatcher()
        osc_dispatcher.set_default_handler(self._on_controller_osc)

        self._osc_server = osc_server.ThreadingOSCUDPServer(
            ("0.0.0.0", listen_port), osc_dispatcher
        )

        log.info("Bridge configured:")
        log.info("  Listening for OSC on      UDP 0.0.0.0:%d", listen_port)
        log.info("  Forwarding to NADIA at    TCP %s:%d", nadia_host, nadia_port)
        log.info("  Sending replies to        UDP %s:%d", reply_host, reply_port)

    def run(self):
        self.nadia.start()
        try:
            self._osc_server.serve_forever()
        except KeyboardInterrupt:
            log.info("Shutting down …")
        finally:
            self.nadia.stop()
            self._osc_server.server_close()

    # -----------------------------------------------------------------------
    # Controller OSC -> NADIA
    # -----------------------------------------------------------------------

    def _on_controller_osc(self, address: str, *args):
        """
        Called for every OSC message arriving from a controller.

        Addresses are parsed so that you can encode the CueStation control
        point directly in the OSC path, with a single value argument.
        This is much friendlier for TouchDesigner, QLab, and TouchOSC.

        Format:
            /nadia/<command>/<control point path>   <value>

        The control point path segments are joined with spaces to produce
        the CueStation human-readable address string.

        Examples:
            /nadia/set/Input/1/Level        -10.0
                → /set  "Input 1 Level"  -10.0

            /nadia/set/Input/1-4/Mute       1
                → /set  "Input 1-4 Mute"  1

            /nadia/set/Bus/1/Output/1/Level -20.0
                → /set  "Bus 1 Output 1 Level"  -20.0

            /nadia/setwf/Input/1/Level      0.0  5.0  -10.0
                → /setwf  "Input 1 Level"  0.0  5.0  -10.0
                   (wait=0s, fade=5s, target=-10dB)

        Commands with no control point path pass through as-is:
            /nadia/go           → /go
            /nadia/go       1   → /go  1
            /nadia/stop         → /stop
            /nadia/ping         → /ping
            /nadia/recall   0 42 → /recall  0  42

        Commands that need a control point string but you still want to
        send it as a string argument also still work — if the first arg
        is already a string, it's used as the control point address and
        the path portion is ignored:
            /nadia/set   "Input 1 Level"  -10.0   (old style, still valid)
        """
        log.debug("← Controller  %s %s", address, args)

        if not address.startswith("/nadia"):
            log.debug("Ignoring non-/nadia address: %s", address)
            return

        # Split the address into path segments and drop the empty first element
        # e.g. "/nadia/set/Input/1/Level" → ["nadia", "set", "Input", "1", "Level"]
        parts = address.strip("/").split("/")

        if len(parts) < 2:
            log.warning("Address too short to parse: %s", address)
            return

        # parts[0] = "nadia"
        # parts[1] = the CueStation command, e.g. "set", "go", "ping"
        # parts[2:] = the control point path segments, e.g. ["Input", "1", "Level"]
        command       = "/" + parts[1]          # e.g. "/set"
        path_segments = parts[2:]               # e.g. ["Input", "1", "Level"]

        # Commands that never take a control point string — pass straight through
        PASSTHROUGH_COMMANDS = {
            "/go", "/stop", "/ping", "/projectping",
            "/recall", "/moveby", "/update",
            "/cancel", "/cancelall", "/unsubscribeall", "/unwatchall",
        }

        if command in PASSTHROUGH_COMMANDS or not path_segments:
            self.nadia.send_osc(command, *args)
            return

        # Commands that take a control point string first
        # If the caller already passed a string as the first arg (old style),
        # respect that and pass everything through unchanged.
        if args and isinstance(args[0], str):
            self.nadia.send_osc(command, *args)
            return

        # Build the CueStation control point string from the path segments.
        # Segments are joined with spaces:
        #   ["Input", "1", "Level"] → "Input 1 Level"
        control_point = " ".join(path_segments)

        # Send: /command  "control point string"  <value args...>
        # e.g.: /set  "Input 1 Level"  -10.0
        self.nadia.send_osc(command, control_point, *args)
        log.debug("  ↳ translated to: %s  %r  %s", command, control_point, args)

    # -----------------------------------------------------------------------
    # NADIA replies -> Controllers
    # -----------------------------------------------------------------------

    def _on_nadia_reply(self, address: str, args: list):
        """
        Called for every OSC message arriving back from NADIA.
        Re-emits it as UDP to the reply address so your controllers can receive it.

        NADIA reply addresses you'll see:
          /pong          reply to /ping
          /got           reply to /get (carries current value of a control point)
          /gotstatus     status update (if you used /setstatusupdates)
          /event         event notification (if you used /subscribeevent)
          /projectpong   reply to /projectping
        """
        # Forward as-is to controllers over UDP
        builder = OscMessageBuilder(address=address)
        for arg in args:
            builder.add_arg(arg)
        osc_msg = builder.build()
        self.reply_client.send(osc_msg)
        log.debug("→ Controller  %s %s", address, args)


# ===========================================================================
# Entry point
# ===========================================================================

if __name__ == "__main__":
    parser = argparse.ArgumentParser(
        description="OSC <-> CueStation bridge for Meyer Sound NADIA (port 18033)"
    )
    parser.add_argument("--nadia-host",   default=DEFAULT_NADIA_HOST,
                        help="IP address of NADIA / CueStation host")
    parser.add_argument("--nadia-port",   default=DEFAULT_NADIA_PORT,   type=int,
                        help="CueStation OSC TCP port (default 18033)")
    parser.add_argument("--listen-port",  default=DEFAULT_LISTEN_PORT,  type=int,
                        help="UDP port to receive OSC from controllers")
    parser.add_argument("--reply-host",   default=DEFAULT_REPLY_HOST,
                        help="Host to send NADIA replies to")
    parser.add_argument("--reply-port",   default=DEFAULT_REPLY_PORT,   type=int,
                        help="UDP port to send NADIA replies to")
    a = parser.parse_args()

    bridge = NadiaOscBridge(
        nadia_host  = a.nadia_host,
        nadia_port  = a.nadia_port,
        listen_port = a.listen_port,
        reply_host  = a.reply_host,
        reply_port  = a.reply_port,
    )
    bridge.run()