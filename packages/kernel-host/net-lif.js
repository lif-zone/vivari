// LifRelay — outbound TCP for the VM over the LIF network, with no local agent.
//
// It has the interface of NetRelay (net-relay.js), so the kernel drives either
// one. An external dial becomes a `tcp_sock` of lif-kernel: the real TCP
// connection is made by a LIF "out" node, reached over the LIF network (one
// WebSocket from this worker). Configured with `BootOptions.netRelay = "lif"`.
//
// Outbound only: there is no listen on the LIF network from a browser, so
// listen()/unlisten() do nothing and no port is ever confirmed. An in-VM server
// stays reachable through the preview only.
//
// Trust: the out node sees every byte of a plain TCP connection.
//
// lif-kernel is loaded on the first dial, so a build that never asks for "lif"
// does not need it at run time.

import { CLOSE_VOLUNTARY, CLOSE_NETWORK, CLOSE_REFUSED } from "./net-relay.js";

// Relay→VM flow control: the socket is paused while the guest has this many
// chunks it did not take in yet, and resumed at half of it.
const WINDOW = 32;

export class LifRelay {
  /** @param {object} hooks  the hooks of NetRelay (onConnected, onData, onShutdown, onClose, log) */
  constructor(hooks) {
    this.hooks = hooks || {};
    this.lib = null; // promise of lif-kernel/tcpip
    this.nextId = 1;
    this.streams = new Map(); // id -> { sock, connected, unread, error }
  }

  // ---- public API used by the kernel (see NetRelay) ---------------------------

  /** Open an outbound TCP stream. Returns the stream id immediately; failure arrives as onClose. */
  connect(host, port) {
    const id = this.nextId++;
    const st = { sock: null, connected: false, unread: 0, error: null };
    this.streams.set(id, st);
    this._dial(id, st, host, port);
    return id;
  }

  send(id, chunk) {
    const st = this.streams.get(id);
    if (!st || !st.sock) return false;
    // Copy: the caller's buffer may be reused (a SAB view, a pooled Buffer).
    st.sock.write(new Uint8Array(chunk));
    return true;
  }

  /** The guest took in `n` more chunks of this stream. */
  consumed(id, n) {
    const st = this.streams.get(id);
    if (!st || !st.sock) return;
    st.unread -= n;
    if (st.sock.paused && st.unread <= WINDOW / 2) st.sock.resume();
  }

  /** Half-close our side of a stream (TCP FIN). */
  shutdown(id) {
    const st = this.streams.get(id);
    if (st && st.sock) st.sock.end();
  }

  /** Tear a stream down (both directions). Safe to call twice. */
  close(id) {
    const st = this.streams.get(id);
    if (!st) return;
    this.streams.delete(id);
    if (st.sock) st.sock.destroy();
  }

  listen() {}
  unlisten() {}
  isConfirmed() {
    return false;
  }

  dispose() {
    for (const id of [...this.streams.keys()]) this.close(id);
  }

  // ---- one stream ---------------------------------------------------------------

  async _dial(id, st, host, port) {
    let lib;
    try {
      lib = await (this.lib ||= import("lif-kernel/tcpip"));
    } catch (e) {
      this._log("cannot load lif-kernel: " + (e && e.message ? e.message : e));
      if (this.streams.delete(id)) this._emit("onClose", id, CLOSE_REFUSED, "ENETUNREACH");
      return;
    }
    if (this.streams.get(id) !== st) return; // closed while loading
    const sock = (st.sock = new lib.tcp_sock());
    sock.on("connect", () => {
      st.connected = true;
      this._emit("onConnected", id, sock.remoteAddress + ":" + sock.remotePort);
    });
    sock.on("data", (chunk) => {
      if (++st.unread >= WINDOW) sock.pause();
      this._emit("onData", id, chunk);
    });
    sock.on("end", () => this._emit("onShutdown", id));
    sock.on("error", (err) => {
      st.error = err;
    });
    sock.on("close", () => {
      if (!this.streams.delete(id)) return;
      const err = st.error;
      if (!err) return this._emit("onClose", id, CLOSE_VOLUNTARY, "");
      // A failed dial carries the out node's own Node code (ECONNREFUSED,
      // ENOTFOUND, …). An ELIF_XXX code (or none) did not reach a server at all:
      // the LIF network is offline, or the out node refused the address.
      this._log(host + ":" + port + " " + (err.code || "") + " " + err.message);
      const code = String(err.code || "").startsWith("ELIF_") ? "" : err.code;
      if (st.connected) this._emit("onClose", id, CLOSE_NETWORK, code || "ECONNRESET");
      else this._emit("onClose", id, CLOSE_REFUSED, code || "ENETUNREACH");
    });
    sock.connect(port, host);
  }

  _emit(name, ...args) {
    const fn = this.hooks[name];
    if (typeof fn === "function") {
      try {
        fn(...args);
      } catch (e) {
        this._log("hook " + name + " threw: " + (e && e.stack ? e.stack : e));
      }
    }
  }

  _log(line) {
    const fn = this.hooks.log;
    if (typeof fn === "function") fn("[net-lif] " + line);
  }
}
