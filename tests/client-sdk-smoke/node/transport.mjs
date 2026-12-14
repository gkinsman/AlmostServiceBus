// Client options selected by ASB_TRANSPORT: "tcp" (default) or "websockets".
//
// @azure/core-amqp builds the WebSocket URL as `wss://host:port/$servicebus/websocket` even with
// UseDevelopmentEmulator=true, while the emulator (like Microsoft's) is plaintext. The SDK takes
// the WebSocket constructor from the caller, so a constructor that dials ws:// instead is enough.

import WebSocket from "ws";

class PlainWebSocket extends WebSocket {
  constructor(url, protocols, options) {
    super(String(url).replace(/^wss:/, "ws:"), protocols, options);
  }
}

export const TRANSPORT = (process.env.ASB_TRANSPORT ?? "tcp").toLowerCase();

export const clientOptions =
  TRANSPORT === "websockets" ? { webSocketOptions: { webSocket: PlainWebSocket } } : {};
