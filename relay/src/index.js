// Holdout relay: passes messages between the host of a room and up to seven friends. It stores nothing.
import { DurableObject } from 'cloudflare:workers';
const SITE = 'https://jackwhettingsteel.github.io', FRIENDS = 7;
export default {
  async fetch(req, env) {
    const code = /^\/r\/([A-Z2-9]{6})$/.exec(new URL(req.url).pathname)?.[1];
    if (!code) return new Response('Holdout relay is running.');
    if (req.headers.get('Origin') !== SITE) return new Response('Not allowed', { status: 403 });
    if (req.headers.get('Upgrade') !== 'websocket') return new Response('Expected a WebSocket', { status: 426 });
    return env.ROOMS.get(env.ROOMS.idFromName(code)).fetch(req);
  },
};
export class Room extends DurableObject {
  rate = new Map();
  seats() { return this.ctx.getWebSockets().filter(w => w.readyState === 1).map(w => ({ w, id: w.deserializeAttachment()?.id })); }
  async fetch(req) {
    const wantsHost = new URL(req.url).searchParams.has('h'), seats = this.seats(), host = seats.find(s => s.id === 0), [client, server] = Object.values(new WebSocketPair());
    const refuse = code => { server.accept(); server.close(code); return new Response(null, { status: 101, webSocket: client }); };
    if (wantsHost && host) return refuse(4001);
    if (!wantsHost && !host) return refuse(4004);
    let id = 0; if (!wantsHost) { id = 1; while (seats.some(s => s.id === id)) id++; if (id > FRIENDS) return refuse(4003); }
    this.ctx.acceptWebSocket(server); server.serializeAttachment({ id }); server.send(`{"t":"hi","id":${id}}`); host?.w.send(`${id}{"t":"join"}`);
    return new Response(null, { status: 101, webSocket: client });
  }
  webSocketMessage(ws, msg) {
    const id = ws.deserializeAttachment()?.id, now = Date.now(), r = this.rate.get(ws) || { t: now, n: 0 }; if (now - r.t > 1000) { r.t = now; r.n = 0; } r.n++; this.rate.set(ws, r);
    if (typeof msg !== 'string' || id === undefined || msg.length > (id ? 16384 : 131072) || r.n > 60) return ws.close(4008);
    if (id) this.seats().find(s => s.id === 0)?.w.send(id + msg);
    else for (const s of this.seats()) if (s.id && (msg[0] === '*' || +msg[0] === s.id)) s.w.send(msg.slice(1));
  }
  left(ws) {
    const id = ws.deserializeAttachment()?.id; this.rate.delete(ws); if (id === undefined) return; ws.serializeAttachment({});
    if (id) this.seats().find(s => s.id === 0)?.w.send(`${id}{"t":"left"}`); else for (const s of this.seats()) if (s.w !== ws) s.w.close(4000);
  }
  webSocketClose(ws) { this.left(ws); try { ws.close(); } catch { } }
  webSocketError(ws) { this.left(ws); }
}
