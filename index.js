import express from "express";
import http from "http";
import { Server } from "socket.io";

const app = express();
const server = http.createServer(app);
const io = new Server(server, {
    cors:{
        origin: "*",
        methods: ["GET", "POST"],
        credentials: true,
    },
    maxHttpBufferSize: 1e7,
}); 

// ---------------------------------------------------------------------------
// Audio / video calls (signaling only)
// Audio and video never pass through this server. It only keeps track of who
// is in the call of a room and relays WebRTC offers / answers / ICE candidates
// between sockets that are in the same call. One active call per room.
// ---------------------------------------------------------------------------
const MAX_CALL_PEERS = 4;      // mesh calls stay smooth up to about 4 people
const RING_TIMEOUT = Number(process.env.CALL_RING_TIMEOUT) || 45000; // ms, nobody picked up -> call is closed

// room -> { mode, startedAt, peers: Map<socketId, peer>, declined: Set, ringTimer }
const calls = new Map();

const clean = (v, max = 80) => (typeof v === "string" ? v.slice(0, max) : "");
const reply = (cb, payload) => {
    if (typeof cb === "function") cb(payload);
};
const peerList = (call) => [...call.peers.values()];
const callSummary = (room, call) => ({
    room,
    mode: call.mode,
    startedAt: call.startedAt,
    peers: peerList(call),
});
const inAnyCall = (socketId) => {
    for (const call of calls.values()) if (call.peers.has(socketId)) return true;
    return false;
};
// every socket has its own private room named after its id
const toPeers = (call, exceptId, event, payload) => {
    for (const id of call.peers.keys()) {
        if (id !== exceptId) io.to(id).emit(event, payload);
    }
};
const makePeer = (socket, payload) => {
    const username = clean(payload?.username);
    return { id: socket.id, username, name: clean(payload?.name) || username };
};

const endCall = (room, reason) => {
    const call = calls.get(room);
    if (!call) return;
    clearTimeout(call.ringTimer);
    calls.delete(room);
    io.to(room).emit("call:ended", { room, reason });
};

const leaveCall = (socket, room) => {
    const call = calls.get(room);
    if (!call || !call.peers.delete(socket.id)) return;
    toPeers(call, socket.id, "call:peer-left", { room, id: socket.id });
    // nobody left to talk to -> close the call for everyone
    if (call.peers.size <= 1) endCall(room, "ended");
};

io.on("connection", (socket) => {
    console.log("a user connected", socket.io);
    //join a room
    socket.on("join", (roomId) => {
        socket.join(roomId);
        // someone opened this room while a call is running -> let them join it
        const running = calls.get(roomId);
        if (running) socket.emit("call:active", callSummary(roomId, running));
    });
    socket.on("leave", (roomId) => {
        leaveCall(socket, roomId);
        socket.leave(roomId);
    });
    socket.on("send",(packet) => {
        io.to(packet.room).emit("message",packet);
    });

    // ---- calls ----
    // start a call: rings everybody else who is in the room
    socket.on("call:start", (payload, cb) => {
        const room = clean(payload?.room, 200);
        const mode = payload?.mode === "video" ? "video" : "audio";
        if (!room || !socket.rooms.has(room)) return reply(cb, { ok: false, error: "not-in-room" });
        if (!clean(payload?.username)) return reply(cb, { ok: false, error: "no-username" });
        if (inAnyCall(socket.id)) return reply(cb, { ok: false, error: "already-in-call" });
        const existing = calls.get(room);
        if (existing) {
            return reply(cb, { ok: false, error: "already-active", call: callSummary(room, existing) });
        }

        const me = makePeer(socket, payload);
        const call = {
            mode,
            startedAt: Date.now(),
            peers: new Map([[socket.id, me]]),
            declined: new Set(),
            ringTimer: null,
        };
        call.ringTimer = setTimeout(() => {
            if (calls.get(room) === call && call.peers.size < 2) endCall(room, "no-answer");
        }, RING_TIMEOUT);
        calls.set(room, call);

        socket.to(room).emit("call:incoming", { room, mode, from: me, startedAt: call.startedAt });
        reply(cb, { ok: true, call: callSummary(room, call) });
    });

    // join (answer) a running call. The joiner receives the people already in
    // the call and is the one who sends them WebRTC offers.
    socket.on("call:join", (payload, cb) => {
        const room = clean(payload?.room, 200);
        const call = calls.get(room);
        if (!call) return reply(cb, { ok: false, error: "no-call" });
        if (!socket.rooms.has(room)) return reply(cb, { ok: false, error: "not-in-room" });
        if (call.peers.has(socket.id)) return reply(cb, { ok: true, call: callSummary(room, call) });
        if (inAnyCall(socket.id)) return reply(cb, { ok: false, error: "already-in-call" });
        if (call.peers.size >= MAX_CALL_PEERS) return reply(cb, { ok: false, error: "full" });

        const me = makePeer(socket, payload);
        const others = peerList(call);
        call.peers.set(socket.id, me);
        clearTimeout(call.ringTimer);

        toPeers(call, socket.id, "call:peer-joined", { room, peer: me });
        reply(cb, {
            ok: true,
            call: { room, mode: call.mode, startedAt: call.startedAt, peers: others },
        });
    });

    // relay WebRTC offer / answer / ICE candidate to one peer of the same call
    socket.on("call:signal", (payload) => {
        const room = clean(payload?.room, 200);
        const to = clean(payload?.to, 60);
        const call = calls.get(room);
        if (!call || !call.peers.has(socket.id) || !call.peers.has(to)) return;
        if (!payload.data || typeof payload.data !== "object") return;
        if (JSON.stringify(payload.data).length > 60000) return;
        io.to(to).emit("call:signal", { room, from: socket.id, data: payload.data });
    });

    // "I am not taking this call"
    socket.on("call:decline", (payload) => {
        const room = clean(payload?.room, 200);
        const call = calls.get(room);
        if (!call || !socket.rooms.has(room) || call.peers.has(socket.id)) return;
        call.declined.add(socket.id);
        toPeers(call, null, "call:declined", { room, ...makePeer(socket, payload) });
        // everybody who was rung said no -> close it
        const roomSize = io.sockets.adapter.rooms.get(room)?.size ?? 0;
        const ringing = roomSize - call.peers.size;
        if (call.peers.size < 2 && call.declined.size >= ringing) endCall(room, "declined");
    });

    // hang up
    socket.on("call:leave", (payload) => {
        leaveCall(socket, clean(payload?.room, 200));
    });

    // mic / camera state, so others can show "muted" or "camera off"
    socket.on("call:state", (payload) => {
        const room = clean(payload?.room, 200);
        const call = calls.get(room);
        if (!call || !call.peers.has(socket.id)) return;
        toPeers(call, socket.id, "call:peer-state", {
            room,
            id: socket.id,
            audio: !!payload.audio,
            video: !!payload.video,
        });
    });

    // is there a call running in this room right now?
    socket.on("call:status", (payload, cb) => {
        const room = clean(payload?.room, 200);
        const call = calls.get(room);
        reply(cb, { call: call ? callSummary(room, call) : null });
    });

    // browser closed / network lost while in a call
    socket.on("disconnect", () => {
        for (const room of [...calls.keys()]) leaveCall(socket, room);
    });
});

server.listen(5050, () => {
    console.log("Server is running at PORT 5050");
});