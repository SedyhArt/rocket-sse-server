
// server.ts
import express from "express";
import { TextEncoder } from "util";
import { Centrifuge } from "centrifuge";
import dotenv from "dotenv";
import cors from "cors";

dotenv.config();

const app = express();
const PORT = process.env.PORT || 4000;

type AnyObj = Record<string, any>;

const encoder = new TextEncoder();

// --- Global singletons ---
let centrifugeClient: Centrifuge | null = null;
const subscribers = new Set<any>(); // res объектов Express
const messageBuffer = new Map<string, AnyObj>();
const THROTTLE_INTERVAL = 500;
let throttleTimer: NodeJS.Timeout | null = null;
let isStarting = false;

// --- Helpers ---
function broadcastRaw(data: string) {
    for (const res of Array.from(subscribers)) {
        try {
            res.write(data);
        } catch (e) {
            try { res.end(); } catch {}
            subscribers.delete(res);
        }
    }
}

function sendBufferedUpdates() {
    if (messageBuffer.size === 0) return;
    const updates = Array.from(messageBuffer.values());
    messageBuffer.clear();
    const data = `data: ${JSON.stringify({
        type: "tokens",
        channel: "meteora-tokenUpdates",
        updates,
    })}\n\n`;
    broadcastRaw(data);
}

async function stopCentrifugeIfIdle() {
    if (subscribers.size > 0) return;
    if (!centrifugeClient) return;

    if (throttleTimer) {
        clearInterval(throttleTimer);
        throttleTimer = null;
    }

    try {
        centrifugeClient.disconnect();
    } catch (e) {
        console.error("Error disconnecting centrifuge:", e);
    } finally {
        centrifugeClient = null;
        messageBuffer.clear();
        broadcastRaw(`data: ${JSON.stringify({ type: "status", status: "disconnected" })}\n\n`);
    }
}

async function ensureCentrifugeStarted() {
    if (centrifugeClient || isStarting) return;
    isStarting = true;

    const SOCKET_KEY = process.env.SOCKET_KEY;
    if (!SOCKET_KEY) {
        broadcastRaw(`data: ${JSON.stringify({ type: "status", status: "error", message: "Missing SOCKET_KEY" })}\n\n`);
        isStarting = false;
        return;
    }

    try {
        centrifugeClient = new Centrifuge("wss://launch.meme/connection/websocket", {
            token: SOCKET_KEY,
        });

        centrifugeClient.on("connected", (ctx: any) => {
            console.log("Centrifuge connected", ctx);
            broadcastRaw(`data: ${JSON.stringify({ type: "status", status: "connected" })}\n\n`);

            const mintSub = centrifugeClient!.newSubscription("meteora-mintTokens");
            const updSub = centrifugeClient!.newSubscription("meteora-tokenUpdates");

            mintSub.on("publication", (ctx: any) => {
                const payload = `data: ${JSON.stringify({
                    type: "tokens",
                    channel: "meteora-mintTokens",
                    data: ctx.data,
                })}\n\n`;
                broadcastRaw(payload);
            });

            updSub.on("publication", (ctx: any) => {
                const tokenAddress = ctx.data?.token;
                if (tokenAddress) {
                    messageBuffer.set(tokenAddress, ctx.data);
                }
            });

            mintSub.subscribe();
            updSub.subscribe();

            if (!throttleTimer) {
                throttleTimer = setInterval(sendBufferedUpdates, THROTTLE_INTERVAL);
            }
        });

        centrifugeClient.on("disconnected", (ctx: any) => {
            console.log("Centrifuge disconnected", ctx);
            broadcastRaw(`data: ${JSON.stringify({ type: "status", status: "disconnected", ctx })}\n\n`);
        });

        centrifugeClient.on("error", (err: any) => {
            console.error("Centrifuge error", err);
            broadcastRaw(`data: ${JSON.stringify({ type: "status", status: "error", message: err?.message || err })}\n\n`);
        });

        centrifugeClient.connect();
    } catch (err) {
        console.error("Failed to start Centrifuge:", err);
        broadcastRaw(`data: ${JSON.stringify({ type: "status", status: "error", message: String(err) })}\n\n`);
        centrifugeClient = null;
    } finally {
        isStarting = false;
    }
}

// --- SSE endpoint ---
app.get("/sse", async (req, res) => {
    res.setHeader("Content-Type", "text/event-stream");
    res.setHeader("Cache-Control", "no-cache, no-transform");
    res.setHeader("Connection", "keep-alive");
    res.setHeader("X-Accel-Buffering", "no");
    res.setHeader("Access-Control-Allow-Origin", "*");

    res.flushHeaders();

    subscribers.add(res);

    res.write(
        `data: ${JSON.stringify({ type: "status", status: "connected_to_sse" })}\n\n`
    );

    if (subscribers.size === 1) {
        await ensureCentrifugeStarted();
    }

    req.on("close", () => {
        subscribers.delete(res);
        setTimeout(() => void stopCentrifugeIfIdle(), 0);
    });
});

// app.use(cors({
//     origin: "http://localhost:3000"
// }))

// --- Start server ---
app.listen(PORT, () => {
    console.log(`SSE server listening on http://localhost:${PORT}`);
});
