import express from "express";
import { Centrifuge } from "centrifuge";
import dotenv from "dotenv";

dotenv.config();

const app = express();
const PORT = process.env.PORT || 4000;

// --- Global singletons ---
let centrifugeClient = null;
const subscribers = new Set(); // res объектов Express
const messageBuffer = new Map();
const THROTTLE_INTERVAL = 500;
let throttleTimer = null;
let isStarting = false;

// --- Helpers ---
function broadcastRaw(data) {
    for (const res of Array.from(subscribers)) {
        try {
            res.write(data);
        } catch (e) {
            try {
                res.end();
            } catch {}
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
        broadcastRaw(
            `data: ${JSON.stringify({ type: "status", status: "disconnected" })}\n\n`
        );
    }
}

async function ensureCentrifugeStarted() {
    if (centrifugeClient || isStarting) return;
    isStarting = true;

    const SOCKET_KEY = process.env.SOCKET_KEY;
    if (!SOCKET_KEY) {
        broadcastRaw(
            `data: ${JSON.stringify({
                type: "status",
                status: "error",
                message: "Missing SOCKET_KEY",
            })}\n\n`
        );
        isStarting = false;
        return;
    }

    try {
        centrifugeClient = new Centrifuge(
            "wss://launch.meme/connection/websocket",
            { token: SOCKET_KEY }
        );

        centrifugeClient.on("connected", (ctx) => {
            console.log("Centrifuge connected", ctx);
            broadcastRaw(
                `data: ${JSON.stringify({ type: "status", status: "connected" })}\n\n`
            );

            const mintSub = centrifugeClient.newSubscription("meteora-mintTokens");
            const updSub = centrifugeClient.newSubscription("meteora-tokenUpdates");

            mintSub.on("publication", (ctx) => {
                const payload = `data: ${JSON.stringify({
                    type: "tokens",
                    channel: "meteora-mintTokens",
                    data: ctx.data,
                })}\n\n`;
                broadcastRaw(payload);
            });

            updSub.on("publication", (ctx) => {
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

        centrifugeClient.on("disconnected", (ctx) => {
            console.log("Centrifuge disconnected", ctx);
            broadcastRaw(
                `data: ${JSON.stringify({
                    type: "status",
                    status: "disconnected",
                    ctx,
                })}\n\n`
            );
        });

        centrifugeClient.on("error", (err) => {
            console.error("Centrifuge error", err);
            broadcastRaw(
                `data: ${JSON.stringify({
                    type: "status",
                    status: "error",
                    message: err?.message || err,
                })}\n\n`
            );
        });

        centrifugeClient.connect();
    } catch (err) {
        console.error("Failed to start Centrifuge:", err);
        broadcastRaw(
            `data: ${JSON.stringify({
                type: "status",
                status: "error",
                message: String(err),
            })}\n\n`
        );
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
    res.setHeader("Access-Control-Allow-Origin", "*"); // <-- CORS fix
    res.flushHeaders();

    subscribers.add(res);

    res.write(
        `data: ${JSON.stringify({
            type: "status",
            status: "connected_to_sse",
        })}\n\n`
    );

    if (subscribers.size === 1) {
        await ensureCentrifugeStarted();
    }

    req.on("close", () => {
        subscribers.delete(res);
        setTimeout(() => void stopCentrifugeIfIdle(), 0);
    });
});

// --- Start server ---
app.listen(PORT, () => {
    console.log(`SSE server listening on http://localhost:${PORT}`);
});
