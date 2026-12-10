import "dotenv/config";
import express from "express";
import { WebSocketServer, WebSocket } from "ws";
import { createServer } from "node:http";
import { randomInt, randomUUID } from "node:crypto";
import { prisma } from "./db.js";
import type { ConnectorStatus } from "./generated/prisma/enums.js";

type OcppCall = [2, string, string, Record<string, unknown>];
type OcppResult = [3, string, Record<string, unknown>];
type OcppIncoming = OcppCall | OcppResult | [4, string, string, string, Record<string, unknown>];

const app = express();
app.use(express.json());
app.get("/health", (_request, response) => response.json({ ok: true }));

const server = createServer(app);
const wss = new WebSocketServer({ noServer: true });
export const activeConnections = new Map<string, WebSocket>();
const pendingCalls = new Map<string, { resolve: (payload: Record<string, unknown>) => void; reject: (error: Error) => void; timeout: NodeJS.Timeout }>();

function requireInternalSecret(request: express.Request, response: express.Response, next: express.NextFunction) {
  const expected = process.env.OCPP_SERVICE_SECRET;
  if (!expected || request.header("x-internal-secret") !== expected) return response.status(401).json({ error: "Não autorizado." });
  next();
}

function sendCall(chargeBoxId: string, action: string, payload: Record<string, unknown>) {
  const connection = activeConnections.get(chargeBoxId);
  if (!connection || connection.readyState !== WebSocket.OPEN) throw new Error("Carregador offline.");
  const messageId = randomUUID();
  connection.send(JSON.stringify([2, messageId, action, payload]));
  return new Promise<Record<string, unknown>>((resolve, reject) => {
    const timeout = setTimeout(() => { pendingCalls.delete(messageId); reject(new Error("Tempo limite excedido.")); }, 15_000);
    pendingCalls.set(messageId, { resolve, reject, timeout });
  });
}

app.post("/control/remote-start", requireInternalSecret, async (request, response) => {
  const { chargeBoxId, connectorId, idTag } = request.body as Record<string, unknown>;
  if (typeof chargeBoxId !== "string" || typeof idTag !== "string") return response.status(400).json({ error: "chargeBoxId e idTag são obrigatórios." });
  try {
    const result = await sendCall(chargeBoxId, "RemoteStartTransaction", { idTag, ...(Number.isInteger(connectorId) ? { connectorId } : {}) });
    return response.json(result);
  } catch (error) { return response.status(503).json({ error: error instanceof Error ? error.message : "Falha no comando." }); }
});

app.post("/control/remote-stop", requireInternalSecret, async (request, response) => {
  const { chargeBoxId, transactionId } = request.body as Record<string, unknown>;
  if (typeof chargeBoxId !== "string" || !Number.isInteger(transactionId)) return response.status(400).json({ error: "chargeBoxId e transactionId são obrigatórios." });
  try { return response.json(await sendCall(chargeBoxId, "RemoteStopTransaction", { transactionId })); }
  catch (error) { return response.status(503).json({ error: error instanceof Error ? error.message : "Falha no comando." }); }
});

async function isChargePointRegistered(chargeBoxId: string) {
  const chargePoint = await prisma.chargePoint.findUnique({
    where: { chargeBoxId },
    select: { isRegistered: true },
  });
  return chargePoint?.isRegistered === true;
}

function mapConnectorStatus(status: unknown): ConnectorStatus {
  if (status === "Available") return "AVAILABLE";
  if (["Preparing", "Charging", "SuspendedEV", "SuspendedEVSE", "Finishing", "Reserved"].includes(String(status))) return "OCCUPIED";
  if (status === "Faulted") return "FAULTED";
  return "UNAVAILABLE";
}

async function updateStatus(chargeBoxId: string, data: Record<string, unknown>) {
  const chargePoint = await prisma.chargePoint.findUnique({ where: { chargeBoxId }, select: { id: true } });
  if (!chargePoint) return;
  const connectorId = Number(data.connectorId);
  const status = mapConnectorStatus(data.status);
  const ocppStatus = typeof data.status === "string" ? data.status : null;
  console.log("[status]", { chargeBoxId, connectorId, ocppStatus, errorCode: data.errorCode });
  if (connectorId === 0) {
    await prisma.connector.updateMany({ where: { chargePointId: chargePoint.id }, data: { status } });
    return;
  }
  if (Number.isInteger(connectorId) && connectorId > 0) {
    await prisma.connector.upsert({
      where: { chargePointId_connectorId: { chargePointId: chargePoint.id, connectorId } },
      create: { chargePointId: chargePoint.id, connectorId, status, ocppStatus },
      update: { status, ocppStatus },
    });
  }
}

async function startTransaction(chargeBoxId: string, data: Record<string, unknown>) {
  const connectorId = Number(data.connectorId);
  const connector = await prisma.connector.findFirst({ where: { connectorId, chargePoint: { chargeBoxId } }, select: { id: true } });
  if (!connector) return { transactionId: 0, idTagInfo: { status: "Invalid" } };
  const pending = await prisma.transaction.findFirst({ where: { connectorId: connector.id, paymentStatus: "PENDING", ocppTransactionId: null }, orderBy: { createdAt: "desc" }, select: { id: true } });
  if (!pending) return { transactionId: 0, idTagInfo: { status: "Invalid" } };
  const ocppTransactionId = randomInt(1, 2_147_483_647);
  const meterStartWh = Number(data.meterStart);
  await prisma.transaction.update({
    where: { id: pending.id },
    data: {
      ocppTransactionId,
      meterStartWh: Number.isFinite(meterStartWh) ? Math.round(meterStartWh) : null,
      startTimestamp: typeof data.timestamp === "string" ? new Date(data.timestamp) : new Date(),
    },
  });
  return { transactionId: ocppTransactionId, idTagInfo: { status: "Accepted" } };
}

function readEnergyWh(data: Record<string, unknown>) {
  const meterValues = Array.isArray(data.meterValue) ? data.meterValue : [];
  for (const meter of meterValues) {
    if (!meter || typeof meter !== "object") continue;
    const sampled = Array.isArray((meter as { sampledValue?: unknown }).sampledValue) ? (meter as { sampledValue: unknown[] }).sampledValue : [];
    for (const sample of sampled) {
      if (!sample || typeof sample !== "object") continue;
      const value = sample as Record<string, unknown>;
      if (!value.measurand || value.measurand === "Energy.Active.Import.Register") {
        const numeric = Number(value.value);
        if (Number.isFinite(numeric)) return Math.round(value.unit === "kWh" ? numeric * 1000 : numeric);
      }
    }
  }
  return null;
}

async function updateMeterValues(data: Record<string, unknown>) {
  const transactionId = Number(data.transactionId);
  const meterReadingWh = readEnergyWh(data);
  if (!Number.isInteger(transactionId) || meterReadingWh === null) return;

  const transaction = await prisma.transaction.findFirst({
    where: { ocppTransactionId: transactionId, paymentStatus: "PENDING" },
    include: {
      connector: {
        include: { chargePoint: { include: { pricingProfile: true } } },
      },
    },
  });
  if (!transaction) return;

  const energyWh = Math.max(0, meterReadingWh - (transaction.meterStartWh ?? 0));
  await prisma.transaction.update({
    where: { id: transaction.id },
    data: { energyWh },
  });

  const pricePerKwhCents = transaction.connector.chargePoint.pricingProfile?.pricePerKwhCents;
  if (
    transaction.paymentType !== "WALLET" ||
    !transaction.reservationActive ||
    !transaction.reservedAmountCents ||
    !pricePerKwhCents ||
    transaction.stopRequestedAt
  ) return;

  const currentAmountCents = Math.round((energyWh * pricePerKwhCents) / 1000);
  if (currentAmountCents < Math.floor(transaction.reservedAmountCents * 0.95)) return;

  const marked = await prisma.transaction.updateMany({
    where: { id: transaction.id, stopRequestedAt: null },
    data: { stopRequestedAt: new Date() },
  });
  if (marked.count === 0) return;

  void sendCall(
    transaction.connector.chargePoint.chargeBoxId,
    "RemoteStopTransaction",
    { transactionId },
  ).catch(async (error) => {
    console.error("Falha ao parar recarga próxima do limite", error);
    await prisma.transaction.update({
      where: { id: transaction.id },
      data: { stopRequestedAt: null },
    });
  });
}

async function closeTransaction(data: Record<string, unknown>) {
  const ocppTransactionId = Number(data.transactionId);
  const meterStopWh = Number.isFinite(Number(data.meterStop)) ? Math.round(Number(data.meterStop)) : 0;
  const nextUrl = process.env.NEXT_SERVER_URL?.replace(/\/$/, "");
  const secret = process.env.OCPP_SERVICE_SECRET;
  if (!nextUrl || !secret) throw new Error("NEXT_SERVER_URL/OCPP_SERVICE_SECRET não configurados.");
  const response = await fetch(`${nextUrl}/api/transactions/stop`, { method: "POST", headers: { "Content-Type": "application/json", "x-internal-secret": secret }, body: JSON.stringify({ ocppTransactionId, meterStopWh }) });
  if (!response.ok) throw new Error(`Next retornou HTTP ${response.status}.`);
}

server.on("upgrade", (request, socket, head) => {
  const url = new URL(request.url || "/", `http://${request.headers.host}`);
  console.log("[upgrade] tentativa de conexão", { path: url.pathname, ip: request.socket.remoteAddress });
  const match = url.pathname.match(/^\/ocpp\/([^/]+?)\/?$/);
  if (!match) {
    console.warn("[upgrade] path não bateu com /ocpp/:chargeBoxId, encerrando socket", { path: url.pathname });
    return socket.destroy();
  }
  const chargeBoxId = decodeURIComponent(match[1]);
  wss.handleUpgrade(request, socket, head, (ws) => wss.emit("connection", ws, chargeBoxId));
});

wss.on("connection", (ws, chargeBoxId: string) => {
  console.log("[connection] carregador conectado", { chargeBoxId });
  activeConnections.set(chargeBoxId, ws);
  ws.on("close", (code, reason) => {
    console.log("[connection] carregador desconectou", { chargeBoxId, code, reason: reason.toString() });
    activeConnections.get(chargeBoxId) === ws && activeConnections.delete(chargeBoxId);
  });
  ws.on("message", async (raw) => {
    try {
      const message = JSON.parse(raw.toString()) as OcppIncoming;
      if (message[0] === 3 || message[0] === 4) {
        const pending = pendingCalls.get(message[1]);
        if (!pending) return;
        clearTimeout(pending.timeout); pendingCalls.delete(message[1]);
        if (message[0] === 3) pending.resolve(message[2]); else pending.reject(new Error(`${message[2]}: ${message[3]}`));
        return;
      }
      if (message[0] !== 2) return;
      const [, messageId, action, data] = message;
      console.log("[message] recebido do carregador", { chargeBoxId, action });
      let payload: Record<string, unknown> = {};
      if (action === "BootNotification") {
        payload = { status: (await isChargePointRegistered(chargeBoxId)) ? "Accepted" : "Rejected", currentTime: new Date().toISOString(), interval: 60 };
      } else if (action === "Heartbeat") {
        await prisma.chargePoint.update({ where: { chargeBoxId }, data: { lastHeartbeatAt: new Date() } });
        payload = { currentTime: new Date().toISOString() };
      } else if (action === "StatusNotification") {
        await updateStatus(chargeBoxId, data);
        payload = {};
      } else if (action === "Authorize") {
        payload = { idTagInfo: { status: "Accepted" } };
      } else if (action === "StartTransaction") {
        payload = await startTransaction(chargeBoxId, data);
      } else if (action === "MeterValues") {
        await updateMeterValues(data);
        payload = {};
      } else if (action === "StopTransaction") {
        await closeTransaction(data);
        payload = { idTagInfo: { status: "Accepted" } };
      } else {
        payload = {};
      }
      ws.send(JSON.stringify([3, messageId, payload] satisfies OcppResult));
    } catch (error) {
      console.error("Falha ao processar mensagem OCPP", { chargeBoxId, error });
    }
  });
});

const port = Number(process.env.PORT || 3001);
server.listen(port, "0.0.0.0", () => console.log(`OCPP Central System ouvindo na porta ${port}`));

async function shutdown() {
  for (const connection of activeConnections.values()) connection.close(1001, "Servidor reiniciando");
  await prisma.$disconnect();
  server.close(() => process.exit(0));
}
process.on("SIGTERM", shutdown);
process.on("SIGINT", shutdown);