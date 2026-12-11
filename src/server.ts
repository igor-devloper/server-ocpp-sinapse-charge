import "dotenv/config";
import express from "express";
import { WebSocketServer, WebSocket } from "ws";
import { createServer, type IncomingMessage } from "node:http";
import type { Duplex } from "node:stream";
import { randomInt, randomUUID, timingSafeEqual } from "node:crypto";
import { prisma } from "./db.js";
import type { ChargePointEventType, ConnectorStatus } from "./generated/prisma/enums.js";

type OcppCall = [2, string, string, Record<string, unknown>];
type OcppResult = [3, string, Record<string, unknown>];
type OcppIncoming = OcppCall | OcppResult | [4, string, string, string, Record<string, unknown>];

/**
 * Como o carregador se identifica na URL de conexão:
 *  - pair:   /ocpp/pair/{token}[/{id}]  -> o token (segredo gerado no cadastro) identifica o
 *            carregador; o ID real é descoberto pelo BootNotification e gravado sozinho.
 *  - legacy: /ocpp/{chargeBoxId}        -> ID digitado no cadastro (continua funcionando).
 *            ID desconhecido não é recusado: vira "carregador detectado" no painel.
 */
type Identity =
  | { kind: "pair"; token: string; reportedId: string | null }
  | { kind: "legacy"; chargeBoxId: string };

type Session = {
  identity: Identity;
  remoteAddress: string | null;
  chargePointId: string | null; // nulo = ainda não vinculado a um cadastro
  chargeBoxId: string; // ID em uso agora (pode ser provisório até o pareamento)
};

const app = express();
app.disable("x-powered-by");
app.use(express.json({ limit: "64kb" }));
app.get("/health", (_request, response) => response.json({ ok: true }));

const server = createServer(app);
const wss = new WebSocketServer({
  noServer: true,
  maxPayload: 256 * 1024,
  handleProtocols: (protocols) => (protocols.has("ocpp1.6") ? "ocpp1.6" : false),
});

// Conexões ativas indexadas pelo id interno do ChargePoint: renomear o ID OCPP no painel
// não derruba o roteamento de comandos.
export const activeConnections = new Map<string, WebSocket>();
const pendingCalls = new Map<string, { resolve: (payload: Record<string, unknown>) => void; reject: (error: Error) => void; timeout: NodeJS.Timeout }>();

function safeEqual(left: string, right: string) {
  const a = Buffer.from(left);
  const b = Buffer.from(right);
  return a.length === b.length && timingSafeEqual(a, b);
}

function requireInternalSecret(request: express.Request, response: express.Response, next: express.NextFunction) {
  const expected = process.env.OCPP_SERVICE_SECRET;
  const received = request.header("x-internal-secret") ?? "";
  if (!expected || !safeEqual(received, expected)) return response.status(401).json({ error: "Não autorizado." });
  next();
}

function logEvent(chargePointId: string | null, type: ChargePointEventType, message: string, extra: { connectorId?: number; data?: Record<string, unknown> } = {}) {
  if (!chargePointId) return;
  void prisma.chargePointEvent
    .create({ data: { chargePointId, type, message, connectorId: extra.connectorId, data: extra.data as never } })
    .catch((error) => console.error("Falha ao gravar evento", { chargePointId, type, error }));
}

function sendCall(chargePointId: string, action: string, payload: Record<string, unknown>) {
  const connection = activeConnections.get(chargePointId);
  if (!connection || connection.readyState !== WebSocket.OPEN) throw new Error("Carregador offline.");
  const messageId = randomUUID();
  connection.send(JSON.stringify([2, messageId, action, payload]));
  return new Promise<Record<string, unknown>>((resolve, reject) => {
    const timeout = setTimeout(() => { pendingCalls.delete(messageId); reject(new Error("Tempo limite excedido.")); }, 15_000);
    pendingCalls.set(messageId, { resolve, reject, timeout });
  });
}

async function sendCallByChargeBoxId(chargeBoxId: string, action: string, payload: Record<string, unknown>) {
  const chargePoint = await prisma.chargePoint.findUnique({ where: { chargeBoxId }, select: { id: true } });
  if (!chargePoint) throw new Error("Carregador offline.");
  try {
    const result = await sendCall(chargePoint.id, action, payload);
    logEvent(chargePoint.id, "REMOTE_COMMAND", `${action} enviado: ${String(result.status ?? "sem status")}`, { data: { payload, result } });
    return result;
  } catch (error) {
    logEvent(chargePoint.id, "ERROR", `${action} falhou: ${error instanceof Error ? error.message : "erro desconhecido"}`, { data: { payload } });
    throw error;
  }
}

app.post("/control/remote-start", requireInternalSecret, async (request, response) => {
  const { chargeBoxId, connectorId, idTag } = request.body as Record<string, unknown>;
  if (typeof chargeBoxId !== "string" || typeof idTag !== "string") return response.status(400).json({ error: "chargeBoxId e idTag são obrigatórios." });
  try {
    const result = await sendCallByChargeBoxId(chargeBoxId, "RemoteStartTransaction", { idTag, ...(Number.isInteger(connectorId) ? { connectorId } : {}) });
    return response.json(result);
  } catch (error) { return response.status(503).json({ error: error instanceof Error ? error.message : "Falha no comando." }); }
});

app.post("/control/remote-stop", requireInternalSecret, async (request, response) => {
  const { chargeBoxId, transactionId } = request.body as Record<string, unknown>;
  if (typeof chargeBoxId !== "string" || !Number.isInteger(transactionId)) return response.status(400).json({ error: "chargeBoxId e transactionId são obrigatórios." });
  try { return response.json(await sendCallByChargeBoxId(chargeBoxId, "RemoteStopTransaction", { transactionId })); }
  catch (error) { return response.status(503).json({ error: error instanceof Error ? error.message : "Falha no comando." }); }
});

function mapConnectorStatus(status: unknown): ConnectorStatus {
  if (status === "Available") return "AVAILABLE";
  if (["Preparing", "Charging", "SuspendedEV", "SuspendedEVSE", "Finishing", "Reserved"].includes(String(status))) return "OCCUPIED";
  if (status === "Faulted") return "FAULTED";
  return "UNAVAILABLE";
}

function text(value: unknown, max = 64) {
  return typeof value === "string" && value.trim() ? value.trim().slice(0, max) : null;
}

const VALID_CHARGE_BOX_ID = /^[A-Za-z0-9._:-]{3,64}$/;

async function updateStatus(session: Session, data: Record<string, unknown>) {
  if (!session.chargePointId) return;
  const connectorId = Number(data.connectorId);
  const status = mapConnectorStatus(data.status);
  const ocppStatus = typeof data.status === "string" ? data.status : null;
  console.log("[status]", { chargeBoxId: session.chargeBoxId, connectorId, ocppStatus, errorCode: data.errorCode });
  const errorCode = typeof data.errorCode === "string" && data.errorCode !== "NoError" ? ` (${data.errorCode})` : "";
  logEvent(session.chargePointId, "STATUS", `Conector ${connectorId}: ${ocppStatus ?? "?"}${errorCode}`, {
    connectorId: Number.isInteger(connectorId) ? connectorId : undefined,
    data: { status: ocppStatus, errorCode: data.errorCode, info: data.info },
  });
  if (connectorId === 0) {
    await prisma.connector.updateMany({ where: { chargePointId: session.chargePointId }, data: { status } });
    return;
  }
  if (Number.isInteger(connectorId) && connectorId > 0) {
    await prisma.connector.upsert({
      where: { chargePointId_connectorId: { chargePointId: session.chargePointId, connectorId } },
      create: { chargePointId: session.chargePointId, connectorId, status, ocppStatus },
      update: { status, ocppStatus },
    });
  }
}

async function startTransaction(session: Session, data: Record<string, unknown>) {
  if (!session.chargePointId) return { transactionId: 0, idTagInfo: { status: "Invalid" } };
  const connectorId = Number(data.connectorId);
  const connector = await prisma.connector.findFirst({ where: { connectorId, chargePointId: session.chargePointId }, select: { id: true } });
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
  logEvent(session.chargePointId, "TRANSACTION_START", `Recarga iniciada no conector ${connectorId}`, { connectorId, data: { ocppTransactionId, meterStart: data.meterStart } });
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

  const chargePointId = transaction.connector.chargePoint.id;
  logEvent(chargePointId, "REMOTE_COMMAND", "Saldo da carteira quase esgotado: parada automática solicitada", { connectorId: transaction.connector.connectorId, data: { energyWh } });
  void sendCall(chargePointId, "RemoteStopTransaction", { transactionId }).catch(async (error) => {
    console.error("Falha ao parar recarga próxima do limite", error);
    await prisma.transaction.update({
      where: { id: transaction.id },
      data: { stopRequestedAt: null },
    });
  });
}

async function closeTransaction(session: Session, data: Record<string, unknown>) {
  const ocppTransactionId = Number(data.transactionId);
  const meterStopWh = Number.isFinite(Number(data.meterStop)) ? Math.round(Number(data.meterStop)) : 0;
  const nextUrl = (process.env.NEXT_SERVER_URL || "http://localhost:3000").replace(/\/$/, "");
  const secret = process.env.OCPP_SERVICE_SECRET;
  if (!nextUrl || !secret) throw new Error("NEXT_SERVER_URL/OCPP_SERVICE_SECRET não configurados.");
  const response = await fetch(`${nextUrl}/api/transactions/stop`, { method: "POST", headers: { "Content-Type": "application/json", "x-internal-secret": secret }, body: JSON.stringify({ ocppTransactionId, meterStopWh }) });
  if (!response.ok) {
    logEvent(session.chargePointId, "ERROR", `Fechamento da recarga falhou (HTTP ${response.status})`, { data: { ocppTransactionId } });
    throw new Error(`Next retornou HTTP ${response.status}.`);
  }
  logEvent(session.chargePointId, "TRANSACTION_STOP", "Recarga finalizada", { data: { ocppTransactionId, meterStopWh, reason: data.reason } });
}

/* ------------------------------ identificação ------------------------------ */

function parseIdentity(pathname: string): Identity | null {
  const segments = pathname.split("/").filter(Boolean).map((part) => {
    try { return decodeURIComponent(part); } catch { return part; }
  });
  if (segments[0] !== "ocpp") return null;
  if (segments[1] === "pair" && segments.length >= 3 && segments.length <= 4) {
    const token = segments[2];
    if (!/^[A-Za-z0-9_-]{16,128}$/.test(token)) return null;
    return { kind: "pair", token, reportedId: segments[3] && VALID_CHARGE_BOX_ID.test(segments[3]) ? segments[3] : null };
  }
  if (segments.length === 2 && segments[1].length <= 128) return { kind: "legacy", chargeBoxId: segments[1] };
  return null;
}

async function resolveChargePoint(identity: Identity) {
  return identity.kind === "pair"
    ? prisma.chargePoint.findUnique({ where: { pairingToken: identity.token }, select: { id: true, chargeBoxId: true, pairedAt: true, isRegistered: true } })
    : prisma.chargePoint.findUnique({ where: { chargeBoxId: identity.chargeBoxId }, select: { id: true, chargeBoxId: true, pairedAt: true, isRegistered: true } });
}

function bind(session: Session, chargePoint: { id: string; chargeBoxId: string }, ws: WebSocket) {
  if (session.chargePointId === chargePoint.id && session.chargeBoxId === chargePoint.chargeBoxId) return;
  session.chargePointId = chargePoint.id;
  session.chargeBoxId = chargePoint.chargeBoxId;
  const previous = activeConnections.get(chargePoint.id);
  if (previous && previous !== ws && previous.readyState === WebSocket.OPEN) previous.close(4000, "Nova conexão do mesmo carregador");
  activeConnections.set(chargePoint.id, ws);
}

async function handleBoot(session: Session, ws: WebSocket, data: Record<string, unknown>) {
  const hardware = {
    vendor: text(data.chargePointVendor),
    model: text(data.chargePointModel),
    firmwareVersion: text(data.firmwareVersion),
    serialNumber: text(data.chargePointSerialNumber) ?? text(data.chargeBoxSerialNumber),
  };
  const identity = session.identity;
  let chargePoint = await resolveChargePoint(identity);

  if (!chargePoint) {
    // Legado com ID que não existe no cadastro: guarda para o admin vincular.
    const reported = identity.kind === "legacy" ? identity.chargeBoxId : session.chargeBoxId;
    await prisma.discoveredChargePoint.upsert({
      where: { chargeBoxId: reported },
      create: { chargeBoxId: reported, ...hardware, remoteAddress: session.remoteAddress },
      update: { ...hardware, remoteAddress: session.remoteAddress, lastSeenAt: new Date(), attempts: { increment: 1 } },
    });
    console.log("[boot] carregador não cadastrado, aguardando vínculo", { chargeBoxId: reported });
    return { status: "Pending", currentTime: new Date().toISOString(), interval: 30 };
  }

  let chargeBoxId = chargePoint.chargeBoxId;
  if (identity.kind === "pair" && !chargePoint.pairedAt) {
    // Primeiro contato pelo link de pareamento: o ID real vem do próprio equipamento.
    const candidate = [identity.reportedId, hardware.serialNumber].find((value): value is string => !!value && VALID_CHARGE_BOX_ID.test(value));
    let adopted = chargeBoxId;
    if (candidate && candidate !== chargeBoxId) {
      const taken = await prisma.chargePoint.findUnique({ where: { chargeBoxId: candidate }, select: { id: true } });
      if (taken) logEvent(chargePoint.id, "ERROR", `ID ${candidate} já pertence a outro carregador; mantido o ID provisório`);
      else adopted = candidate;
    }
    chargeBoxId = adopted;
    await prisma.$transaction([
      prisma.chargePoint.update({ where: { id: chargePoint.id }, data: { chargeBoxId: adopted, pairedAt: new Date(), lastConnectedAt: new Date(), lastHeartbeatAt: new Date(), ...stripNulls(hardware) } }),
      prisma.discoveredChargePoint.deleteMany({ where: { chargeBoxId: adopted } }),
    ]);
    logEvent(chargePoint.id, "PAIRED", `Carregador pareado automaticamente como ${adopted}`, { data: { ...hardware, reportedId: identity.reportedId } });
  } else {
    // Cadastro com ID manual (URL antiga): o primeiro boot também conta como pareamento.
    await prisma.chargePoint.update({ where: { id: chargePoint.id }, data: { lastConnectedAt: new Date(), lastHeartbeatAt: new Date(), ...(chargePoint.pairedAt ? {} : { pairedAt: new Date() }), ...stripNulls(hardware) } });
    if (!chargePoint.pairedAt) logEvent(chargePoint.id, "PAIRED", `Carregador ${chargeBoxId} conectou pela primeira vez`, { data: hardware });
  }

  bind(session, { id: chargePoint.id, chargeBoxId }, ws);
  logEvent(chargePoint.id, "BOOT", `BootNotification: ${[hardware.vendor, hardware.model].filter(Boolean).join(" ") || "equipamento"}${hardware.firmwareVersion ? ` · fw ${hardware.firmwareVersion}` : ""}`, { data: hardware });

  if (!chargePoint.isRegistered) {
    logEvent(chargePoint.id, "REJECTED", "BootNotification recusado: carregador desativado no cadastro");
    return { status: "Rejected", currentTime: new Date().toISOString(), interval: 300 };
  }
  return { status: "Accepted", currentTime: new Date().toISOString(), interval: 60 };
}

function stripNulls<T extends Record<string, unknown>>(value: T) {
  return Object.fromEntries(Object.entries(value).filter(([, entry]) => entry !== null)) as Partial<T>;
}

/* --------------------------------- sockets --------------------------------- */

function reject(socket: Duplex, status: number, reason: string) {
  socket.write(`HTTP/1.1 ${status} ${reason}\r\nConnection: close\r\nContent-Length: 0\r\n\r\n`);
  socket.destroy();
}

server.on("upgrade", async (request: IncomingMessage, socket, head) => {
  const url = new URL(request.url || "/", `http://${request.headers.host}`);
  const identity = parseIdentity(url.pathname);
  const remoteAddress = (request.headers["x-forwarded-for"] as string | undefined)?.split(",")[0]?.trim() || request.socket.remoteAddress || null;
  console.log("[upgrade] tentativa de conexão", { kind: identity?.kind, path: identity?.kind === "pair" ? "/ocpp/pair/***" : url.pathname, ip: remoteAddress });
  if (!identity) return reject(socket, 404, "Not Found");

  try {
    const chargePoint = await resolveChargePoint(identity);
    // Token inexistente = link errado ou sondagem: não vira "detectado", simplesmente não entra.
    if (identity.kind === "pair" && !chargePoint) return reject(socket, 401, "Unauthorized");

    const session: Session = {
      identity,
      remoteAddress,
      chargePointId: null,
      chargeBoxId: chargePoint?.chargeBoxId ?? (identity.kind === "legacy" ? identity.chargeBoxId : "desconhecido"),
    };
    wss.handleUpgrade(request, socket, head, (ws) => wss.emit("connection", ws, session, chargePoint));
  } catch (error) {
    console.error("[upgrade] falha ao identificar carregador", error);
    reject(socket, 503, "Service Unavailable");
  }
});

wss.on("connection", (ws: WebSocket, session: Session, chargePoint: { id: string; chargeBoxId: string } | null) => {
  console.log("[connection] carregador conectado", { chargeBoxId: session.chargeBoxId, vinculado: !!chargePoint });
  if (chargePoint) {
    bind(session, chargePoint, ws);
    void prisma.chargePoint.update({ where: { id: chargePoint.id }, data: { lastConnectedAt: new Date() } }).catch(() => undefined);
    logEvent(chargePoint.id, "CONNECTED", "Carregador conectado ao servidor", { data: { ip: session.remoteAddress } });
  }
  ws.on("close", (code, reason) => {
    console.log("[connection] carregador desconectou", { chargeBoxId: session.chargeBoxId, code, reason: reason.toString() });
    const id = session.chargePointId;
    if (id && activeConnections.get(id) === ws) {
      activeConnections.delete(id);
      logEvent(id, "DISCONNECTED", `Carregador desconectou (código ${code})`);
    }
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
      console.log("[message] recebido do carregador", { chargeBoxId: session.chargeBoxId, action });

      // Conexão ainda sem cadastro: revalida a cada mensagem (o admin pode ter vinculado nesse meio tempo).
      if (!session.chargePointId && action !== "BootNotification") {
        const found = await resolveChargePoint(session.identity);
        if (found) bind(session, found, ws);
      }

      let payload: Record<string, unknown> = {};
      if (action === "BootNotification") {
        payload = await handleBoot(session, ws, data);
      } else if (action === "Heartbeat") {
        if (session.chargePointId) await prisma.chargePoint.updateMany({ where: { id: session.chargePointId }, data: { lastHeartbeatAt: new Date() } });
        payload = { currentTime: new Date().toISOString() };
      } else if (action === "StatusNotification") {
        await updateStatus(session, data);
        payload = {};
      } else if (action === "Authorize") {
        payload = { idTagInfo: { status: session.chargePointId ? "Accepted" : "Invalid" } };
      } else if (action === "StartTransaction") {
        payload = await startTransaction(session, data);
      } else if (action === "MeterValues") {
        await updateMeterValues(data);
        payload = {};
      } else if (action === "StopTransaction") {
        await closeTransaction(session, data);
        payload = { idTagInfo: { status: "Accepted" } };
      } else {
        payload = {};
      }
      ws.send(JSON.stringify([3, messageId, payload] satisfies OcppResult));
    } catch (error) {
      console.error("Falha ao processar mensagem OCPP", { chargeBoxId: session.chargeBoxId, error });
      logEvent(session.chargePointId, "ERROR", `Falha ao processar mensagem: ${error instanceof Error ? error.message : "erro desconhecido"}`);
    }
  });
});

/* ------------------------------- manutenção -------------------------------- */

const EVENT_RETENTION_DAYS = Number(process.env.EVENT_RETENTION_DAYS || 90);
async function pruneOldRecords() {
  const eventsBefore = new Date(Date.now() - EVENT_RETENTION_DAYS * 86_400_000);
  const discoveredBefore = new Date(Date.now() - 30 * 86_400_000);
  try {
    const [events, discovered] = await Promise.all([
      prisma.chargePointEvent.deleteMany({ where: { createdAt: { lt: eventsBefore } } }),
      prisma.discoveredChargePoint.deleteMany({ where: { lastSeenAt: { lt: discoveredBefore } } }),
    ]);
    console.log("[manutenção] limpeza concluída", { events: events.count, discovered: discovered.count });
  } catch (error) { console.error("[manutenção] falha na limpeza", error); }
}
void pruneOldRecords();
setInterval(pruneOldRecords, 24 * 60 * 60 * 1000).unref();

const port = Number(process.env.PORT || 3001);
server.listen(port, "0.0.0.0", () => console.log(`OCPP Central System ouvindo na porta ${port}`));

async function shutdown() {
  for (const connection of activeConnections.values()) connection.close(1001, "Servidor reiniciando");
  await prisma.$disconnect();
  server.close(() => process.exit(0));
}
process.on("SIGTERM", shutdown);
process.on("SIGINT", shutdown);
