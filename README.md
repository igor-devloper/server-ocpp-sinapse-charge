# OCPP Central System

Serviço WebSocket OCPP 1.6 da Sinapse Charge, preparado para Railway.

## Desenvolvimento

1. Copie `.env.example` para `.env` e use a mesma `DATABASE_URL` do painel.
2. Execute `npm install`, `npm run prisma:generate` e `npm run dev`.
3. Conecte o carregador em `ws://localhost:3001/ocpp/{chargeBoxId}` usando o subprotocolo `ocpp1.6`.

## Railway

Crie um serviço a partir deste diretório/repositório. Build: `npm run build`. Start: `npm start`.
Cadastre `DATABASE_URL`, `OCPP_SERVICE_SECRET` e `NEXT_SERVER_URL`. A porta é fornecida automaticamente em `PORT`.
