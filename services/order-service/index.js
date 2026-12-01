const { randomUUID } = require('node:crypto');
const { createServer } = require('node:http');
const { Kafka } = require('@confluentinc/kafka-javascript').KafkaJS;

// Docker Compose 内では Kafka のサービス名（broker）を使って接続する。
const port = Number(process.env.PORT ?? 3000);
const brokers = process.env.KAFKA_BROKERS ?? 'localhost:9092';
const producer = new Kafka().producer({
  'bootstrap.servers': brokers,
  'client.id': 'order-service',
});

// HTTP API の応答を JSON に統一する。
function sendJson(response, statusCode, body) {
  response.writeHead(statusCode, { 'content-type': 'application/json; charset=utf-8' });
  response.end(JSON.stringify(body));
}

// リクエスト本文を読み込み、サイズを制限したうえで JSON として解析する。
async function readJson(request) {
  let body = '';
  for await (const chunk of request) {
    body += chunk;
    if (body.length > 10_000) {
      throw new Error('Request body is too large');
    }
  }
  return JSON.parse(body);
}

async function handleRequest(request, response) {
  const url = new URL(request.url, 'http://localhost');

  // Compose のヘルスチェック用エンドポイント。
  if (request.method === 'GET' && url.pathname === '/health') {
    return sendJson(response, 200, { status: 'ok' });
  }

  // このサービスが受け付けるのは注文作成 API のみ。
  if (request.method !== 'POST' || url.pathname !== '/orders') {
    return sendJson(response, 404, { error: 'Not found' });
  }

  // JSON が壊れている場合は 400、本文が大きすぎる場合は 413 を返す。
  let order;
  try {
    order = await readJson(request);
  } catch (error) {
    const statusCode = error.message === 'Request body is too large' ? 413 : 400;
    return sendJson(response, statusCode, { error: 'Invalid JSON request body' });
  }

  // SKU と注文数量を確認してからイベントを作る。
  if (
    typeof order.sku !== 'string' ||
    order.sku.trim().length === 0 ||
    order.sku.length > 64 ||
    !Number.isSafeInteger(order.quantity) ||
    order.quantity <= 0
  ) {
    return sendJson(response, 400, {
      error: 'sku must be a non-empty string (up to 64 characters) and quantity must be a positive integer',
    });
  }

  // 注文そのものではなく、「注文が作成された」という事実をイベントとして送る。
  const event = {
    eventId: randomUUID(),
    eventType: 'OrderCreated',
    occurredAt: new Date().toISOString(),
    data: {
      orderId: randomUUID(),
      sku: order.sku.trim(),
      quantity: order.quantity,
    },
  };

  // Kafka がイベントを受け取るまで待つ。在庫更新の完了までは待たない。
  await producer.send({
    topic: 'orders',
    messages: [{ key: event.data.orderId, value: JSON.stringify(event) }],
  });

  // 202 は注文を受け付けたことを示す。在庫は別サービスが後から更新する。
  return sendJson(response, 202, {
    message: 'Order accepted; inventory will be updated asynchronously',
    orderId: event.data.orderId,
    eventId: event.eventId,
  });
}

const server = createServer((request, response) => {
  // Kafka 送信などの非同期処理で起きたエラーを記録し、HTTP エラーとして返す。
  handleRequest(request, response).catch((error) => {
    console.error('Request failed:', error);
    if (!response.headersSent) {
      sendJson(response, 500, { error: 'Internal server error' });
    } else {
      response.destroy(error);
    }
  });
});

async function start() {
  // Kafka に接続してから API の受付を開始する。
  await producer.connect();
  server.listen(port, '0.0.0.0', () => {
    console.log(`Order service listening on port ${port}; Kafka broker: ${brokers}`);
  });
}

// 終了時は HTTP サーバーと Kafka プロデューサーを停止する。
async function stop() {
  server.close();
  await producer.disconnect();
}

process.on('SIGINT', () => stop().then(() => process.exit(0)));
process.on('SIGTERM', () => stop().then(() => process.exit(0)));

start().catch((error) => {
  console.error('Order service failed to start:', error);
  process.exit(1);
});
