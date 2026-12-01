# イベント駆動マイクロサービス入門

Docker Compose で Kafka、注文サービス、在庫サービスを起動する最小の学習用アプリです。注文を受けると `OrderCreated` イベントを Kafka の `orders` トピックに送り、在庫サービスが非同期で在庫数を更新します。

中学生にもわかるように、このアプリの仕組みを説明した[やさしい解説](docs/はじめてのイベント駆動.md)もあります。

## 起動

Docker Desktop（Docker Compose を含む）が必要です。リポジトリのルートで実行します。

```powershell
docker compose up --build
```

Kafka が healthy になると、Compose が `orders` トピックを作成してから2つのサービスを起動します。初回はイメージと依存パッケージのダウンロードに時間がかかります。

## 注文を送る

別の PowerShell ウィンドウで注文を作成します。

```powershell
Invoke-RestMethod -Method Post `
  -Uri http://localhost:3000/orders `
  -ContentType 'application/json' `
  -Body '{"sku":"book-001","quantity":2}'
```

注文サービスは Kafka へのイベント送信後、HTTP 202 を返します。在庫サービスの処理は非同期なので、少し待ってから在庫を確認します。

```powershell
Start-Sleep -Seconds 2
Invoke-RestMethod http://localhost:3001/inventory/book-001
```

在庫は初期値の 10 から 2 減り、`availableQuantity` は `8` になります。サービスのログでもイベント処理を確認できます。

```powershell
docker compose logs -f order-service inventory-service
```

## 何が起きているか

1. `POST /orders` が注文を受け付け、`OrderCreated` イベントを `orders` トピックに発行します。
2. 注文サービスは Kafka がイベントを受け取った時点で HTTP 202 を返します。在庫更新の完了は待ちません。
3. 在庫サービスがイベントを購読し、対象 SKU の数量を減らします。
4. `GET /inventory/{sku}` で更新後の在庫を確認します。

このように、注文サービスと在庫サービスは HTTP で直接呼び合わず、Kafka を介して非同期に連携します。そのため注文受け付けと在庫更新の間には時間差があり、結果整合性になります。

## テスト

```powershell
npm test
```

`npm run build` を実行すると、TypeScript の型チェックと JavaScript へのビルドを行います。生成されたファイルは `dist/` に出力されます。

## 構成と注意点

- Apache Kafka 4.4.0（KRaft、単一ノード）
- Node.js 24 と Confluent の Kafka JavaScript クライアント 1.11.0
- TypeScript で記述し、Docker イメージのビルド時に JavaScript へコンパイル
- 注文 API: `http://localhost:3000`
- 在庫 API: `http://localhost:3001`
- 在庫データはメモリ上だけに保持されます。サービスを再起動すると初期値に戻るため、本番向けの永続化・冗長化・認証・トランザクション処理は含みません。

停止するには `Ctrl+C` を押します。Compose のコンテナも削除する場合は `docker compose down` を実行してください。
