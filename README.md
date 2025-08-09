rust-web: Axum + SQLx + Tokio で作るシンプルな監視 Web アプリ

このリポジトリは Rust の非同期開発を学ぶための実践的なサンプルです。HTTP サーバー（Axum）と SQLite（SQLx）、バックグラウンドワーカー（Tokio）で「URL 監視」を行い、結果を SSE で配信します。

主な機能と技術スタック
- Axum: REST API と Server-Sent Events（SSE）
- SQLx + SQLite: データ保存、マイグレーション
- Tokio: 非同期タスク、チャネル、タイマー
- tracing: ロギングと観測

動作要件
- Rust ツールチェーン: stable 1.89.0（`rust-toolchain.toml` 参照）
- Cargo が使える環境（Linux/macOS/Windows）

クイックスタート（動かし方）
1) 依存関係の取得とビルド
```bash
cargo build
```

2) サーバー起動（デフォルトで 127.0.0.1:3000）
```bash
# 任意: ログ詳細化
RUST_LOG=info,sqlx=warn,axum=info \
  cargo run
```

3) 動作確認
```bash
curl -s http://127.0.0.1:3000/
curl -s http://127.0.0.1:3000/health | jq .
```

4) 停止
- ターミナルで Ctrl+C。サーバーとワーカーはグレースフルシャットダウンします。

## ポート指定の起動方法

- 固定ポートで起動（例: 5000）
```bash
RUST_WEB_ADDR=127.0.0.1:5000 cargo run
```

- 全インターフェイスで公開（LAN 等から到達可能になるため注意）
```bash
RUST_WEB_ADDR=0.0.0.0:3000 cargo run
```

- 空きポートを OS に自動割当（起動ログに実際のポートが表示されます）
```bash
RUST_WEB_ADDR=127.0.0.1:0 cargo run
```

環境変数
- DATABASE_URL: 既定は `sqlite://data/app.db`。フォルダは自動作成されます。
- RUST_LOG: 例 `RUST_LOG=info,sqlx=warn,axum=info`
- RUST_WEB_ADDR: バインド先のアドレス（既定 `127.0.0.1:3000`）
  - `127.0.0.1:0` を指定すると OS が空きポートを自動割当します。起動時ログに実際のポートが表示されます。

API 概要
- GET /: 稼働確認（プレーンテキスト "rust-web: up"）
- GET /health: `{ "status": "ok", "db": "ok|error" }`
- POST /monitors: 監視項目の作成
  - Body: `{ name: string, url: http(s) URL, interval_sec: 5..=86400 }`
  - 成功: `201 Created` + `Location: /monitors/{id}`
  - エラー: `400` バリデーション、`415` Content-Type なし、`422` JSON 型不一致
- GET /monitors: 監視項目一覧（`[{ id, name, url, interval_sec }]`）
- GET /monitors/:id: 監視項目取得（存在しないと `404`）
- PUT /monitors/:id: 監視項目更新（リクエストは POST と同スキーマ）
- DELETE /monitors/:id: 削除（`204`／なければ `404`）

## 試してみる（curl コマンド例）

以下ではサーバーが `127.0.0.1:5000` で動いている前提です。必要に応じてポートは読み替えてください。

```bash
# ベースURL（必要なら変更）
BASE=http://127.0.0.1:5000

# 稼働確認
curl -sS "$BASE/"
curl -sS "$BASE/health" | jq .

# 監視の作成（201 + Locationヘッダー期待）
curl -sS -i \
  -H 'Content-Type: application/json' \
  -d '{"name":"hoge","url":"https://example.com","interval_sec":60}' \
  "$BASE/monitors"

# 一覧取得
curl -sS "$BASE/monitors" | jq .

# IDを指定して取得（例: 1）
curl -sS "$BASE/monitors/1" | jq . || true

# 更新（全フィールド必須）
curl -sS -i \
  -H 'Content-Type: application/json' \
  -X PUT \
  -d '{"name":"new","url":"https://example.org","interval_sec":120}' \
  "$BASE/monitors/1"

# 削除
curl -sS -i -X DELETE "$BASE/monitors/1"

# SSE（イベント購読、Ctrl+Cで終了）
curl -N "$BASE/events"
```

SSE（Server-Sent Events）
- GET /events: チェック結果をストリーム配信
  - 各イベントの JSON: `{ monitor_id, ok, latency_ms?, status_code?, error? }`
  - 例（ターミナル）
    ```bash
    curl -N http://127.0.0.1:3000/events
    ```
  - 例（ブラウザ）
    ```js
    const es = new EventSource('/events');
    es.onmessage = (e) => console.log(JSON.parse(e.data));
    ```
- GET /events/test-once: 1 件だけ返してクローズ（テスト用）

### /events のイベント JSON 例

ストリームは `text/event-stream` 形式で、各行は以下のように届きます（`data:` の後ろが JSON 本文）。

```
data: {"monitor_id":1,"ok":true,"latency_ms":125,"status_code":200,"error":null}
```

フィールドの意味:
- monitor_id: 監視ID
- ok: 成功/失敗（HTTP 2xx なら true）
- latency_ms: リクエスト往復時間（ミリ秒）
- status_code: HTTP ステータスコード（失敗やタイムアウト時は null）
- error: エラー文字列（タイムアウト等の理由。成功時は null）

バックグラウンドワーカー（仕組み）
- `main.rs` から HTTP サーバーと並行で起動
- 一定間隔で「実行期限が来た監視」を抽出し HTTP GET を実施
- 結果を `checks` テーブルに保存し、SSE 用に broadcast で配信
- セマフォで同時実行数を制限、`FuturesUnordered` で並列化
- 停止シグナルで安全に終了

データモデル（SQLite）
- monitors(id, name, url, interval_sec, created_at, updated_at)
- checks(id, monitor_id, ts, status_code, ok, latency_ms, error)

マイグレーション
- `./migrations` の SQL を起動時に自動適用（`sqlx::migrate!`）
- 追加や変更は `migrations/` にファイルを追加してください

テストのやり方
- すべてのテストを実行
```bash
cargo test
```

- ログを出しつつテスト（必要に応じて環境変数を付与）
```bash
RUST_LOG=info cargo test -- --nocapture
```

- 特定のテストだけ実行
```bash
cargo test worker_records_http_status_and_timeouts
```

- ビルドのみ（テストコンパイルまで）
```bash
cargo test --no-run
```

コードベースの説明
- `src/main.rs`: エントリポイント。DB 初期化、マイグレーション、SSE チャネル作成、ルーター起動、ワーカー起動、グレースフルシャットダウン
- `src/routes.rs`: ルーティングとハンドラ（`/`, `/health`, `/monitors` CRUD, `/events` SSE）。入力バリデーション、エラーハンドリング、SSE 配信
- `src/db.rs`: SQLite プール初期化（`DATABASE_URL` から）とマイグレーション実行
- `src/worker.rs`: 監視実行ロジック。スケジューリング・並列実行・HTTP タイムアウト・結果保存・イベント送出
- `src/events.rs`: SSE で流すイベント構造体 `CheckEvent`
- `src/error.rs`: 共通エラー型と `IntoResponse` 実装
- `src/lib.rs`: モジュールエクスポート
- `migrations/`: SQL マイグレーション
- `tests/`: ルータ・SSE・ワーカーの統合テスト群

トラブルシュート
- ポート競合: 既に :3000 を使用中のプロセスがある場合は `RUST_WEB_ADDR=127.0.0.1:3001 cargo run` などで回避
- DB ファイルをやり直したい: `rm -f data/app.db`（サーバー停止後）
- 証明書関連/外部通信で失敗: ワーカーは実際に HTTP を行います。ネットワークにアクセスできる環境で実行してください（テストはタイムアウト短め設定）

開発メモ
- フォーマット: `cargo fmt`
- Lint: `cargo clippy -- -D warnings`
- SQLx はランタイム検証（動的モード）。`cargo sqlx prepare` は不要
- 既定ポート: `127.0.0.1:3000`

ライセンス
- このサンプルのライセンスはプロジェクトポリシーに従います（未定義の場合は社内/個人利用前提）。
