# Spanner 互換分散データベース (mini-spanner)

Docker で動作する Cloud Spanner 互換の分散データベース実装。
Spanner 公式 gRPC API と互換性を持ち、複数ノードで Raft により合意・複製し、データを永続化する。

## 1. 設計目標

| 項目 | 方針 |
|------|------|
| API 互換性 | Spanner 公式 gRPC (`google.spanner.v1`, `*.admin.database.v1`, `*.admin.instance.v1`) に準拠。**既存の Spanner ライブラリが変更なしで接続できること**が必須要件。公式 Go クライアント `cloud.google.com/go/spanner`、Spanner JDBC、spanner-cli、Python クライアント等は `endpoint` を本サーバ (`host:9010`) に向けるだけで動作する。公式 proto 生成済みパッケージ (`google.golang.org/genproto/googleapis/spanner/...`) を gRPC サービス実装の IF として直接利用 |
| データモデル | GoogleSQL 方言のサブセット (主キー必須、インターリーブドテーブル、CRUD) |
| 分散 | Raft (hashicorp/raft) でリーダー based 複製。1 リーダー + N フォロワー |
| 永続化 | 各ノードに SQLite (modernc.org/sqlite, pure Go) でローカル永続化 |
| Change streams | DDL で定義、データ変更時に内部テーブルへレコード記録、API で読み取り |
| デプロイ | Docker / docker-compose で 3 ノードクラスタを起動 |

## 2. 全体アーキテクチャ

```
                  +-----------------------------+
                  |  Spanner Client (gRPC)      |
                  |  (公式 cloud.google.com/go) |
                  +--------------+--------------+
                                 | gRPC (TLS 無し)
                                 v
   +---------------------------+---------------------------+
   |          Node1 (Leader)  gRPC :9010                   |
   |  +-------------------------------------------------+ |
   |  | Spanner gRPC Service (instance/db/session/SQL) | |
   |  +----------------------+--------------------------+ |
   |                         | apply                     |
   |  +----------------------v--------------------------+ |
   |  |  Raft (hashicorp/raft)  leader=fwd writes       | |
   |  +----+-------------+-------------+----------------+ |
   |       | replication | replication |                  |
   +-------+-------------+-------------+------------------+
           |                           |
   +-------v---------+         +-------v---------+
   |  Node2 (Follower)|         | Node3 (Follower)|
   |  Raft :9020      |         | Raft :9030      |
   |  gRPC :9010      |         | gRPC :9010      |
   |  SQLite ローカル |         | SQLite ローカル |
   +------------------+         +------------------+
```

- クライアントはどのノードの gRPC にも接続可能。
- 書き込み要求を受けたノードはリーダーに転送 (Raft `Apply`)。
- リーダーが Raft ログを複製。確定後、全ノードの FSM が同一順序で SQLite に適用。
- 読み取りは受信ノードのローカル SQLite から (linearizable にはリーダー確認で強化、初版は leader-read)。

## 3. パッケージ構成

```
mini-spanner/
  cmd/
    server/            # main: gRPC + Raft 起動
      main.go
  internal/
    api/               # gRPC サービス実装 (Spanner/DatabaseAdmin/InstanceAdmin)
    spannerpb          # proto 生成コード (公式パッケージを再利用)
    raftnode/          # Raft ノード・FSM・トランスポート
    store/             # SQLite ストレージエンジン
    schema/            # DDL パーサ・スキーマ管理・型変換
    session/           # セッション・トランザクション管理
    changestream/      # 変更レコード生成・読み取り
    spannertype/       # Spanner 型 ↔ SQLite 型 変換
  Dockerfile
  docker-compose.yml
  go.mod
```

## 4. データモデル・型マッピング

Spanner DDL をパースし、各テーブルを SQLite テーブルとして表現。

| Spanner 型 | SQLite 格納型 | 備考 |
|------------|---------------|------|
| BOOL | INTEGER (0/1) | |
| INT64 | INTEGER | |
| FLOAT64 | REAL | |
| FLOAT32 | REAL | |
| STRING(N)/(MAX) | TEXT | |
| BYTES(N)/(MAX) | BLOB | |
| TIMESTAMP | TEXT | RFC3339ナノ秒 |
| DATE | TEXT | YYYY-MM-DD |
| NUMERIC | TEXT | 文字列表現 |
| JSON | TEXT | |
| ARRAY\<T\> | TEXT | JSON エンコード |
| commit_ts (`OPTIONS(allow_commit_timestamp=true)`) | TEXT | COMMIT 時にタイムスタンプ注入 |

- 主キーは SQLite の `PRIMARY KEY` として設定。
- インターリーブドテーブルは、子テーブルの PK に親 PK を prefix 含める制約のみ適用 (物理 co-location は Raft 共通ログで同等)。

## 5. Raft による複製モデル

- すべての **スキーマ変更 (DDL)** と **データ変更 (DML / Mutation)** は Raft ログ経由で複製。
- FSM コマンド種別:
  - `CreateInstance`, `CreateDatabase`, `UpdateDatabaseDdl`, `DropDatabase`
  - `ExecuteDml` (トランザクション内の逐次実行用バッチ)
  - `CommitMutations` (Mutation 列)
  - `BeginTx` / `CommitTx` / `RollbackTx` (分散 Tx の状態)
- 各ノードの FSM は同一の SQLite へ **同一順序** で適用 → 状態収束。
- FSM の適用は SQLite トランザクション内で行い atomic を保証。

### 初版の整合性レベル
- **書き込み**: リーダー経由のみ。`Apply` 完了で ACK。
- **読み取り**: リーダーノードのローカル読み取り = linearizable。
- フォロワー転送読み取りは eventual (後続フェーズで `ReadIndex` 強化可)。

## 6. セッション・トランザクション

- `Session`: DB 単位で作成。UUID ベースの名前 (`projects/.../databases/.../sessions/<uuid>`)。
- `Transaction`: 単一リーダー上で SQLite トランザクションとして実装。
  - Read/Write: `Begin` → `ExecuteSql`/`Read` → `Commit`。
  - 単一 SQL 実行 (`single_use`) は内部で暗黙 Tx。
- タイムスタンプ: TrueTime の代替としてリーダーのクロックを `commit_ts` に使用。

## 7. Change Streams

### DDL
```sql
CREATE CHANGE STREAM MyStream
  FOR ALL
  OPTIONS (
    retention_period = '7d',
    value_capture_type = 'OLD_AND_NEW_VALUES'
  );
```

### レコード生成
- 書き込み FSM 適用時に、該当トランザクション内の変更を解析し、内部テーブル `_change_stream_records_<name>` にレコード挿入。
- 1 行に 1 レコード: `(partition_token, record_seq, commit_timestamp, transaction_id, table_name, mod_type, primary_key_json, old_values_json, new_values_json)`。

### 読み取り API
- Spanner 互換の `ChangeStream` 読み取りは `ExecuteSql` 経由の TVF (`SELECT * FROM READ_my_stream(...)`)。
- 本実装ではこの TVF を内部関数として解釈し、内部テーブルから該当区間をストリーミング返却。

## 8. Docker 構成

- `Dockerfile`: Go バイナリを multi-stage build。イメージにはバイナリのみ。
- `docker-compose.yml`: `node1`/`node2`/`node3` の 3 サービス。各ノード:
  - gRPC `:9010`
  - Raft `:9020` (ノード間)
  - データボリューム `/data`
- 起動順序: node1 が bootstrap、node2/3 が `VoterJoin` でクラスタへ参加。

## 9. 検証戦略 (エミュレータとの比較)

1. 同一テストスクリプトを、公式 Spanner Emulator と mini-spanner の両方に適用。
2. 以下を比較:
   - DDL 受理可否
   - INSERT/UPDATE/DELETE 結果
   - SELECT 結果行・型
   - Change Stream から読める変更レコードの整合性
3. 検証スクリプトは Go テスト (`test/compat/`) として実装、`SPANNER_TARGET` 環境変数で接続先切替。

## 10. スコープ外 (初版)
- PostgreSQL 方言
- TrueTime / 外部一貫性の厳密保証 (リーダークロック基準)
- 自動スプリット / マルチ Raft グループ (単一 Raft クラスタで全データ複製)
- バックアップ/リストア、IAM、CMLEK、Vector/Graph 等
