# mini-spanner

Docker で動作する **Cloud Spanner 互換の分散データベース**。
Google が公開している Spanner の gRPC プロトコル（`google.spanner.v1` 等）に準拠し、
**既存の Spanner クライアントライブラリ（Go / Java / Python / Node.js / Ruby / JDBC 等）が
コード変更なしで接続できる**。複数ノードで Raft 合意によりデータを複製し、永続化する。

> **Spanner 本番機能の完全再現ではなく、主要機能のサブセットを SQLite 上に実装した
> 学習・検証向け実装** であることに注意。

## 主な機能

| カテゴリ | 機能 |
|----------|------|
| **API 互換** | Spanner / DatabaseAdmin / InstanceAdmin / longrunning.Operations の各 gRPC サービス |
| **データ操作** | Mutation (Insert/Update/InsertOrUpdate/Replace/Delete), DML, BatchDML, **BatchWrite** |
| **読み取り** | Read / ReadRow / Query / StreamingRead, 主キーソート |
| **データ型** | INT64, FLOAT64, FLOAT32, BOOL, STRING, BYTES, TIMESTAMP, DATE, NUMERIC, JSON, **ARRAY**, NULL |
| **スキーマ** | CREATE/ALTER/DROP TABLE, PRIMARY KEY, **INTERLEAVE IN PARENT (ON DELETE CASCADE)**, CREATE INDEX |
| **Change Streams** | CREATE CHANGE STREAM, `READ_<stream>(...)` TVF |
| **ベクトル検索** | ARRAY<FLOAT32>, `EUCLIDEAN_DISTANCE` / `COSINE_DISTANCE` / `DOT_PRODUCT` |
| **全文検索** | TOKENLIST 型, `TOKENIZE_FULLTEXT` / `SEARCH` / `SCORE` |
| **Spanner Graph** | CREATE PROPERTY GRAPH, `GRAPH_TABLE(MATCH ...)` GQL → SQL 変換 |
| **分散** | hashicorp/raft による 3 ノードレプリケーション + リーダーフェイルオーバー |
| **永続化** | SQLite (modernc.org/sqlite, pure Go) + Docker ボリューム |

## クイックスタート

### 1. クラスタ起動

```powershell
docker compose up -d --build
```

3 ノード（node1/2/3）が起動し、Raft クラスタを形成する。
- gRPC: `localhost:9010` (node1), `:9011` (node2), `:9012` (node3)
- Raft: ノード間 `:9020`

### 2. Go クライアントで接続

`SPANNER_EMULATOR_HOST` を設定すれば、公式クライアントが自動的に
insecure + 認証スキップで接続する。

```go
import "cloud.google.com/go/spanner"
import "google.golang.org/api/option"
import "google.golang.org/grpc"
import "google.golang.org/grpc/credentials/insecure"

os.Setenv("SPANNER_EMULATOR_HOST", "localhost:9010")
client, _ := spanner.NewClient(ctx,
    "projects/test-project/instances/test-instance/databases/test-db")
```

リポジトリ添付の検証用バイナリですぐ試せる:
```powershell
# 単体 CRUD 検証
go build -o tester.exe ./cmd/tester
$env:SPANNER_EMULATOR_HOST="localhost:9010"; .\tester.exe
```

### 3. Java client verification (Docker)

Start the cluster, then run the one-shot JUnit 5 verification container:

```bash
docker compose up -d --build
docker compose --profile verify run --rm --build java-verify
```

The Maven test exits non-zero on failure. It joins the `spanner` Docker network and tries every
`SPANNER_HOSTS` candidate (`node1:9010,node2:9010,node3:9010`) until it reaches the current Raft
leader. For each run it creates the dedicated `java-instance`; if that instance already exists, it
deletes and recreates it before creating `java-db` and its initial DDL. Administrative operations
are limited to 10 seconds per candidate (and an overall 90-second startup budget). For a local
Maven run, set `SPANNER_HOSTS` (or `-Dspanner.hosts=localhost:9010`) to a reachable endpoint.

## アーキテクチャ

```
                +-----------------------------+
                |  Spanner Client (gRPC)      |
                |  Go / Java / Python / ...   |
                +--------------+--------------+
                               | gRPC :9010 (plaintext)
                               v
   +---------------------------+---------------------------+
   |          Node1 (Leader)                                  |
   |  +-------------------------------------------------+    |
   |  | Spanner gRPC Service (instance/db/session/SQL)  |    |
   |  +----------------------+--------------------------+    |
   |  |  Raft (hashicorp/raft) leader=fwd writes         |    |
   |  +----+-------------+-------------+----------------+    |
   +-------+-------------+-------------+-----------------------+
           | replication | replication |
   +-------v---------+         +-------v---------+
   |  Node2 (Follower)|         | Node3 (Follower)|
   |  SQLite ローカル |         | SQLite ローカル |
   +------------------+         +------------------+
```

- 書き込みはリーダーが受け付け、Raft ログ経由で全ノードに複製
- FSM が各ノードの SQLite に同一順序で適用（状態収束）
- リーダー障害時に自動フェイルオーバー、復帰ノードはログ再生で同期

詳細は [DESIGN.md](DESIGN.md) を参照。

## パッケージ構成

```
cmd/
  server/      # エントリポイント（gRPC + Raft 起動）
  tester/      # Go クライアント CRUD 検証
  reader/      # フォロワーからの読み取り検証
  writer/      # フェイルオーバー時の書き込み検証
  csreader/    # Change Stream 読み取り検証
internal/
  api/         # gRPC サービス実装 (Spanner/DatabaseAdmin/InstanceAdmin)
  engine/      # DML/Mutation/SELECT/Read エンジン + GRAPH_TABLE 変換
  schema/      # DDL パーサ・スキーマ管理
  spannertype/ # Spanner 型 <-> SQLite 型 変換
  store/       # SQLite 永続化 + スキーマ差分適用 + インターリーブトリガ
  session/     # セッション・トランザクション管理
  raftnode/    # Raft ノード・FSM・コマンド複製
  sqlfuncs/    # SQLite カスタム関数 (ベクトル距離 / 全文検索)
  graph/       # Spanner Graph (CREATE PROPERTY GRAPH + GQL)
test/compat/   # 互換性テスト一式 (Go testing)
java-verify/   # Java クライアント検証
```

## 検証

検証パターンと実行方法は [VERIFICATION.md](VERIFICATION.md) を参照。
全レイヤー（CRUD / データ型 / トランザクション / リード / Change Stream /
ベクトル / 全文検索 / Graph / レプリケーション / フェイルオーバー）のテストが
Go の `testing` で実装されている。

```powershell
# リーダーを特定してからテスト実行
$env:SPANNER_HOST="localhost:9010"
go test ./test/compat/...                      # 単体互換テスト
go test -tags=cluster ./test/compat/...        # 分散・フェイルオーバーテスト
```

## 制限事項

- PostgreSQL 方言は未サポート（GoogleSQL 方言のみ）
- TrueTime / 厳密な外部一貫性は未保証（リーダークロック基準）
- 自動スプリット / マルチ Raft グループ（単一 Raft クラスタで全データ複製）
- バックアップ/リストア、IAM、CMEK、フル Text Search インデックス構造等は未実装

## ライセンス

このプロジェクトは学習・検証目的のサンプル実装です。
