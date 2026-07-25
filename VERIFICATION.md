# 検証パターンとテスト戦略

mini-spanner の Spanner 互換性と分散機能を体系的に検証するためのテスト一式。
公式 Spanner Emulator（`gcr.io/google-cloud/spanner-emulator`）と mini-spanner の
両方に対して同じテストを実行し、互換性を確認する。

## 1. 検証レイヤーとテスト対応

| # | 検証レイヤー | テストファイル | エミュレータ比較 |
|---|--------------|----------------|------------------|
| L1 | 基本 CRUD（Instance/Database/DDL/Mutation/DML/SELECT） | `crud_test.go` | ○ |
| L2 | データ型（INT64/STRING/BYTES/BOOL/FLOAT64/TIMESTAMP/DATE/NUMERIC/JSON/ARRAY） | `types_test.go` | ○ |
| L3 | トランザクション（ReadWriteTransaction/単独DML/BatchDML/Mutation） | `transaction_test.go` | ○ |
| L4 | ポイントリード / インデックスリード / キーレンジ | `read_test.go` | ○ |
| L5 | Change Stream（レコード生成・読み取りTVF） | `changestream_test.go` | △（簡易） |
| L6 | 分散レプリケーション（3ノード間データ同期） | `cluster_test.go` | — |
| L7 | フェイルオーバー（リーダー停止→新リーダー書き込み） | `cluster_test.go` | — |

凡例: ○ = 公式エミュレータと同一テストで比較, △ = 簡易比較, — = mini-spanner固有

## 2. テスト実行方法

### 共通設定
- 環境変数 `SPANNER_HOST` で接続先を切り替え（既定 `localhost:9010`）。
- 環境変数 `SPANNER_PROJECT` でプロジェクトID（既定 `test-project`）。
- 各テストは固有のデータベース名を使い、並列でも安全。

### mini-spanner (3ノード) に対して実行
```powershell
# クラスタ起動
docker compose up -d --build
# テスト実行（リーダーノードを指定）
$env:SPANNER_HOST="localhost:9010"
go test ./test/compat/... -v
```

### 公式エミュレータに対して実行（比較用）
```powershell
# 公式エミュレータを起動
docker run -d --name spanner-emulator -p 9010:9010 -p 9020:9020 gcr.io/google-cloud/spanner-emulator
$env:SPANNER_HOST="localhost:9010"
go test ./test/compat/... -v -run "TestCRUD|TestTypes|TestTransaction|TestRead"
```

> 注: `gcr.io` からの pull に Artifact Registry API の有効化が必要な環境
> では、代わりに `gcloud emulators spanner start --host-port=localhost:9010`
> (Cloud SDK 同梱の Java エミュレータ) を使って同じテストを走らせられる。
> テストコードは `SPANNER_HOST` だけで接続先を切り替えるため、公式エミュレータ
> でも mini-spanner でも同一の検証が可能。

### 検証結果（実機）

| レイヤー | テスト | 公式Goクライアント against mini-spanner(3ノード) |
|----------|--------|---------------------------------------------------|
| L1 基本 CRUD | TestMutation_InsertUpdateDelete / TestDML_InsertQuery / TestSelect_PointRead | ✅ PASS |
| L2 データ型 | TestTypes_Scalar / TestTypes_Array / TestTypes_Null / TestTypes_Timestamp | ✅ PASS |
| L3 トランザクション | TestRWTransaction_AtomicMultipleDML / TestBatchDML / TestReadOnly_SingleUse | ✅ PASS |
| L4 リード | TestRead_KeySet / TestQuery_OrderBy / TestUpdate_Delete | ✅ PASS |
| L5 Change Stream | TestChangeStream_ForAll / TestChangeStream_TableSpecific | ✅ PASS |
| L6 レプリケーション | TestCluster_Replication | ✅ PASS |
| L7 フェイルオーバー | TestCluster_Failover | ✅ PASS |

### 分散機能テスト（mini-spanner限定）
```powershell
go test ./test/compat/... -v -run "TestCluster"
```

## Java client verification

The JUnit 5 integration test in `java-verify/` is run as a disposable Compose service. It creates
the dedicated instance/database and initial DDL on every run. If `java-instance` exists, the test
deletes it and creates it again before creating `java-db`; as compatibility cleanup it also drops
the dedicated database first if present. This keeps the Admin and initial-DDL paths in the
verification. It removes SingerId 1, 2, and 3 before each test and verifies Mutation, point read,
read-write DML, query, batch DML, update, and count.

```bash
docker compose up -d --build
docker compose --profile verify run --rm --build java-verify
```

Expected result: Maven reports the JUnit test as passed and the Compose command returns exit code
0. The test uses `SPANNER_HOSTS` and retries follower/startup responses for up to 90 seconds while
probing `node1`, `node2`, and `node3`. Each CreateInstance/CreateDatabase wait is capped at 10
seconds (or the remaining overall budget), and SDK administrative retries are disabled so the
outer budget remains effective; a test failure produces a non-zero exit code.

## 3. 検証パターン詳細

### L1 基本 CRUD
- `CreateInstance` → `CreateDatabase` → `UpdateDatabaseDdl(CREATE TABLE)` が成功
- Mutation による `Insert` / `Update` / `InsertOrUpdate` / `Replace` / `Delete`
- DML による `INSERT` / `UPDATE` / `DELETE`
- `SELECT` で挿入データが読める
- `SELECT ... WHERE PK =` のポイント取得
- `ORDER BY` で主キー順ソート

### L2 データ型
各 Spanner 型のラウンドトリップ（書いて読んで一致）：
- `INT64`, `STRING(N)`, `STRING(MAX)`, `BYTES(N)`, `BOOL`, `FLOAT64`, `FLOAT32`
- `TIMESTAMP`, `DATE`, `NUMERIC`, `JSON`
- `ARRAY<INT64>`, `ARRAY<STRING(N)>`
- `NULL` 許容列への null 書き込み/読み出し

### L3 トランザクション
- `ReadWriteTransaction` 内で複数 DML → Commit で atomic 適用
- 単独 `client.Apply(Mutation)`（暗黙 single-use トランザクション）
- `ExecuteBatchDml`（複数 DML の一括実行）
- 読み取り専用 `client.Single()` スナップショット読み取り

### L4 リード操作
- `ReadRow`（ポイントリード: 主キー指定）
- `Read`（キーセット: 複数キー / 全件 / レンジ）
- `Query`（SQL ベース）
- 主キー順ソートの確認

### L5 Change Stream
- `CREATE CHANGE STREAM x FOR ALL` で全テーブル監視
- `CREATE CHANGE STREAM y FOR Singers` で特定テーブル監視
- Mutation INSERT 後、`READ_<stream>(...)` TVF で変更レコード取得
- レコードの `mod_type`, `primary_key`, `new_values` 検証
- 複数ストリームの独立動作

### L6 分散レプリケーション
- リーダーノードに書き込んだデータが、全フォロワーノードから読める
- レプリカ数 = クラスタサイズ（3ノード）

### L7 フェイルオーバー
- リーダーノード停止 → クラスタが新リーダー選出
- 新リーダー経由で書き込み成功
- 停止ノード復帰後、Raft ログ再生でデータ同期

## 4. テストの構造

```
test/compat/
  harness.go              # 共通セットアップ（クライアント/インスタンス/DB）
  crud_test.go            # L1
  types_test.go           # L2
  transaction_test.go     # L3
  read_test.go            # L4
  changestream_test.go    # L5
  cluster_test.go         # L6, L7 (build tag: cluster)
```

`harness.go` は `SPANNER_HOST` を見て `spanner.NewClient` 等を `option.WithEndpoint`
＋エミュレータモードで構築する。これにより、mini-spanner と公式エミュレータの
両方で同一テストが動く。
