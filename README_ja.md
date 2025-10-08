# Dagster株価取得システム

> **Languages / 言語**: [English](README.md) | [日本語](README_ja.md)

Dagsterを使用した株価データの自動取得・処理・保存システムです。

## 🎯 概要

- **対象銘柄**: AAPL, GOOG, META, MSFT, AMZN
- **データソース**: Yahoo Finance API
- **オーケストレーション**: Dagster
- **データ処理**: Apache Spark
- **ストレージ**: MinIO (S3互換)
- **データウェアハウス**: PostgreSQL

## 🏗️ アーキテクチャ

```
[Yahoo Finance API] → [Dagster Pipeline] → [MinIO] → [Spark] → [PostgreSQL]
```

## 🚀 セットアップ

### 1. 依存関係のインストール

```bash
pip install -r requirements.txt
```

### 2. インフラの起動

```bash
docker-compose up -d
```

### 3. Dagster UIアクセス

ブラウザで http://localhost:3000 にアクセス

### 4. 他のサービス

- **MinIO Console**: http://localhost:9001 (minio/minio123)
- **Spark UI**: http://localhost:8080
- **Metabase**: http://localhost:3001

## 📊 データフロー

### 1. データ取得 (Ingestion)
- `api_health_check`: API可用性チェック
- `raw_stock_data_*`: 各銘柄の生データ取得・MinIO保存

### 2. データ変換 (Transformation)  
- `formatted_stock_data_*`: Sparkによる構造化データ変換

### 3. データロード (Loading)
- `stock_dwh_table_*`: PostgreSQLへのデータロード

## 🔧 設定

### リソース設定

- **stock_api_client**: Yahoo Finance API接続
- **minio_client**: MinIOストレージ接続  
- **spark_client**: Spark処理エンジン

### パーティション

- **日次パーティション**: 2024-01-01から開始
- **増分処理**: 新しい日付のデータのみ処理

## 📁 プロジェクト構造

```
dagster_project/
├── assets/              # データアセット定義
│   ├── stock_data.py    # 生データ取得
│   └── transformed_data.py # データ変換
├── resources/           # リソース定義
│   ├── api_client.py    # API接続
│   ├── minio_client.py  # MinIO接続
│   └── spark_client.py  # Spark接続
└── definitions.py       # メイン定義ファイル
```

## 🔍 モニタリング

### Dagster UI機能
- アセット系譜図
- 実行ログ
- メタデータ追跡
- パフォーマンス指標

### カスタムメトリクス
- データ取得件数
- 処理時間
- ファイルサイズ
- エラー率

## ⚙️ 運用

### 手動実行
```bash
# 特定の日付のパーティションを実行
dagster asset materialize --select raw_stock_data_aapl --partition 2024-10-02
```

### バックフィル
```bash
# 過去のデータを一括処理
dagster asset backfill --asset-selection raw_stock_data_* --from 2024-01-01 --to 2024-10-01
```

### スケジュール
- 日次実行: 毎日午後6時（市場クローズ後）
- 週次レポート: 金曜日に週次サマリー

## 🐛 トラブルシューティング

### よくある問題

1. **API制限エラー**
   - レート制限に達した場合は時間をおいて再実行

2. **Spark接続エラー**  
   - Sparkクラスターが起動しているか確認
   - ネットワーク設定を確認

3. **MinIO接続エラー**
   - 認証情報を確認
   - バケットの存在を確認

### ログ確認
```bash
# Dagsterデーモンログ
docker logs dagster_daemon

# Sparkマスターログ  
docker logs dagster_spark_master
```

## 📈 拡張

### 新しい銘柄の追加
1. `STOCK_SYMBOLS`に銘柄を追加
2. 対応するアセットを定義
3. 依存関係を設定

### 新しいデータソースの追加
1. 新しいリソースを定義
2. データスキーマを定義
3. 変換ロジックを実装

## 📚 ドキュメント

- [設定ガイド / Configuration Guide](docs/CONFIGURATION.md)
- [API仕様書 / API Documentation](docs/API.md)
- [アーキテクチャドキュメント / Architecture Documentation](docs/ARCHITECTURE.md)

## 🤝 貢献

1. フォークしてください
2. フィーチャーブランチを作成してください
3. プルリクエストを送信してください

## 📝 ライセンス

MIT License
