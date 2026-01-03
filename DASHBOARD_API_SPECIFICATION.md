# Data Integration Platform - Dashboard API Specification

## 概要

Data Integration PlatformのビジネスデータをWeb Dashboardに提供するRESTful API仕様書。

**バージョン**: 1.0.0
**ベースURL**: `http://localhost:8080/api/v1`
**認証**: なし（開発版）
**データフォーマット**: JSON

## エンドポイント一覧

### 1. 売上データ取得

#### `GET /sales/transactions`

売上トランザクションを取得

**クエリパラメータ:**
- `start_date` (optional): 開始日（YYYY-MM-DD）
- `end_date` (optional): 終了日（YYYY-MM-DD）
- `sku` (optional): 商品SKUでフィルタ
- `limit` (optional): 取得件数制限（デフォルト: 100）
- `offset` (optional): オフセット（デフォルト: 0）

**レスポンス例:**
```json
{
  "success": true,
  "data": [
    {
      "transactionId": "12345_SKU001",
      "orderNumber": "123-4567890-1234567",
      "settlementId": "12345",
      "sku": "SKU001",
      "productName": "商品A",
      "soldAt": "2023-05-01T08:48:12Z",
      "quantity": 2,
      "unitPrice": 1500.0,
      "grossSales": 3000.0,
      "commission": 450.0,
      "fbaFee": 300.0,
      "otherFees": 50.0,
      "netProfit": 2200.0,
      "shippingPrefecture": "東京都",
      "marketplace": "Amazon.co.jp"
    }
  ],
  "total": 273,
  "limit": 100,
  "offset": 0
}
```

### 2. 入金データ取得

#### `GET /deposits/transactions`

入金トランザクションを取得

**クエリパラメータ:**
- `start_date` (optional): 開始日（YYYY-MM-DD）
- `end_date` (optional): 終了日（YYYY-MM-DD）
- `reconciled` (optional): 消込済みフラグ（true/false）
- `limit` (optional): 取得件数制限（デフォルト: 100）
- `offset` (optional): オフセット（デフォルト: 0）

**レスポンス例:**
```json
{
  "success": true,
  "data": [
    {
      "depositId": "DEP001",
      "depositDate": "2023-05-15",
      "amount": 125000.0,
      "source": "Amazon振込",
      "bankName": "三井住友銀行",
      "branch": "東京支店",
      "accountNumber": "1234567",
      "reconciled": true,
      "reconciledSalesIds": ["12345_SKU001", "12346_SKU002"]
    }
  ],
  "total": 56,
  "limit": 100,
  "offset": 0
}
```

### 3. 商品マスタ取得

#### `GET /products/masters`

商品マスタデータを取得

**クエリパラメータ:**
- `sku` (optional): 商品SKUでフィルタ
- `limit` (optional): 取得件数制限（デフォルト: 100）
- `offset` (optional): オフセット（デフォルト: 0）

**レスポンス例:**
```json
{
  "success": true,
  "data": [
    {
      "sku": "SKU001",
      "asin": "",
      "productName": "商品A",
      "category": "",
      "price": 1500.0,
      "lastSoldDate": "2023-05-01",
      "totalSalesCount": 150,
      "totalRevenue": 225000.0
    }
  ],
  "total": 15,
  "limit": 100,
  "offset": 0
}
```

### 4. 売上集計データ取得

#### `GET /sales/aggregates`

商品別売上集計データを取得

**クエリパラメータ:**
- `start_date` (required): 集計期間開始日（YYYY-MM-DD）
- `end_date` (required): 集計期間終了日（YYYY-MM-DD）
- `sort_by` (optional): ソート基準（revenue, profit, salesCount）（デフォルト: revenue）
- `order` (optional): ソート順序（asc, desc）（デフォルト: desc）
- `limit` (optional): 取得件数制限（デフォルト: 100）

**レスポンス例:**
```json
{
  "success": true,
  "data": [
    {
      "sku": "SKU001",
      "productName": "商品A",
      "periodStart": "2023-01-01",
      "periodEnd": "2023-05-31",
      "salesCount": 150,
      "totalRevenue": 225000.0,
      "totalCost": 45000.0,
      "netProfit": 180000.0,
      "averageUnitPrice": 1500.0,
      "topPrefecture": "東京都",
      "salesRank": 1
    }
  ],
  "total": 15,
  "limit": 100
}
```

### 5. 期間別サマリー取得

#### `GET /sales/summary`

期間別売上サマリーを取得

**クエリパラメータ:**
- `start_date` (required): 期間開始日（YYYY-MM-DD）
- `end_date` (required): 期間終了日（YYYY-MM-DD）

**レスポンス例:**
```json
{
  "success": true,
  "data": {
    "period": "2023年1-5月",
    "periodStart": "2023-01-01",
    "periodEnd": "2023-05-31",
    "totalOrders": 273,
    "totalRevenue": 1234567.0,
    "totalCosts": 234567.0,
    "netProfit": 1000000.0,
    "topSellingProduct": "SKU001",
    "averageOrderValue": 4521.0
  }
}
```

### 6. 広告効果分析取得

#### `GET /advertising/performance`

広告効果分析データを取得

**クエリパラメータ:**
- `start_date` (required): 分析期間開始日（YYYY-MM-DD）
- `end_date` (required): 分析期間終了日（YYYY-MM-DD）
- `ad_spend_ratio` (optional): 広告費率（デフォルト: 0.15）

**レスポンス例:**
```json
{
  "success": true,
  "data": [
    {
      "sku": "SKU001",
      "productName": "商品A",
      "periodStart": "2023-01-01",
      "periodEnd": "2023-05-31",
      "salesCount": 150,
      "totalRevenue": 225000.0,
      "estimatedAdSpend": 33750.0,
      "roi": 467.0,
      "conversionRate": 10.0,
      "costPerAcquisition": 225.0,
      "recommendAdBudget": 50625.0
    }
  ],
  "total": 15
}
```

### 7. 入金消込実行

#### `POST /reconciliation/execute`

入金消込処理を実行

**リクエストボディ:**
```json
{
  "dateToleranceDays": 14,
  "amountTolerancePercent": 0.05,
  "minMatchScore": 0.7
}
```

**レスポンス例:**
```json
{
  "success": true,
  "data": {
    "totalDeposits": 56,
    "successCount": 48,
    "failedCount": 8,
    "reconciledAmount": 3850000.0,
    "unreconciledAmount": 180000.0,
    "matchRate": 95.5,
    "matches": [
      {
        "depositId": "DEP001",
        "depositAmount": 125000.0,
        "matchedSalesIds": ["12345_SKU001"],
        "matchedSalesTotal": 125000.0,
        "matchScore": 1.0,
        "matchMethod": "1:1 exact match"
      }
    ]
  }
}
```

### 8. 入金消込結果取得

#### `GET /reconciliation/results`

入金消込結果を取得

**クエリパラメータ:**
- `deposit_id` (optional): 入金IDでフィルタ
- `status` (optional): ステータスでフィルタ（success, failed）

**レスポンス例:**
```json
{
  "success": true,
  "data": {
    "summary": {
      "totalDeposits": 56,
      "successCount": 48,
      "failedCount": 8,
      "reconciledAmount": 3850000.0,
      "unreconciledAmount": 180000.0,
      "matchRate": 95.5
    },
    "matches": [
      {
        "depositId": "DEP001",
        "depositAmount": 125000.0,
        "matchedSalesIds": ["12345_SKU001"],
        "matchedSalesTotal": 125000.0,
        "matchScore": 1.0,
        "matchMethod": "1:1 exact match",
        "matchedAt": "2023-05-20T10:30:00Z"
      }
    ]
  }
}
```

### 9. 統計情報取得

#### `GET /statistics/overview`

全体統計情報を取得

**レスポンス例:**
```json
{
  "success": true,
  "data": {
    "salesTransactions": 273,
    "depositTransactions": 56,
    "productMasters": 15,
    "reconciledDeposits": 48,
    "unreconciledDeposits": 8,
    "totalSalesAmount": 1234567.0,
    "totalDepositAmount": 4030068.0,
    "totalReconciledAmount": 3850000.0,
    "reconciliationRate": 95.5,
    "lastUpdatedAt": "2023-05-20T15:30:00Z"
  }
}
```

## エラーレスポンス

全てのエラーは以下の形式で返される:

```json
{
  "success": false,
  "error": {
    "code": "ERROR_CODE",
    "message": "エラーメッセージ",
    "details": "詳細情報（optional）"
  }
}
```

### エラーコード一覧

- `INVALID_PARAMETER` - 無効なパラメータ
- `MISSING_REQUIRED_PARAMETER` - 必須パラメータ不足
- `RESOURCE_NOT_FOUND` - リソースが見つからない
- `INTERNAL_SERVER_ERROR` - サーバー内部エラー
- `DATABASE_ERROR` - データベースエラー

## HTTPステータスコード

- `200 OK` - 成功
- `400 Bad Request` - リクエストパラメータエラー
- `404 Not Found` - リソースが見つからない
- `500 Internal Server Error` - サーバー内部エラー

## CORS設定

開発環境では全オリジンからのアクセスを許可:
```
Access-Control-Allow-Origin: *
Access-Control-Allow-Methods: GET, POST, PUT, DELETE, OPTIONS
Access-Control-Allow-Headers: Content-Type, Authorization
```

## レート制限

開発環境ではレート制限なし。本番環境では以下を適用:
- 100 requests / minute / IP

## 次のステップ

1. APIサーバーの実装（Jester使用）
2. 各エンドポイントハンドラーの実装
3. エラーハンドリングの実装
4. CORS設定の実装
5. Web Dashboardとの統合テスト

---

**作成日**: 2025-11-26
**バージョン**: 1.0.0
**ステータス**: ✅ 仕様確定
