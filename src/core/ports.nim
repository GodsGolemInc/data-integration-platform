## Data Integration Platform - Ports (Interfaces)
##
## Hexagonal Architectureのポート定義
## アダプターが実装すべきインターフェース

import std/json
import models

type
  DataSourceAdapter* = ref object of RootObj
    ## データソースアダプターの基底型
    ## 各データソース（Amazon、銀行等）はこれを継承して実装

method sourceId*(self: DataSourceAdapter): string {.base.} =
  ## データソースの一意識別子
  ## 例: "amazon-seller-central", "bank-statement-mizuho"
  raise newException(CatchableError, "Method not implemented: sourceId")

method sourceName*(self: DataSourceAdapter): string {.base.} =
  ## データソース名（表示用）
  ## 例: "Amazon Seller Central", "みずほ銀行明細"
  raise newException(CatchableError, "Method not implemented: sourceName")

method availableStreams*(self: DataSourceAdapter): seq[string] {.base.} =
  ## 利用可能なデータストリーム一覧
  ## 例: @["orders", "inventory", "fees"]
  raise newException(CatchableError, "Method not implemented: availableStreams")

method fetchRawData*(
  self: DataSourceAdapter,
  stream: string,
  options: QueryOptions
): seq[JsonNode] {.base.} =
  ## 生データを取得
  ##
  ## Args:
  ##   stream: ストリーム名 (例: "orders")
  ##   options: クエリオプション
  ##
  ## Returns:
  ##   生データのJSON配列
  raise newException(CatchableError, "Method not implemented: fetchRawData")

method getRawSchema*(self: DataSourceAdapter, stream: string): JsonNode {.base.} =
  ## 生データのスキーマ（JSON Schema形式）
  ##
  ## Args:
  ##   stream: ストリーム名
  ##
  ## Returns:
  ##   JSON Schema
  raise newException(CatchableError, "Method not implemented: getRawSchema")

method validateConfig*(self: DataSourceAdapter, config: JsonNode): bool {.base.} =
  ## アダプター設定の検証
  ##
  ## Args:
  ##   config: 設定JSON
  ##
  ## Returns:
  ##   設定が有効ならtrue
  result = true
