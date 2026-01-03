## Data Integration Platform - Core Models
##
## データ統合プラットフォームのコアデータモデル

import std/[times, json, tables, options]

type
  RawDataRecord* = object
    ## 生データレコード
    id*: string
    sourceId*: string      # "amazon-seller-central"
    stream*: string        # "orders"
    data*: JsonNode
    metadata*: Table[string, string]
    importedAt*: DateTime
    checksum*: string

  DataSource* = object
    ## データソース定義
    sourceId*: string
    name*: string
    description*: string
    availableStreams*: seq[string]
    adapterVersion*: string

  ImportResult* = object
    ## インポート結果
    jobId*: string
    status*: string
    recordsImported*: int
    recordsFailed*: int
    errors*: seq[string]
    startedAt*: DateTime
    completedAt*: Option[DateTime]

  QueryOptions* = object
    ## クエリオプション
    startDate*: Option[DateTime]
    endDate*: Option[DateTime]
    limit*: int
    offset*: int
    filters*: Table[string, string]

proc newQueryOptions*(
  limit: int = 100,
  offset: int = 0
): QueryOptions =
  ## デフォルトのクエリオプション
  result = QueryOptions(
    startDate: none(DateTime),
    endDate: none(DateTime),
    limit: limit,
    offset: offset,
    filters: initTable[string, string]()
  )
