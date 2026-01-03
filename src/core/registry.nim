## Data Integration Platform - Plugin Registry
##
## データソースアダプターのプラグインレジストリ
## アダプターの登録・取得を管理

import std/[tables, options]
import ports, models

var adapterRegistry* = initTable[string, DataSourceAdapter]()

proc registerAdapter*(adapter: DataSourceAdapter) =
  ## アダプターを登録
  ##
  ## Args:
  ##   adapter: 登録するアダプター
  ##
  ## Example:
  ##   ```nim
  ##   let adapter = newAmazonSellerCentralAdapter()
  ##   registerAdapter(adapter)
  ##   ```
  let id = adapter.sourceId()
  adapterRegistry[id] = adapter
  echo "✓ Registered adapter: ", id, " (", adapter.sourceName(), ")"

proc getAdapter*(sourceId: string): Option[DataSourceAdapter] =
  ## アダプターを取得
  ##
  ## Args:
  ##   sourceId: データソースID
  ##
  ## Returns:
  ##   アダプターのOption型
  if sourceId in adapterRegistry:
    return some(adapterRegistry[sourceId])
  else:
    return none(DataSourceAdapter)

proc listAvailableAdapters*(): seq[DataSource] =
  ## 利用可能なアダプター一覧
  ##
  ## Returns:
  ##   データソース定義のシーケンス
  result = @[]
  for adapter in adapterRegistry.values:
    result.add(DataSource(
      sourceId: adapter.sourceId(),
      name: adapter.sourceName(),
      description: "",
      availableStreams: adapter.availableStreams(),
      adapterVersion: "1.0.0"
    ))

proc adapterCount*(): int =
  ## 登録されているアダプター数
  result = adapterRegistry.len

proc hasAdapter*(sourceId: string): bool =
  ## 指定されたアダプターが登録されているか確認
  result = sourceId in adapterRegistry

proc clearRegistry*() =
  ## テスト用: レジストリをクリア
  adapterRegistry.clear()
