## Data Integration Platform - Reconciliation Processor
##
## 入金消込処理プロセッサー
## 入金トランザクションと売上トランザクションのマッチング

import std/[times, json, tables, sequtils, algorithm, math, asyncdispatch]
import ../core/[models, registry, ports]
import ../transform/business_models
import ../storage/kamishiro_storage
import ../cdc/event_publisher

type
  ReconciliationMatch* = object
    ## 消込マッチング結果
    depositId*: string
    depositAmount*: float
    matchedSalesIds*: seq[string]
    matchedSalesTotal*: float
    matchScore*: float
    matchMethod*: string
    matchedAt*: DateTime

  ReconciliationProcessor* = ref object
    ## 入金消込プロセッサー
    kamishiroStorage: KamishiroStorage
    cdcPublisher: CDCEventPublisher
    # マッチングパラメータ
    dateToleranceDays: int        # 日付許容範囲（日）
    amountTolerancePercent: float # 金額許容範囲（%）
    minMatchScore: float          # 最低マッチングスコア

# ===== 初期化 =====

proc newReconciliationProcessor*(
  kamishiroStorage: KamishiroStorage,
  cdcPublisher: CDCEventPublisher,
  dateToleranceDays: int = 14,
  amountTolerancePercent: float = 0.05,
  minMatchScore: float = 0.7
): ReconciliationProcessor =
  ## 入金消込プロセッサーの初期化
  result = ReconciliationProcessor(
    kamishiroStorage: kamishiroStorage,
    cdcPublisher: cdcPublisher,
    dateToleranceDays: dateToleranceDays,
    amountTolerancePercent: amountTolerancePercent,
    minMatchScore: minMatchScore
  )

# ===== マッチングスコア計算 =====

proc calculateDateScore(depositDate: DateTime, salesDate: DateTime, toleranceDays: int): float =
  ## 日付スコア計算（0.0 - 1.0）
  let daysDiff = abs((depositDate - salesDate).inDays.int)

  if daysDiff == 0:
    return 1.0
  elif daysDiff <= toleranceDays:
    # 線形減衰: 0日 = 1.0, toleranceDays日 = 0.0
    return 1.0 - (daysDiff.float / toleranceDays.float)
  else:
    return 0.0

proc calculateAmountScore(depositAmount: float, salesAmount: float, tolerancePercent: float): float =
  ## 金額スコア計算（0.0 - 1.0）
  if salesAmount <= 0.0:
    return 0.0

  let diff = abs(depositAmount - salesAmount)
  let diffPercent = diff / salesAmount

  if diffPercent <= tolerancePercent:
    # 完全一致 = 1.0, tolerancePercent = 0.5
    return 1.0 - (diffPercent / tolerancePercent) * 0.5
  else:
    # 許容範囲外は急速に減衰
    return max(0.0, 0.5 - (diffPercent - tolerancePercent))

proc calculateMatchScore(
  deposit: DepositTransaction,
  sales: seq[SalesTransaction],
  dateToleranceDays: int,
  amountTolerancePercent: float
): float =
  ## 総合マッチングスコア計算
  if sales.len == 0:
    return 0.0

  # 売上の合計金額
  let salesTotal = sales.mapIt(it.netProfit).foldl(a + b, 0.0)

  # 代表的な売上日（最初の売上の日付）
  let representativeSalesDate = sales[0].soldAt

  # 日付スコア（40%）
  let dateScore = calculateDateScore(deposit.depositDate, representativeSalesDate, dateToleranceDays)

  # 金額スコア（60%）
  let amountScore = calculateAmountScore(deposit.amount, salesTotal, amountTolerancePercent)

  # 総合スコア
  result = dateScore * 0.4 + amountScore * 0.6

# ===== 1:1 マッチング =====

proc findOneToOneMatch(
  processor: ReconciliationProcessor,
  deposit: DepositTransaction,
  allSales: seq[SalesTransaction]
): ReconciliationMatch =
  ## 1対1マッチング（1入金 → 1売上）

  var bestMatch: SalesTransaction
  var bestScore = 0.0

  for sales in allSales:
    let score = calculateMatchScore(
      deposit,
      @[sales],
      processor.dateToleranceDays,
      processor.amountTolerancePercent
    )

    if score > bestScore:
      bestScore = score
      bestMatch = sales

  if bestScore >= processor.minMatchScore:
    result = ReconciliationMatch(
      depositId: deposit.depositId,
      depositAmount: deposit.amount,
      matchedSalesIds: @[bestMatch.transactionId],
      matchedSalesTotal: bestMatch.netProfit,
      matchScore: bestScore,
      matchMethod: "1:1 exact match",
      matchedAt: now()
    )
  else:
    result = ReconciliationMatch(
      depositId: deposit.depositId,
      depositAmount: deposit.amount,
      matchedSalesIds: @[],
      matchedSalesTotal: 0.0,
      matchScore: 0.0,
      matchMethod: "no match",
      matchedAt: now()
    )

# ===== 1:N マッチング =====

proc findOneToManyMatch(
  processor: ReconciliationProcessor,
  deposit: DepositTransaction,
  allSales: seq[SalesTransaction]
): ReconciliationMatch =
  ## 1対多マッチング（1入金 → 複数売上）

  # 入金日の前後dateToleranceDays以内の売上をフィルタ
  let candidateSales = allSales.filterIt(
    abs((deposit.depositDate - it.soldAt).inDays.int) <= processor.dateToleranceDays
  )

  if candidateSales.len == 0:
    return ReconciliationMatch(
      depositId: deposit.depositId,
      depositAmount: deposit.amount,
      matchedSalesIds: @[],
      matchedSalesTotal: 0.0,
      matchScore: 0.0,
      matchMethod: "no match",
      matchedAt: now()
    )

  # 動的計画法で最適な組み合わせを探索（簡易版）
  # 目標: 入金額に最も近い売上の組み合わせを見つける

  var bestCombination: seq[SalesTransaction] = @[]
  var bestDiff = float.high

  # ナップサック問題の簡易版：貪欲法で近似解を求める
  var sortedSales = candidateSales
  sortedSales.sort(proc(a, b: SalesTransaction): int =
    # 入金額との差が小さい順にソート
    let diffA = abs(deposit.amount - a.netProfit)
    let diffB = abs(deposit.amount - b.netProfit)
    cmp(diffA, diffB)
  )

  # 貪欲法: 入金額に近い売上から順に追加
  var currentCombination: seq[SalesTransaction] = @[]
  var currentTotal = 0.0

  for sales in sortedSales:
    let newTotal = currentTotal + sales.netProfit

    if newTotal <= deposit.amount * (1.0 + processor.amountTolerancePercent):
      currentCombination.add(sales)
      currentTotal = newTotal

      let diff = abs(deposit.amount - currentTotal)
      if diff < bestDiff:
        bestDiff = diff
        bestCombination = currentCombination

  if bestCombination.len == 0:
    return ReconciliationMatch(
      depositId: deposit.depositId,
      depositAmount: deposit.amount,
      matchedSalesIds: @[],
      matchedSalesTotal: 0.0,
      matchScore: 0.0,
      matchMethod: "no match",
      matchedAt: now()
    )

  # スコア計算
  let score = calculateMatchScore(
    deposit,
    bestCombination,
    processor.dateToleranceDays,
    processor.amountTolerancePercent
  )

  if score >= processor.minMatchScore:
    result = ReconciliationMatch(
      depositId: deposit.depositId,
      depositAmount: deposit.amount,
      matchedSalesIds: bestCombination.mapIt(it.transactionId),
      matchedSalesTotal: bestCombination.mapIt(it.netProfit).foldl(a + b, 0.0),
      matchScore: score,
      matchMethod: "1:N combination match",
      matchedAt: now()
    )
  else:
    result = ReconciliationMatch(
      depositId: deposit.depositId,
      depositAmount: deposit.amount,
      matchedSalesIds: @[],
      matchedSalesTotal: 0.0,
      matchScore: 0.0,
      matchMethod: "no match",
      matchedAt: now()
    )

# ===== メイン消込処理 =====

proc reconcileDeposits*(
  processor: ReconciliationProcessor,
  deposits: seq[DepositTransaction],
  sales: seq[SalesTransaction]
): seq[ReconciliationMatch] {.async.} =
  ## 入金消込処理のメイン関数
  echo "\n========================================="
  echo "入金消込処理開始"
  echo "========================================="
  echo "入金件数: ", deposits.len
  echo "売上件数: ", sales.len

  result = @[]

  # 未消込の入金のみを対象
  let unreconciledDeposits = deposits.filterIt(not it.reconciled)
  echo "未消込入金: ", unreconciledDeposits.len, " 件"

  # 各入金に対してマッチング
  for i, deposit in unreconciledDeposits:
    echo "\n[", i + 1, "/", unreconciledDeposits.len, "] 入金ID: ", deposit.depositId
    echo "  入金額: ¥", deposit.amount.formatFloat(ffDecimal, 0)
    echo "  入金日: ", deposit.depositDate.format("yyyy-MM-dd")

    # まず1:1マッチングを試行
    var match = processor.findOneToOneMatch(deposit, sales)

    # 1:1マッチングが失敗したら1:Nマッチングを試行
    if match.matchScore < processor.minMatchScore:
      match = processor.findOneToManyMatch(deposit, sales)

    # マッチング結果を追加
    result.add(match)

    if match.matchScore >= processor.minMatchScore:
      echo "  ✓ マッチング成功: ", match.matchMethod
      echo "    マッチした売上数: ", match.matchedSalesIds.len
      echo "    売上合計: ¥", match.matchedSalesTotal.formatFloat(ffDecimal, 0)
      echo "    差額: ¥", abs(match.depositAmount - match.matchedSalesTotal).formatFloat(ffDecimal, 0)
      echo "    スコア: ", match.matchScore.formatFloat(ffDecimal, 3)

      # CDCイベント発行
      await processor.cdcPublisher.publishReconciliation(
        match.depositId,
        match.matchedSalesIds
      )
    else:
      echo "  ⚠️  マッチング失敗: スコア不足 (", match.matchScore.formatFloat(ffDecimal, 3), " < ", processor.minMatchScore, ")"

  echo "\n========================================="
  echo "入金消込処理完了"
  echo "========================================="

  # 統計情報
  let successCount = result.filterIt(it.matchScore >= processor.minMatchScore).len
  echo "成功: ", successCount, " 件"
  echo "失敗: ", result.len - successCount, " 件"
  echo "成功率: ", (successCount.float / result.len.float * 100.0).formatFloat(ffDecimal, 1), "%"

# ===== 消込結果の適用 =====

proc applyReconciliationResults*(
  processor: ReconciliationProcessor,
  deposits: var seq[DepositTransaction],
  matches: seq[ReconciliationMatch]
) =
  ## 消込結果をDepositTransactionに適用
  for match in matches:
    if match.matchScore >= processor.minMatchScore:
      for i, deposit in deposits.mpairs:
        if deposit.depositId == match.depositId:
          deposit.reconciled = true
          deposit.reconciledSalesIds = match.matchedSalesIds
          break

# ===== 消込サマリー生成 =====

proc generateReconciliationSummary*(
  matches: seq[ReconciliationMatch],
  deposits: seq[DepositTransaction],
  sales: seq[SalesTransaction],
  period: string
): ReconciliationSummary =
  ## 入金消込サマリー生成
  let successMatches = matches.filterIt(it.matchScore >= 0.7)

  let totalSales = sales.mapIt(it.netProfit).foldl(a + b, 0.0)
  let totalDeposits = deposits.mapIt(it.amount).foldl(a + b, 0.0)
  let reconciledAmount = successMatches.mapIt(it.matchedSalesTotal).foldl(a + b, 0.0)

  result = ReconciliationSummary(
    period: period,
    totalSales: totalSales,
    totalDeposits: totalDeposits,
    reconciledAmount: reconciledAmount,
    unreconciledSales: totalSales - reconciledAmount,
    unreconciledDeposits: totalDeposits - reconciledAmount,
    matchRate: if totalDeposits > 0: (reconciledAmount / totalDeposits * 100.0) else 0.0
  )
