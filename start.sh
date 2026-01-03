#!/bin/bash

# Data Integration Platform - Start Script

echo "Starting Data Integration Platform..."

# 環境変数の設定
export DIP_DB_PATH="./data/raw_data.db"
export DIP_API_PORT="8100"

# 依存関係のインストール
if [ ! -d ".nimble" ]; then
    echo "Installing dependencies..."
    nimble install -y
fi

# ビルド
echo "Building..."
nimble build

# 実行
if [ -f "bin/main" ]; then
    echo "Starting server..."
    ./bin/main
else
    echo "Error: bin/main not found. Build failed?"
    exit 1
fi
