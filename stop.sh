#!/bin/bash

# Data Integration Platform - Stop Script

echo "Stopping Data Integration Platform..."

# プロセスIDを取得して終了
pkill -f "bin/main" || echo "No running process found"

echo "Stopped."
