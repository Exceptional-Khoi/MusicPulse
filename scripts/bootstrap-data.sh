#!/usr/bin/env bash
# Chạy ngay các CronJob thu thập dữ liệu cho dashboard sau khi deploy.
set -euo pipefail
export MSYS_NO_PATHCONV=1
cd "$(dirname "$0")/.."
NS=music
k() { kubectl -n "$NS" "$@"; }
step() { printf '\n\033[1m==> %s\033[0m\n' "$*"; }
run_from_cron() {  # tạo Job từ CronJob với tên cố định (xoá bản cũ nếu có)
  k delete job "$2" --ignore-not-found >/dev/null
  k create job --from="cronjob/$1" "$2"
}

step "Crawl BXH + playlist từ Zing MP3, Spotify, Apple Music, YouTube -> Kafka"
run_from_cron crawl-charts crawl-charts-init
run_from_cron crawl-playlists crawl-playlists-init
run_from_cron crawl-countries crawl-countries-init
k wait --for=condition=complete job/crawl-charts-init job/crawl-playlists-init job/crawl-countries-init --timeout=20m
k logs job/crawl-charts-init --tail=3

step "Bắt đầu thu thập bình luận YouTube"
run_from_cron crawl-comments crawl-comments-init

step "Trạng thái các Job thu thập"
k get jobs
