# Triển khai và vận hành Music Pulse trên GKE

Hướng dẫn dựng cụm mới, cập nhật dashboard và tạm dừng cụm test. Cấu hình tham chiếu là GKE Standard tại `asia-southeast1-b`, namespace `music`. Các lệnh dùng Cloud Shell, riêng phần port-forward trên laptop được ghi rõ.

Cụm bàn giao dùng `batch-insights` và API `materialized`. Dùng đúng commit bàn giao để dựng cấu hình tương ứng. [Kiến trúc và dữ liệu](02-kien-truc.md).

## 1. Đăng nhập tài khoản mới, tạo project và bật Billing

1. Mở cửa sổ trình duyệt riêng hoặc ẩn danh để tránh nhầm tài khoản.
2. Vào [Google Cloud Console](https://console.cloud.google.com/), đăng nhập tài khoản nhận bàn giao.
3. Bấm ô chọn project cạnh logo → **New Project** → đặt tên, ví dụ `Music Pulse Demo` → **Create**.
4. Ghi **Project ID** của project vừa tạo. Không dùng `trendtoplaylist`: đó là project cũ.
5. Vào **Billing**, tạo hoặc chọn Billing account đang hoạt động rồi liên kết với project mới. Project cần Billing hoạt động để dùng GKE. [Hướng dẫn Billing của Google](https://docs.cloud.google.com/billing/docs/how-to/modify-project).

Nếu tài khoản đủ điều kiện có thể đăng ký [Free Trial](https://cloud.google.com/free); kiểm tra credit và ngày hết hạn trong Billing, không mặc định đổi email là có ưu đãi mới. Nếu thẻ bị declined hoặc Billing closed thì xử lý Billing trước, không tiếp tục tạo cluster. [Điều kiện trial](https://docs.cloud.google.com/free/docs/free-cloud-features).

## 2. Mở Cloud Shell và chọn project

Bấm biểu tượng **`>_`** góc trên bên phải Console, gần chuông. Nếu không thấy, vào [Cloud Shell](https://shell.cloud.google.com/). Bấm **Authorize** khi được hỏi.

Thay đúng Project ID ở dòng đầu rồi dán cả khối:

```bash
export MUSIC_PROJECT_ID="DIEN_PROJECT_ID_MOI"
export MUSIC_ZONE="asia-southeast1-b"
export MUSIC_CLUSTER="music"

gcloud config set project "$MUSIC_PROJECT_ID"
gcloud auth list --filter=status:ACTIVE
gcloud billing projects describe "$MUSIC_PROJECT_ID"
```

Phải thấy email tài khoản mới và `billingEnabled: true`. Tên cụm `music` có thể giống cụm cũ vì project khác nhau.

Lưu các biến không chứa bí mật để dùng ở tab sau:

```bash
printf 'export MUSIC_PROJECT_ID=%q\nexport MUSIC_ZONE=%q\nexport MUSIC_CLUSTER=%q\n' \
  "$MUSIC_PROJECT_ID" "$MUSIC_ZONE" "$MUSIC_CLUSTER" > "$HOME/music-project.env"
```

Trong **mỗi tab Cloud Shell mới** chạy `source "$HOME/music-project.env"` trước khi dùng các biến trên.

## 3. Bật API và tạo danh tính cho node

```bash
gcloud services enable compute.googleapis.com container.googleapis.com iam.googleapis.com \
  --project="$MUSIC_PROJECT_ID"

gcloud iam service-accounts create music-gke-nodes \
  --display-name="Music Pulse GKE nodes" --project="$MUSIC_PROJECT_ID"

export MUSIC_NODE_SA="music-gke-nodes@${MUSIC_PROJECT_ID}.iam.gserviceaccount.com"
gcloud projects add-iam-policy-binding "$MUSIC_PROJECT_ID" \
  --member="serviceAccount:${MUSIC_NODE_SA}" \
  --role="roles/container.defaultNodeServiceAccount" --condition=None
```

Nếu service account đã tồn tại trong project mới thì dùng lại, không tạo trùng. Với tài khoản tổ chức, cần người quản trị cấp quyền tạo cụm, tạo/gán service account và dùng service account node; không tự cấp Editor để vượt lỗi quyền. Không cần tải khóa JSON cho service account. [Cấu hình node service account](https://docs.cloud.google.com/kubernetes-engine/security/configure-node-service-accounts).

## 4. Tạo cụm GKE mới

**Bước này bắt đầu tạo tài nguyên tính phí hoặc tiêu hao credit.** Cấu hình cùng quy mô demo đang dùng: 3 máy `e2-standard-4`, mỗi máy 4 vCPU/16GB RAM, boot disk 50GB; các PVC dữ liệu sẽ được tạo thêm khi deploy. Kiểm tra quota CPU và đĩa ở Singapore trước; thiếu quota thì dừng để xử lý, không giảm máy tùy ý vì các dịch vụ có thể không đủ chỗ.

```bash
gcloud container clusters create "$MUSIC_CLUSTER" \
  --project="$MUSIC_PROJECT_ID" \
  --zone="$MUSIC_ZONE" \
  --node-locations="$MUSIC_ZONE" \
  --num-nodes=3 \
  --machine-type=e2-standard-4 \
  --disk-type=pd-standard \
  --disk-size=50 \
  --release-channel=regular \
  --service-account="$MUSIC_NODE_SA"
```

Đợi `RUNNING`, rồi kết nối:

```bash
gcloud container clusters get-credentials "$MUSIC_CLUSTER" \
  --project="$MUSIC_PROJECT_ID" --zone="$MUSIC_ZONE"
kubectl config current-context
kubectl get nodes
```

Context phải chứa **Project ID mới** và phải có 3 node `Ready`. `get-credentials` đổi context hiện hành; kiểm tra trước mỗi lần deploy. Nếu tổ chức không có VPC `default`, cần network/subnet phù hợp do quản trị viên cung cấp. [Tạo cụm zonal](https://docs.cloud.google.com/kubernetes-engine/docs/how-to/creating-a-zonal-cluster), [kết nối kubectl](https://docs.cloud.google.com/kubernetes-engine/docs/how-to/cluster-access-for-kubectl).

## 5. Chọn phiên bản code và triển khai

Lấy commit hoặc artifact bàn giao đã được xác nhận. Bản source phải có `spark/batch_insights.py`, `serving/materialized_insights.py` và `scripts/package-batch-insights.py`. Kiểm tra `scripts/deploy.sh` dùng manifest của phiên bản này và đã bỏ hai lịch Batch cũ.

```bash
git clone https://github.com/Exceptional-Khoi/Trend2Playlist.git trend2playlist-gcp
cd trend2playlist-gcp
git switch --detach MA_COMMIT_DA_XAC_NHAN
git rev-parse HEAD
test -f scripts/package-batch-insights.py
kubectl config current-context
```

Sau khi đối chiếu commit, Project ID và cluster, chạy:

```bash
PROFILE=full bash scripts/deploy.sh
kubectl -n music get pods,pvc,cronjobs
kubectl -n music rollout status deployment/music-api --timeout=10m
kubectl -n music rollout status deployment/speed-layer --timeout=15m
```

Code được đóng gói vào ConfigMap. Chờ PVC `Bound` và các workload cần thiết `Ready`. Khi deploy gián đoạn, kiểm tra Job và rollout trước khi chạy lại vì script có thể tạo lại Job init.

## 6. Crawl dữ liệu cho dashboard hiện tại

Cluster mới ban đầu không có lịch sử. Bốn tính năng hiện tại là **Thứ hạng bài hát / Bài hát trong playlist / Bản đồ âm nhạc / Khán giả nói gì?**; không cần sinh 150.000 sự kiện nghe giả lập để các tab này có dữ liệu.

```bash
export MUSIC_RUN="$(date -u +%Y%m%d%H%M%S)"
kubectl -n music create job --from=cronjob/crawl-charts "first-charts-$MUSIC_RUN"
kubectl -n music create job --from=cronjob/crawl-playlists "first-playlists-$MUSIC_RUN"
kubectl -n music create job --from=cronjob/crawl-countries "first-countries-$MUSIC_RUN"
kubectl -n music get jobs
```

Để lấy bình luận, chạy sau khi charts đã có dữ liệu và Spark đang xử lý:

```bash
kubectl -n music create job --from=cronjob/crawl-comments "first-comments-$MUSIC_RUN"
kubectl -n music get jobs
```

Lượt crawl bình luận theo cấu hình hiện tại có 3 shard, tối đa 60 video trong cấu hình crawler; có thể mất nhiều phút hoặc bị nguồn giới hạn. Xem log:

```bash
kubectl -n music logs "job/first-countries-$MUSIC_RUN" --tail=30
kubectl -n music logs "job/first-comments-$MUSIC_RUN" --tail=30
kubectl -n music logs deployment/speed-layer --tail=40
```

`scripts/bootstrap-data.sh` cũng có thể khởi tạo bốn Job này từ CronJob. Job bình luận có nhiều pod theo shard. Nếu log của Job chỉ hiện một pod, xem log từng shard. Đợi Spark Streaming commit Parquet trong HDFS trước khi chạy Batch. Kết quả theo quốc gia phụ thuộc BXH lấy được và xu hướng cần nhiều kỳ nguồn khác nhau.

## 7. Dựng phiên bản Batch đầu tiên

Sau khi có dữ liệu trong `/datalake/raw`, tạo artifact Batch và chạy Job một lần. Artifact khởi tạo giữ lịch ở trạng thái suspend.

```bash
python -m pip install -r requirements-dev.txt
mkdir -p out
python scripts/package-batch-insights.py --namespace music --output out/batch-artifact.json
kubectl apply --dry-run=server -f out/batch-artifact.json
kubectl apply -f out/batch-artifact.json
BATCH_FIRST="batch-insights-first-$(date -u +%Y%m%d%H%M%S)"
kubectl -n music create job --from=cronjob/batch-insights "$BATCH_FIRST"
kubectl -n music wait --for=condition=complete "job/$BATCH_FIRST" --timeout=30m
kubectl -n music logs "job/$BATCH_FIRST"
```

Xác nhận log `BATCH INSIGHTS DONE` có `activated: true`, rồi kiểm tra alias và cập nhật API:

```bash
kubectl -n music exec elasticsearch-0 -- \
  curl -fsS 'http://127.0.0.1:9200/_alias/music-insights-batch-active'
kubectl -n music set env deployment/music-api INSIGHT_BACKEND=materialized
kubectl -n music rollout status deployment/music-api --timeout=10m
```

Qua địa chỉ web ở mục 8, kiểm tra `/api/health`. Ba endpoint `/api/insights/lifecycle`, `/api/insights/playlists` và `/api/insights/countries` cần trả HTTP 200 với cùng `data.version`. Sau khi kiểm tra, bật lịch phút 55 mỗi 3 giờ theo giờ Việt Nam:

```bash
kubectl -n music patch cronjob batch-insights --type=merge -p '{"spec":{"suspend":false}}'
```

Cụm bàn giao giữ retention ở chế độ `dry-run`. Khi phát hành Batch tiếp theo, lưu index đang active, dựng bản ứng viên với `--stage`, đối chiếu ba API rồi mới `--activate-staged` kèm `--expected-active`. Giữ phiên bản trước và dùng `--rollback-to` khi cần đưa alias về bản đã kiểm tra. Đối chiếu tham số trong `spark/batch_insights.py` của bản đã bàn giao.

### Dữ liệu lịch sử và retention

`scripts/backfill-dashboard-history.py` và `scripts/backfill-vn-chart-sources.py` dựng manifest lịch sử. Kiểm kê HDFS và Kafka qua `scripts/observe-dashboard-backfill.py`, rồi kiểm tra manifest bằng `scripts/validate-backfill-spark.py`. Pilot bắt đầu với VN, sau đó chia các thị trường từ cấu hình `COUNTRY_MARKETS`. Giữ riêng kỳ nguồn và thời điểm thu thập. Chế độ ghi của `scripts/publish-dashboard-backfill.py` yêu cầu scope, inventory còn hạn, mã băm kế hoạch đã duyệt và ledger bền vững. Sau ingest, đối chiếu payload, offset và Parquet trước lần công bố Batch tiếp theo.

Retention dùng chung khóa HDFS với publish và rollback. Mặc định dùng `dry-run` để kiểm kê. Giữ alias active và phiên bản rollback đã xác minh khi thao tác. Chi tiết vận hành lịch sử còn trong commit `55fd5e0`.

## 8. Mở web trên tài khoản mới

Trong **tab Cloud Shell riêng**:

```bash
source "$HOME/music-project.env"
gcloud container clusters get-credentials "$MUSIC_CLUSTER" \
  --project="$MUSIC_PROJECT_ID" --zone="$MUSIC_ZONE"
kubectl -n music port-forward --address=0.0.0.0 svc/music-api 8080:80
```

Giữ terminal chạy. Bấm **Web Preview → Preview on port 8080** trên thanh Cloud Shell. Đây là link HTTPS của phiên tài khoản mới. `localhost:8000` trên laptop đang dùng cho cụm cũ không tự trỏ sang cụm mới; không dùng lại link đó. Nếu port-forward mất kết nối, mở lại lệnh. [Web Preview chính thức](https://docs.cloud.google.com/shell/docs/using-web-preview).

Trên cùng địa chỉ preview, `/api/health` kiểm tra ES, `/docs` xem API. Muốn xem Spark/HDFS, mở tab terminal riêng và forward `svc/spark-master 8081:8080`, `svc/hdfs-namenode 9870:9870`, `svc/speed-layer-ui 4040:4040`, rồi đổi port trong Web Preview.

Kibana là công cụ tùy chọn để xem Elasticsearch. Khi Service Kibana đã được tạo, mở cổng nội bộ trên máy đang chạy kubectl bằng `kubectl -n music port-forward svc/kibana 5601:5601 --address=127.0.0.1` rồi vào `http://127.0.0.1:5601`. Trong Dev Tools, `GET _cat/indices/music-*?v` liệt kê index của ứng dụng.

Chạy trên laptop có kubectl đã xác thực:

```bash
kubectl -n music port-forward svc/music-api 8000:80
```

Giữ terminal chạy và mở http://127.0.0.1:8000. Ctrl+C chỉ ngắt đường nối, không tắt cluster. Nếu pod được chọn restart/reschedule, port-forward có thể kết thúc; kết nối lại và kiểm tra lý do restart. Cloud Shell dùng `8080:80` và Web Preview theo hướng dẫn GKE, không dùng localhost của laptop để truy cập terminal ở Google.

## 9. Khóa phân tích bình luận — tùy chọn

Dashboard/BXH/playlist/bản đồ mở được mà không có OpenAI key. Nút phân tích bình luận cần khóa backend của người nhận; chi phí API này tách khỏi credit GCP. Không dùng chung khóa người bàn giao một cách mặc định.

Tạo Secret riêng chỉ backend tham chiếu. Nhập khóa tại terminal; ký tự không hiện lên màn hình, không đưa khóa vào Git hoặc chat:

```bash
read -rsp "Nhap OPENAI_API_KEY: " MUSIC_OPENAI_KEY
printf '\n'
printf '%s' "$MUSIC_OPENAI_KEY" | kubectl -n music create secret generic music-openai \
  --from-file=OPENAI_API_KEY=/dev/stdin --dry-run=client -o yaml | kubectl apply -f -
unset MUSIC_OPENAI_KEY

kubectl -n music set env deployment/music-api --from=secret/music-openai
kubectl -n music rollout status deployment/music-api --timeout=10m
```

Không bật `set -x` khi nhập khóa. Lệnh `set env` tạo tham chiếu Secret cho API; không gắn Secret này vào crawler/Spark. Nếu chạy lại `deploy.sh` với manifest gốc, cần áp lại tham chiếu `music-openai` vì manifest mặc định trỏ `music-secrets`. Giới hạn/cache báo cáo hiện là theo pod, không phải quota toàn cụm.

## 10. Cập nhật và xử lý sự cố

```bash
git status --short
git rev-parse HEAD
kubectl config current-context
kubectl -n music get deployment music-api speed-layer \
  -o 'custom-columns=NAME:.metadata.name,CONFIGMAPS:.spec.template.spec.volumes[*].configMap.name'
kubectl -n music get cronjob batch-insights \
  -o 'custom-columns=NAME:.metadata.name,CONFIGMAPS:.spec.jobTemplate.spec.template.spec.volumes[*].configMap.name'
```

Cụm dùng ConfigMap mặc định có thể chạy `bash scripts/update-code.sh` từ đúng checkout. Cụm dùng ConfigMap theo phiên bản cần đóng gói bản mới và cập nhật các tham chiếu volume tương ứng. `git pull` chỉ đổi code trên máy. Giữ checkpoint Spark, PVC, tham chiếu Secret và revision trước khi thay phiên bản.

| Hiện tượng | Kiểm tra |
|---|---|
| Billing hoặc quota báo lỗi | Project đã liên kết Billing, quyền tài khoản, quota CPU/đĩa trong khu vực |
| Pod Pending hoặc restart | `kubectl describe pod`, `kubectl logs --previous`, bộ nhớ, PVC và readiness |
| Giao diện cũ | Commit, ConfigMap `dashboard-static` và ConfigMap code pod đang mount |
| Dashboard thiếu dữ liệu | Lịch crawl, Kafka, checkpoint Spark, dữ liệu HDFS, alias Batch và khoảng ngày |
| Phân tích bình luận lỗi | Mẫu bình luận, Secret backend và quota AI |

### Cập nhật từ bản còn xử lý theo tỉnh

Tạm dừng `crawl-trends` và `crawl-geo` nếu còn tồn tại, rồi chờ các Job đã bắt đầu kết thúc. Đóng gói lại crawler, API và Spark theo commit mới. Driver dùng `SPEED_QUERIES=ingest,comments,charts`. Giữ nguyên đường dẫn `/checkpoints/ingest`, `/checkpoints/insight-raw`, `/checkpoints/comment-samples` và `/checkpoints/charts`, cùng subscription Kafka của raw ingest.

Đóng gói lại Batch bằng `package-batch-insights.py`. Chạy staging, kiểm tra ba API rồi công bố phiên bản mới qua alias. Các bản ghi địa phương cũ vẫn nằm trong lịch sử HDFS và được bỏ qua khi phân tích dashboard. Sau update, kiểm tra đủ bốn query Streaming, chart mới, mẫu bình luận và dữ liệu ba tab Batch. Giữ ConfigMap và revision trước để khôi phục nếu hậu kiểm lỗi.

## 11. Tạm dừng và bật lại cụm test

Áp dụng cho cluster **test riêng**, profile full, một node pool `default-pool`, ba node và chưa bật autoscaling node pool như hướng dẫn dựng mới. Nếu cấu hình khác hoặc có workload chung, không chạy nguyên lệnh này. Tài liệu là quy trình thao tác, không tự tắt cluster khi đọc.

**Đóng tab/port-forward không tắt VM.** Đưa node về 0 vẫn giữ cluster/PVC và có thể còn phí quản lý/đĩa. Xem [giá GKE](https://cloud.google.com/kubernetes-engine/pricing) và [resize Standard cluster](https://docs.cloud.google.com/kubernetes-engine/docs/how-to/resizing-a-cluster).

### 11.1. Chọn đúng đích và lưu trạng thái trước khi nghỉ

Trong Cloud Shell đã tạo file biến theo hướng dẫn tài khoản mới:

```bash
source "$HOME/music-project.env"
export MUSIC_NODE_POOL="default-pool"
export MUSIC_STATE="$HOME/music-ops/${MUSIC_PROJECT_ID}-${MUSIC_CLUSTER}"
gcloud container clusters get-credentials "$MUSIC_CLUSTER" \
  --project="$MUSIC_PROJECT_ID" --zone="$MUSIC_ZONE"
kubectl config current-context
gcloud container node-pools describe "$MUSIC_NODE_POOL" \
  --cluster="$MUSIC_CLUSTER" --project="$MUSIC_PROJECT_ID" --zone="$MUSIC_ZONE" \
  --format='value(autoscaling.enabled)'
mkdir -p "$MUSIC_STATE"
```

Kiểm tra project/context và node pool không bật autoscaling. Nếu `before-pause.json` đã có từ lần nghỉ chưa phục hồi, không ghi đè; tiếp tục kiểm tra trạng thái lần đó trước.

```bash
test ! -e "$MUSIC_STATE/before-pause.json" && \
  kubectl -n music get deployment,statefulset,cronjob -o json > "$MUSIC_STATE/before-pause.json"
test -s "$MUSIC_STATE/before-pause.json"
```

Giữ file trạng thái riêng ở Cloud Shell; không commit snapshot cluster vào Git.

### 11.2. Ngừng lịch và chờ Job đang chạy

```bash
for task in $(kubectl -n music get cronjob -o name); do
  kubectl -n music patch "$task" --type=merge -p '{"spec":{"suspend":true}}'
done
kubectl -n music get jobs
```

Suspend không dừng Job đang chạy. Đợi tất cả Job active kết thúc hoặc xử lý lỗi bằng log trước khi tiếp tục; không xóa dữ liệu/PVC để dừng Job.

### 11.3. Dừng ứng dụng rồi node

Nếu cụm từng chạy simulator, khối lệnh này đưa cả workload cũ về 0. Khi bật lại, chỉ khởi động các workload của dashboard và pipeline.

```bash
legacy_sim="$(kubectl -n music get statefulset listener-sim --ignore-not-found -o name)"
if [ -n "$legacy_sim" ]; then
  kubectl -n music scale "$legacy_sim" --replicas=0
  kubectl -n music wait --for=delete pod -l app=listener-sim --timeout=5m
fi
kubectl -n music scale deployment/music-api --replicas=0
kubectl -n music wait --for=delete pod -l app=music-api --timeout=5m
kubectl -n music scale deployment/speed-layer --replicas=0
kubectl -n music wait --for=delete pod -l app=speed-layer --timeout=5m
kubectl -n music scale deployment/spark-worker deployment/spark-master deployment/hdfs-checkpoint --replicas=0
kubectl -n music wait --for=delete pod -l 'app in (spark-worker,spark-master,hdfs-checkpoint)' --timeout=5m
kubectl -n music scale statefulset/kafka statefulset/hdfs-datanode statefulset/hdfs-namenode statefulset/elasticsearch --replicas=0
kubectl -n music wait --for=delete pod -l 'app in (kafka,hdfs-datanode,hdfs-namenode,elasticsearch)' --timeout=10m
```

Nếu không còn pod nên `wait` báo không tìm thấy, xác minh bằng `get pods`. Nếu timeout còn Terminating, xử lý trước khi resize. API HPA cấu hình min > 0 ngừng điều chỉnh target được đặt thủ công về 0; không apply lại deployment trong lúc nghỉ. [Kubernetes maintenance mode](https://v1-35.docs.kubernetes.io/docs/concepts/workloads/autoscaling/horizontal-pod-autoscale/#implicit-maintenance-mode-deactivation).

```bash
gcloud container clusters resize "$MUSIC_CLUSTER" --node-pool="$MUSIC_NODE_POOL" \
  --num-nodes=0 --project="$MUSIC_PROJECT_ID" --zone="$MUSIC_ZONE"
gcloud compute instance-groups managed list --project="$MUSIC_PROJECT_ID" \
  --format='table(name,zone.basename(),targetSize)'
kubectl -n music get deployment,statefulset,cronjob,pvc
```

Đọc đích trong câu hỏi xác nhận của gcloud. Thành công khi node pool đúng về 0, workload 0, lịch suspend, PVC còn nguyên. Không xóa namespace hoặc volume để nghỉ.

### 11.4. Bật lại

Mở tab mới thì chạy lại các biến ở mục 11.1 nhưng **không ghi đè snapshot**. Sau đó:

```bash
gcloud container clusters resize "$MUSIC_CLUSTER" --node-pool="$MUSIC_NODE_POOL" \
  --num-nodes=3 --project="$MUSIC_PROJECT_ID" --zone="$MUSIC_ZONE"
kubectl get nodes
```

Đợi ba node Ready. Khởi động dữ liệu trước:

```bash
kubectl -n music scale statefulset/kafka statefulset/hdfs-datanode statefulset/elasticsearch --replicas=3
kubectl -n music scale statefulset/hdfs-namenode --replicas=1
for task in kafka hdfs-namenode hdfs-datanode elasticsearch; do
  kubectl -n music rollout status "statefulset/$task" --timeout=15m
done
kubectl -n music exec hdfs-namenode-0 -- hdfs dfsadmin -safemode get
```

HDFS phải rời safe mode bình thường sau kiểm tra block. Nếu còn ON, xem log/dung lượng/Live DataNodes; không ép leave để bỏ lỗi.

```bash
kubectl -n music scale deployment/hdfs-checkpoint deployment/spark-master --replicas=1
kubectl -n music scale deployment/spark-worker --replicas=3
kubectl -n music rollout status deployment/spark-master --timeout=10m
kubectl -n music rollout status deployment/spark-worker --timeout=10m
kubectl -n music scale deployment/speed-layer --replicas=1
kubectl -n music rollout status deployment/speed-layer --timeout=15m
kubectl -n music scale deployment/music-api --replicas=2
kubectl -n music rollout status deployment/music-api --timeout=10m
```

Khôi phục lịch đúng trạng thái đã lưu, kể cả lịch vốn suspend. Chạy trong cùng tab có `MUSIC_STATE`:

```bash
python3 - <<'PY'
import json, os, pathlib, subprocess
path=pathlib.Path(os.environ['MUSIC_STATE'])/'before-pause.json'
snapshot=json.loads(path.read_text())
retired={'batch-views','batch-similarity','crawl-trends','crawl-geo'}
for item in snapshot['items']:
    if item['kind']!='CronJob' or item['metadata']['name'] in retired: continue
    body={'spec':{'suspend':item['spec'].get('suspend',False),'startingDeadlineSeconds':600}}
    subprocess.run(['kubectl','-n','music','patch','cronjob',item['metadata']['name'],
                    '--type=merge','-p',json.dumps(body)],check=True)
PY
kubectl -n music get deployment,statefulset,cronjob,pvc
```

Sau khi kiểm tra đủ dịch vụ và query tiếp tục tiến độ, xác nhận `batch-insights` và lịch crawl chạy theo trạng thái đã lưu. Hai lịch cũ `batch-views` và `batch-similarity` nếu còn hiện phải đang suspend. Mở web lại theo mục 8. Đổi tên file trạng thái để lần nghỉ sau có bản chụp mới:

```bash
mv "$MUSIC_STATE/before-pause.json" "$MUSIC_STATE/resumed-$(date -u +%Y%m%d%H%M%S).json"
```
