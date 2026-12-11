# Báo cáo Day 25: SRE cho dịch vụ LLM

Họ tên: VŨ MẠNH HOẠCH · MSSV: 2A202603500 · Máy đo (CPU, số lõi, OS, Python): i5-12450HX, 8 lõi, Windows 11, Python 3.15.2

Mọi số liệu dẫn kèm đường dẫn tệp trong `results/`.

## Phần A: SLI, SLO và baseline

**A1.** SLI và lý do tách TTFT với TPOT:
- **SLI đã chọn:**
  1. **Availability SLI**: tỉ lệ request trả HTTP `200` trên tổng request hợp lệ (`success_rate` trong `results/baseline.json`). SLO: `≥ 0.99` trong cửa sổ `30` ngày (`submission/slo.json`).
  2. **Latency SLI**: phân vị **p95 TTFT** (`ttft_ms.p95`, đo từ lúc gateway nhận request đến token SSE đầu tiên, bao gồm cả hàng đợi, retry và backoff). SLO: `≤ 800 ms`.
  3. **Composite Goodput SLI (`good_rate`)**: tỉ lệ request vừa HTTP `200` vừa có `ttft_ms ≤ 800 ms`; **TPOT** (`tpot_ms`) được theo dõi riêng như SLI chất lượng streaming.
- **Vì sao tách TTFT và TPOT:** Với giao diện streaming CSKH, người dùng cảm nhận độ phản hồi ban đầu qua **TTFT** (bị chi phối bởi hàng đợi decode slot, prefill và retry/backoff; tối ưu bằng admission control, load shedding, circuit breaker), còn **TPOT** phản ánh tốc độ sinh token liên tục (`p50 = 8.51 ms` trên `main-large` ở `results/baseline.json`, `4.51 ms` trên `fallback-small` ở `results/chaos.json`; phụ thuộc kích thước model, batch size). Gộp hai số thành một "total latency" sẽ che giấu TTFT spike ở câu trả lời ngắn và trộn lẫn biến thiên độ dài output (`max_tokens`) với tắc nghẽn hàng đợi.

**A2.** Tự tính lại p95 TTFT từ `results/baseline.requests.jsonl`:
- Chạy script Python đọc `results/baseline.requests.jsonl` (`137` dòng, `137` request `status == 200`), sắp xếp `ttft_ms` tăng dần và lấy phần tử tại chỉ số `min(len - 1, int(0.95 * len)) = int(0.95 * 137) = 130`:
  - `p50 = 133.0 ms`, `p95 = 214.3 ms`, `p99 = 273.6 ms` — **khớp 100%** với `results/baseline.json` (`ttft_ms.p95 = 214.3 ms`, `success_rate = 1.0`, `meets_slo = true`).
- **Lý do có thể lệch nếu dùng công cụ khác:** `vlab/gateway.py` dùng công thức nearest-rank `s[min(len(s) - 1, int(q * len(s)))]` và chỉ tính trên các request `status == 200`; nếu tính bằng nội suy tuyến tính (`numpy.percentile` / `statistics.quantiles`) hoặc tính cả request lỗi timeout, kết quả p95 sẽ lệch nhẹ.

**A3.** Error budget 30 ngày của SLO availability 99% (`budget = 1 - 0.99 = 0.01`):
- **Theo phút:** `30 ngày × 24 giờ × 60 phút = 43.200 phút` → error budget = `43.200 × 0.01 = 432 phút`.
- **Theo số request lỗi ở 300 req/phút:** tổng lưu lượng 30 ngày = `43.200 × 300 = 12.960.000 request` → error budget = `12.960.000 × 0.01 = 129.600 request lỗi`.

## Phần B: Resilience dưới chaos

**B1.** Bảng trước/sau theo từng hook (từ `results/before/chaos.json` qua từng bước đến `results/chaos.json`):

| Thay đổi | errors: success / p95 / amp | outage: success / p95 / amp | ratelimit: success / p95 / amp |
|---|---|---|---|
| starter (`results/before/chaos.json`) | 0.7681 / 164.0 ms / 1.0 | 0.0 / None / 1.0 | 0.8519 / 171.0 ms / 1.0 |
| + `is_retryable` & `backoff_delay` tôn trọng `retry-after ≤ 1.5s`, `max_attempts=3` (`results/b1_retry_honour_ra/chaos.json`) | 1.0 / 226.7 ms / 1.29 | 0.0 / None / 3.0 | 0.9136 / 1171.8 ms / 1.321 |
| + `backoff_delay` giới hạn trần `0.35s` (`results/b1_retry_capped_ra/chaos.json`) | 1.0 / 241.0 ms / 1.29 | 0.0 / None / 3.0 | 0.8642 / 523.1 ms / 1.383 |
| + `CircuitBreaker` (`threshold=5, reset_s=5.0`, `results/b2_breaker/chaos.json`) | 0.9855 / 225.1 ms / 1.275 | 0.0 / None / 0.174 | 0.8642 / 511.6 ms / 1.358 |
| + `fallback_model="fallback-small"` (`results/b3_fallback/chaos.json`) | 1.0 / 233.4 ms / 1.29 | 1.0 / 166.9 ms / 1.174 | 0.8765 / 1111.8 ms / 1.58 |
| Final policy (+ `TokenBucket` & `should_shed`, `results/chaos.json`) | **1.0 / 232.0 ms / 1.29** | **1.0 / 144.8 ms / 1.174** | **0.8765 / 1152.6 ms / 1.593** |

**B2.** Status được retry và lý do:
- **Retry:** `408` (Request Timeout), `429` (Rate Limited), `500`, `502`, `503`, `504` (lỗi nhất thời của provider/mạng). Dùng exponential backoff (`base = 0.05s`, `cap = 0.35s`) kết hợp full jitter `rng.uniform(0, min(cap, base * 2^(attempt-1)))` để trải đều retry và tránh retry storm đồng pha.
- **Không retry `4xx` khác (`400`, `401`, `403`, `404`, `422`):** Đây là lỗi cố định từ phía client/payload/xác thực; thử lại chắc chắn vẫn lỗi nên chỉ làm tăng `amplification`, đốt CPU/slot/quota vô ích và kéo dài TTFT của toàn hệ thống. Với request có tác dụng phụ không idempotent, retry mù còn gây lặp hành động nếu phía upstream đã xử lý trước khi rớt kết nối.

**B3.** Đánh đổi `retry-after` với TTFT ở kịch bản `ratelimit`:
- Trong `vlab/provider.py`, khi vượt ITPM (15k/phút), header `retry-after` luôn tối thiểu `1 s` (`max(1, round(wait))`).
- Nếu chờ đúng `retry-after` (trần `1.5s`, `results/b1_retry_honour_ra/chaos.json`), `success_rate` tăng từ `0.8519` lên `0.9136`, nhưng `p95 TTFT` vọt lên `1171.8 ms` (vượt SLO `800 ms`) làm `good_rate` tụt còn `0.8025`.
- Nếu giới hạn trần backoff ở `0.35 s` (`results/b1_retry_capped_ra/chaos.json`), `p95 TTFT` giữ được ở `523.1 ms` (`good_rate = 0.8272`, `success_rate = 0.8642`).
- Khi bật thêm `fallback-small` (`results/chaos.json`), vì hai model dùng chung bucket ITPM theo `api_key`, request bị `429` tiếp tục thử fallback khiến `p95 TTFT` lên `1152.6 ms` (`good_rate = 0.7654`, `success_rate = 0.8765`, `amplification = 1.593`). **Lựa chọn:** giữ trần delay `0.35 s` để không tự làm vỡ TTFT SLO ở tầng retry đơn lẻ, đồng thời ở môi trường thật nên dùng key riêng cho fallback hoặc không fallback khi lỗi là `429` theo key.

## Phần C: Công bằng giữa tenant và load shedding

**C1.** Cách chọn `tenant_rate_per_s` và `tenant_burst`:
- `main-large` có `6` decode slot và thời gian phục vụ trung bình đo được trong `results/baseline.requests.jsonl` là `W = 400.95 ms` (`0.4010 s`) → công suất lý thuyết `~15 req/s` (`6 / 0.40095 = 14.96 req/s`).
- Tải bình thường của `shop` là `5–8 req/s` (trong `results/baseline.json`, burst Poisson ngẫu nhiên đạt `137 request / 15 s ≈ 9.13 req/s`).
- Chọn `tenant_rate_per_s = 10.0` (~67% công suất provider, đủ để `shop` đạt `success_rate = 1.0` ở `baseline` nhưng chặn `noisy` ở mức ~10 req/s, chừa ~5 req/s cho `shop`) và `tenant_burst = 12` (~1.2s burst cho các cụm Poisson ngắn của tenant bình thường).

**C2.** Trả `503` sớm tốt hơn xếp hàng, số liệu `shop` và `noisy` trước/sau:
- **Cơ chế:** Khi tổng tải vượt số slot (`6`), các request dư bị nghẽn trong hàng đợi semaphore của provider làm thời gian chờ `W_q` tăng tuyến tính theo kích thước hàng đợi, khiến **mọi** request (kể cả `shop` hợp lệ) đều vượt quá TTFT `800 ms` và còn gây timeout `504`.
- **Số liệu trước/sau (`results/before/fairness.json` → `results/fairness.json`):**
  - Trước (starter): `shop` có `success_rate = 0.9722` nhưng `good_rate = 0.1111`, `p95 TTFT = 9966.6 ms` (1 lỗi `504`); `noisy` có `good_rate = 0.0557`, `p95 TTFT = 9881.4 ms`.
  - Sau (`TokenBucket` + `should_shed` với `max_inflight = 10`, siết xuống `max(6, int(10 * 0.7)) = 7` khi `recent_p95_ttft_ms > 650 ms`): `noisy` bị chặn `194/305` request bằng `429` và `6` request bằng `503` (`good_rate = 0.3443`, `p95 TTFT = 336.0 ms`); nhờ đó `shop.good_rate` tăng từ `0.1111` lên **`0.9444`** (`34/36` đạt `200`, `2` request bị shed `503`), `p95 TTFT` giảm **35 lần** xuống **`282.7 ms`**.

**C3.** Token bucket khi có nhiều replica và bản production:
- Nếu chạy `3` replica gateway với `TokenBucket` trong RAM, mỗi replica cấp độc lập `10 req/s` (`burst 12`), nên load balancer round-robin sẽ cho phép một tenant bắn tới `3 × 10 = 30 req/s` và vẫn làm sập provider.
- **Bản production cần:**
  1. **Redis + Lua script nguyên tử** (hoặc `EVALSHA`) để đọc-nạp-trừ token trong một thao tác atomic dùng chung cho mọi replica gateway (tránh race condition và tránh sai lệch đồng hồ client bằng `redis.call('TIME')`).
  2. **Giới hạn theo token (TPM/ITPM + dự toán output token)** thay vì chỉ đếm số request (RPS), vì một prompt 8.000 token tiêu tốn tài nguyên prefill/KV-cache và quota ITPM gấp hàng trăm lần prompt 50 token.

## Phần D: Capacity, đầu gối, Little's law

**D1.** Đầu gối trước và sau khi sửa, bảng goodput theo offered (`results/before/ramp.csv` vs `results/ramp.csv`):

| Offered (req/s) | Before: goodput / good_rate / p95 TTFT | After: goodput / good_rate / p95 TTFT |
|---:|---|---|
| 4 | 3.5 / 1.0 / 163.1 ms | 3.5 / 1.0 / 158.2 ms |
| 8 | 6.33 / 1.0 / 201.5 ms | 6.33 / 1.0 / 216.2 ms |
| 12 | 11.83 / 1.0 / 405.6 ms | 11.5 / 0.9718 / 341.5 ms |
| 16 | 17.17 / 0.981 / 768.7 ms | 16.0 / 0.9143 / 373.9 ms |
| 20 | 7.0 / 0.3621 / 1566.7 ms | 15.5 / 0.8017 / 384.4 ms |
| 24 | 7.67 / 0.3172 / 3040.3 ms | 15.83 / 0.6552 / 439.9 ms |
| 28 | 3.0 / 0.1017 / 5097.3 ms | **16.17 / 0.548 / 448.7 ms** |

- **Trước (`results/before/ramp_meta.json`):** `first_step_below_slo_rps = 16`, `max_goodput_rps = 17.17` tại `16 req/s`. Sau đầu gối `~16 req/s`, hàng đợi phình làm goodput **sụp đổ** từ `17.17` xuống `7.0` (`20 req/s`) và chỉ còn `3.0 req/s` tại `28 req/s` (`p95 TTFT = 5097.3 ms`).
- **Sau (`results/ramp_meta.json`):** Nhờ `TokenBucket` và `should_shed`, từ `16` đến `28 req/s` goodput **đi ngang ổn định ở vùng bão hòa `15.5–16.17 req/s`** (`16.17 req/s` tại `28 req/s`, bằng `100%` `max_goodput_rps`, vượt xa ngưỡng `80%`), đồng thời `p95 TTFT` luôn giữ `≤ 448.7 ms` (trong SLO `800 ms`).

**D2.** Kiểm định luật Little (`L = λ · W`):
- Provider `main-large` có `S = 6` decode slot (`vlab/provider.py`).
- Thời gian giữ decode slot bên trong semaphore là `W_slot ≈ 0.12 s + 31 × 0.008 s = 0.368 s`, cho thông lượng tối đa lý thuyết tại provider là `λ_max_slot = 6 / 0.368 ≈ 16.30 req/s`.
- Trong khi đó, thời gian phục vụ đầu-cuối (end-to-end) đo từ `results/baseline.requests.jsonl` (tải nhẹ `8 req/s`, chưa xếp hàng) là `mean total_ms = 400.95 ms` (`W_e2e ≈ 0.4010 s`, bao gồm thêm overhead HTTP/gateway ngoài semaphore), tương ứng `λ_max_e2e = 6 / 0.40095 ≈ 14.96 req/s`.
- So với thực đo: `max_goodput_rps` đạt `16.17 req/s` (`results/ramp_meta.json`) và `17.17 req/s` ở starter (`results/before/ramp_meta.json`). `16.17 req/s` khớp sát mức lý thuyết `16.30 req/s` (chênh < 1%), còn mức `17.17` ở starter nằm trong biên dao động mẫu ngắn `6 s` của phân phối Poisson và jitter `0.7..1.3 × ttft`.

**D3.** Số replica cho `60 req/s` trong SLO và giả định:
- **Giả định:** (1) Mỗi replica `main-large` (6 slot) có vùng vận hành an toàn đạt SLO `good_rate ≥ 0.99` và `p95 TTFT ≤ 800 ms` là **`12 req/s`** (~75–80% công suất bão hòa `~15–16 req/s` nhằm hấp thụ burst Poisson, đối chiếu bậc `12 req/s` trong `results/before/ramp.csv`); (2) cần dự phòng **N+1** để chịu lỗi mất 1 replica hoặc rolling deploy; (3) gateway chủ yếu chờ I/O streaming, CPU nhẹ.
- **Provider replicas:** `ceil(60 / 12) = 5` replica chạy tải + `1` replica dự phòng = **6 replica provider** (tổng 36 slot; ở `60 req/s`, `L = 60 × 0.40095 ≈ 24.1` slot bận → hệ số sử dụng `67%`, còn dư `12` slot cho burst).
- **Gateway replicas:** Theo Little's law cần giữ `~24–30` kết nối đồng thời, chỉ cần **2–3 replica gateway** stateless sau load balancer (N+1, kết hợp `/readyz` để drain kết nối khi deploy) dùng chung Redis Lua cho `TokenBucket`.

## Phần E: Cảnh báo, runbook, postmortem

**E1.** Ngưỡng các rule trong `submission/alerts.json` và % error budget (`budget = 1%`, 30 ngày = `43.200 phút`):
- `page-fast` (`severity: page`, `long_window_min: 60`, `short_window_min: 5`, `burn_rate: 14.4`): tiêu `14.4 × (60 / 43.200) = 2.0%` error budget trong `1 giờ` (cạn 100% budget sau ~50 giờ). Trong `results/alerts.json`, phát hiện `fast_burn` sau **`34 phút`**.
- `page-slow` (`severity: page`, `long_window_min: 360`, `short_window_min: 30`, `burn_rate: 6.0`): tiêu `6.0 × (360 / 43.200) = 5.0%` error budget trong `6 giờ` (cạn 100% sau 5 ngày). Phát hiện `slow_burn` sau **`273 phút`**.
- `ticket-chronic` (`severity: ticket`, `long_window_min: 4320`, `short_window_min: 360`, `burn_rate: 1.0`): tiêu `1.0 × (4320 / 43.200) = 10.0%` error budget trong `3 ngày` (cạn 100% đúng 30 ngày). Bắt sự cố `chronic` bằng ticket sau **`2200 phút`** mà không đánh thức on-call (`chronic_paged: false`).
- **Tác dụng 2 cửa sổ (tỉ lệ `1/12`):** Cửa sổ dài lọc nhiễu ngắn hạn nên `blip_paged: false` và `noise_pages: 0`; cửa sổ ngắn bảo đảm cảnh báo tự tắt nhanh ngay sau khi sự cố được khắc phục.

**E2.** Runbook cho cảnh báo `page-fast`:
- **Triệu chứng:** Cảnh báo `page-fast` bắn khi burn rate > `14.4×` (tỉ lệ lỗi > `14.4%`) trên cả cửa sổ `60m` và `5m`; CSKH phản ánh chậm/lỗi chat hoặc tỷ lệ fallback tăng đột biến.
- **Dashboard & Log/Span cần kiểm tra:**
  - Log JSON (`results/*.requests.jsonl`): nhóm theo `status` (`429`, `503`, `504`, `502`), `reason` (`breaker_open`, `tenant_rate_limit`, `shed`, `provider_503`, `provider_429`), `tenant`, `model`, `fallback`, `attempts`, `ttft_ms`.
  - OTel GenAI Span (`results/*.spans.jsonl`): lọc `status == "ERROR"`, đối chiếu `attributes["gen_ai.request.model"]`, `attributes["gen_ai.response.model"]`, `attributes["http.response.status_code"]`, `attributes["app.tenant"]`, `attributes["app.attempts"]`.
  - Health probe gateway: `/healthz` (liveness) và `/readyz` (readiness).
- **Các bước giảm thiểu theo thứ tự:**
  1. **Xác định nguyên nhân trong 5 phút đầu:** kiểm tra phân bố `status` + `reason` + `tenant`.
  2. **Nếu lỗi `503`/`504` từ `main-large`:** xác nhận `CircuitBreaker` đã mở (`reason == "breaker_open"`) và lưu lượng đã chuyển sang `fallback-small` (`fallback == true`). Nếu breaker chưa mở hoặc chập chờn, ép hạ tải hoặc chuyển 100% traffic sang `fallback-small`.
  3. **Nếu `tenant_rate_limit` / 1 tenant gây nghẽn hàng đợi:** siết `tenant_rate_per_s` và `tenant_burst` cho tenant ồn (`noisy`/`batch`), giữ `max_inflight` bảo vệ `shop`/`bank`.
  4. **Nếu provider trả `429` diện rộng:** kiểm tra quota ITPM theo key, phân tách key hoặc bật shed sớm để giữ TTFT p95 ≤ 800 ms cho request được phục vụ.
  5. **Nếu lỗi hạ tầng một node gateway:** gỡ node khỏi load balancer bằng `/readyz` (`503`) để drain kết nối sạch rồi restart.
- **Khi nào escalate:** Sau **15 phút** không hạ được burn rate cửa sổ `5m` dưới `14.4×`, hoặc cả `main-large` lẫn `fallback-small` đều `503`/`429` diện rộng → escalate lên Tech Lead / Provider Account Support & Incident Commander.
- **Khi nào đóng cảnh báo:** Burn rate cửa sổ `5m` và `60m` đều giảm về `< 1.0×` liên tục trong 30 phút, `p95 TTFT ≤ 800 ms`, `success_rate ≥ 0.99`, đã cập nhật log sự cố.

**E3.** Postmortem không đổ lỗi — Sự cố `fast_burn` (Ngày 5, `start_min = 7800`):
- **Tóm tắt:** Vào phút `7800` (Ngày 5, 10:00), hệ thống gặp tỷ lệ lỗi `25%` (`error_ratio = 0.25`) kéo dài `60 phút` (`duration_min = 60`). Cảnh báo `page-fast` kích hoạt sau **`34 phút`** (`results/alerts.json`).
- **Tác động:** Tiêu thụ **`4.66%`** error budget cả tháng (`budget_consumed = 0.0466` trong `results/alerts.json`, tương đương ~20.1 phút downtime quy đổi); không gây sập hoàn toàn nhưng làm giảm khả dụng đáng kể trong giờ cao điểm ban ngày (300 req/phút).
- **Timeline (phút mô phỏng từ đầu chu kỳ 30 ngày):**
  - `T+0 (m=7800)`: Tỷ lệ lỗi tăng vọt từ nền `0.1%` lên `25%`.
  - `T+34 (m=7834)`: Cả cửa sổ `60m` và `5m` vượt ngưỡng burn `14.4×`, rule `page-fast` kích hoạt Pager.
  - `T+35..55`: On-call kiểm tra log JSON (`status=503`, `reason`), xác nhận `CircuitBreaker` và chuyển tải sang fallback / điều chỉnh ngưỡng shed.
  - `T+60 (m=7860)`: Tỷ lệ lỗi trở về nền `0.1%`; cửa sổ `5m` tắt báo động ngay sau đó.
- **Nguyên nhân gốc giả định:** Provider upstream quá tải cục bộ hoặc triển khai cấu hình mới gây trả `503` ngẫu nhiên ~25% call ở `main-large`, trong khi độ trễ phát hiện của rule `60m` đạt ngưỡng sau `34 phút` do lưu lượng đầu sự cố hòa với 26 phút nền sạch trước đó.
- **Điều làm tốt:** Hệ thống cảnh báo multiwindow phát hiện đúng sự cố lớn mà không báo giả (`noise_pages = 0`, `blip_paged = false`); cấu trúc log JSON và OTel span giúp khoanh vùng model/tenant nhanh.
- **Điều cần cải thiện:** Thời gian phát hiện `34 phút` làm mất 4.66% budget (cao hơn mức lý tưởng 2%); cần tự động hóa cơ chế failover / adaptive shedding khi error rate upstream vượt 10% trong 2 phút.
- **Action items:**
  1. Thiết lập tự động kích hoạt circuit breaker & fallback đa vùng/đa key khi `5xx > 10%` (Owner: Platform SRE, hạn: tuần tới).
  2. Bổ sung dashboard burn-rate thời gian thực theo từng tenant & model kèm liên kết thẳng từ alert `page-fast` tới runbook (Owner: Observability Eng, hạn: 2 tuần).
  3. Diễn tập Chaos GameDay định kỳ hàng tháng kịch bản mất `25%` response để kiểm chứng MTTR < 15 phút (Owner: SRE Lead, hạn: cuối tháng).

## Ghi chú dùng AI

- **Công cụ sử dụng:** Trợ lý lập trình AI (Antigravity / Gemini) hỗ trợ giải thích các khái niệm SRE và LLM. Giải thích cách dùng các lệnh lab.py, ý nghĩa từng trường dữ liệu trong results/*.json, cách tính cảnh báo và cách python3 -m labkit kiểm tra bài. Đặt câu hỏi gợi mở để bạn tự đối chiếu số liệu thực tế.
- **Cách kiểm chứng độc lập:** Toàn bộ số liệu trong báo cáo đều được sinh trực tiếp từ harness gốc không chỉnh sửa (`lab.py`, `vlab/gateway.py`, `vlab/provider.py` đối chiếu nguyên vẹn qua `FROZEN.sha256`), tự kiểm chứng lại p95 TTFT và mean `total_ms` bằng Python trên `results/baseline.requests.jsonl`, và kiểm tra hình thức toàn bài qua `py -m labkit`.
