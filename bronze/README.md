# Bronze Layer (Raw NOAA/CPC Teleconnections Data)
## NOAA Climate Prediction Center (Phạm vi điều chỉnh khớp Báo cáo Nhóm 7)

Tầng lưu trữ dữ liệu thô (Raw Ingestion) được thu thập trực tiếp từ cổng dữ liệu công khai của **NOAA Climate Prediction Center (CPC)** theo phân vùng ngày nạp (`ingest_date=YYYY-MM-DD`), đảm bảo tính bất biến, chuẩn hóa byte xuống dòng `LF` và truy xuất nguồn gốc qua mã băm SHA-256.

---

## 1. Cấu trúc thư mục

```text
bronze/
├── data/
│   ├── ingest_date=2026-10-17/
│   │   ├── norm.daily.ao.cdas.z1000.19500101_current.csv   # Chỉ số AO ngày (910 dòng: 2020-01-01..2022-06-28)
│   │   ├── norm.daily.nao.cdas.z500.19500101_current.csv   # Chỉ số NAO ngày (910 dòng: 2020-01-01..2022-06-28)
│   │   ├── norm.daily.pna.cdas.z500.19500101_current.csv   # Chỉ số PNA ngày (910 dòng: 2020-01-01..2022-06-28)
│   │   ├── wksst9120.for                                   # ENSO Niño 3.4 tuần, fixed-width (141 tuần: 2019-10-23..2022-06-29)
│   │   └── _manifest.json                                  # Metadata, URL, SHA-256 nguồn & tệp lưu, kích thước byte, LF
│   └── manifest_download.csv                               # Bảng kê trạng thái tải về
├── scripts/
│   ├── crawl_noaa_cpc.py                                   # Crawler tự động tải 4 nguồn NOAA/CPC theo lịch đích
│   └── inspect_data.py                                     # Kiểm định SHA-256, kích thước byte, LF, số dòng & ngày
└── README.md
```

---

## 2. Đặc tả nguồn dữ liệu & Phạm vi điều chỉnh

Khoảng giữ lại tại Bronze được xác định ngược từ lịch Gold 130 tuần (`07/01/2020 – 28/06/2022`) và cửa sổ tính toán lớn nhất, tránh thu thập dư toàn bộ năm 2019:

| Chỉ số | Tệp nguồn NOAA/CPC | Tần suất | Đơn vị & Mốc chuẩn | Phạm vi giữ lại tại Bronze | Số dòng |
| :--- | :--- | :--- | :--- | :--- | :---: |
| **AO** | `norm.daily.ao.cdas.z1000.19500101_current.csv` | Hằng ngày | Chuẩn hóa CDAS (không đơn vị) | `2020-01-01 .. 2022-06-28` | 910 |
| **NAO** | `norm.daily.nao.cdas.z500.19500101_current.csv` | Hằng ngày | Chuẩn hóa CDAS (không đơn vị) | `2020-01-01 .. 2022-06-28` | 910 |
| **PNA** | `norm.daily.pna.cdas.z500.19500101_current.csv` | Hằng ngày | Chuẩn hóa CDAS (không đơn vị) | `2020-01-01 .. 2022-06-28` | 910 |
| **ENSO (Niño 3.4)** | `wksst9120.for` | Hằng tuần (Thứ Tư) | `SST` & `SSTA` (°C); mốc khí hậu **1991–2020** áp dụng cho `SSTA` | `2019-10-23 .. 2022-06-29` | 141 |
| **Tổng cộng** | **4 tệp nguồn** | — | — | — | **2.871** |

### Lưu ý kỹ thuật
- **Chọn chuỗi lịch sử `cdas`**: Không sử dụng tệp dự báo `gfs`/`gefs`.
- **Phân tách đơn vị và mốc khí hậu**: `AO`, `NAO`, `PNA` là chỉ số chuẩn hóa không đơn vị; mốc khí hậu `1991–2020` chỉ áp dụng cho `SSTA` Niño 3.4 (°C), không gán chung cho ba chỉ số ngày.
- **Lý do giữ ENSO từ `23/10/2019` đến `29/06/2022`**: Tuần Gold đầu `07/01/2020` dùng Thứ Tư `08/01/2020`, cửa sổ 12 tuần `enso84` lùi 11 tuần về `23/10/2019` (10 mốc cuối 2019 + 2 mốc đầu 2020); tuần Gold cuối `28/06/2022` dùng Thứ Tư `29/06/2022`. Trong khi đó `AO/NAO/PNA` chỉ cần cửa sổ 7 ngày (`01/01–07/01/2020`) nên không cần phần đệm năm 2019.
- **Định dạng cố định `.for`**: Tệp `wksst9120.for` có các giá trị âm dính liền cột trước (ví dụ `25.7-0.9`, `26.9-0.6`), phải đọc theo độ rộng cột cố định hoặc regex ở tầng Silver.
- **Tính toàn vẹn & chuẩn hóa xuống dòng `LF`**: Mọi tệp văn bản lưu tại Bronze đều chuẩn hóa về ký tự xuống dòng `LF` (`\n`, UTF-8) để tránh lệch SHA-256 giữa `CRLF` và `LF`. `_manifest.json` phân biệt rõ `source_sha256` (tệp nguồn tải từ NOAA trước khi lọc) và `saved_sha256` / `saved_size_bytes` (tệp đã lưu sau lọc).

---

## 3. Cách chạy crawler & kiểm tra dữ liệu

```bash
# Kiểm tra toàn vẹn SHA-256, kích thước byte, xuống dòng LF và tổng 2.871 bản ghi
python3 bronze/scripts/inspect_data.py

# Tải snapshot mới — tự động suy phạm vi 910 ngày / 141 tuần từ gold/data/usdm_week_dates.csv
python3 bronze/scripts/crawl_noaa_cpc.py

# Tùy chọn chỉ định phạm vi riêng hoặc giữ nguyên toàn bộ lịch sử gốc từ NOAA
python3 bronze/scripts/crawl_noaa_cpc.py --daily-start 2020-01-01 --daily-end 2022-06-28 --enso-start 2019-10-23 --enso-end 2022-06-29 --overwrite
python3 bronze/scripts/crawl_noaa_cpc.py --keep-raw-full --overwrite
```
