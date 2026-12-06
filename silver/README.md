# Silver Layer (Cleaned & Conformed Parquet)
## NOAA Teleconnections (Phạm vi điều chỉnh khớp Báo cáo Nhóm 7)

Tầng dữ liệu chuẩn hóa (**Single Source of Truth**) chuyển các tệp văn bản Bronze thành hai bảng Parquet có kiểu dữ liệu thống nhất (`datetime64[ns]`, `float64`), kiểm định chặt chẽ tính liên tục lẫn ngày biên — **chưa áp dụng phép ánh xạ Thứ Ba hay trung bình trượt** (thuộc trách nhiệm tầng Gold).

---

## 1. Cấu trúc thư mục

```text
silver/
├── data/
│   ├── climate_daily.parquet          # Bảng ngày hợp nhất AO, NAO, PNA (910 dòng, 4 cột, Snappy)
│   ├── enso_weekly.parquet            # Bảng tuần ENSO Niño 3.4 SST & SSTA (141 dòng, 3 cột, Snappy)
│   ├── quality_reports/
│   │   ├── quality_report.json        # Báo cáo kiểm định & thống kê mô tả tính trên phạm vi điều chỉnh
│   │   └── quality_report.csv         # Tóm tắt kiểm định dạng bảng
│   ├── manifests/
│   │   └── manifest.json              # Nhật ký thực thi & Data Lineage (SHA-256 Bronze -> Silver)
│   └── metadata/
│       └── schema.json                # Đặc tả schema, đơn vị, mốc khí hậu, nguồn & ngày nạp
├── scripts/
│   ├── noaa_bronze_to_silver.py       # Pipeline xử lý Bronze -> Silver Parquet
│   ├── verify_silver_to_gold.py       # Kiểm chứng tái tạo 100% Gold từ Silver & lịch USDM
│   ├── test_silver_pipeline.py        # Unit test suite (13 test: range, LF, parser, biên ngày, rolling)
│   └── requirements.txt               # Thư viện Python phụ thuộc
└── README.md
```

---

## 2. Đặc tả dữ liệu

### 2.1. Bảng `climate_daily.parquet`
- **Định dạng**: Apache Parquet (nén Snappy).
- **Quy mô**: **910 dòng, 4 cột**, liên tục từng ngày từ **`2020-01-01` → `2022-06-28`**, 0 trùng lặp, 0 null.
- **Schema**:
  - `date` (`datetime64[ns]`): Khóa chính, ngày quan trắc.
  - `ao` (`float64`): Chỉ số Arctic Oscillation (CDAS z1000, không đơn vị).
  - `nao` (`float64`): Chỉ số North Atlantic Oscillation (CDAS z500, không đơn vị).
  - `pna` (`float64`): Chỉ số Pacific/North American (CDAS z500, không đơn vị).

### 2.2. Bảng `enso_weekly.parquet`
- **Định dạng**: Apache Parquet (nén Snappy).
- **Quy mô**: **141 dòng, 3 cột**, liên tục cách đều 7 ngày từ **`2019-10-23` → `2022-06-29`**, 100% là Thứ Tư (`dayofweek == 2`), 0 trùng lặp, 0 null.
- **Schema**:
  - `source_week_date` (`datetime64[ns]`): Khóa chính, ngày Thứ Tư gốc của NOAA CPC (không dịch ngày, không nội suy sang ngày).
  - `nino34_sst` (`float64`): Nhiệt độ mặt biển tuyệt đối vùng Niño 3.4 (°C).
  - `nino34_ssta` (`float64`): Dị thường nhiệt độ mặt biển vùng Niño 3.4 (°C, mốc khí hậu `1991–2020`).

### 2.3. Quy tắc kiểm định chất lượng (Quality Gates — Fail-fast)
- **Tách đúng định dạng ENSO `.for`**: Hỗ trợ cả bản đã chọn riêng Niño 3.4 (3 cột) lẫn bản đầy đủ (9 cột); bảo toàn dấu âm dính liền như `25.7-0.9` hay `26.9-0.6`.
- **Kiểm tra liên tục đi kèm đối chiếu ngày biên và số dòng kỳ vọng**: Không chỉ kiểm tra liên tục giữa `min` và `max`, pipeline còn đối chiếu đúng ngày đầu (`2020-01-01` / `2019-10-23`), ngày cuối (`2022-06-28` / `2022-06-29`) và số bản ghi kỳ vọng (`910` / `141`) suy từ `usdm_week_dates.csv` để phát hiện chuỗi bị cắt mất hai đầu.
- **Ngưỡng phát hiện mã thiếu**: Dừng lỗi ngay (`ValueError`) nếu có bảng rỗng, trùng khóa ngày, ngày khuyết, ngày ENSO không phải Thứ Tư, giá trị `NaN`/`inf`, hoặc nghi mã thiếu NOAA (`|x| ≥ 99`). Không tự nội suy hay điền thiếu; giữ nguyên giá trị âm và bằng `0` hợp lệ.
- **Tái lập xác định**: Hỗ trợ tham số `--snapshot-dir` để chỉ rõ bản thu thập Bronze đầu vào khi tái lập và ghi kèm `bronze_snapshot`, `ingest_date` vào `schema.json`, `manifest.json`, `quality_report.json`.

---

## 3. Cách chạy pipeline & kiểm thử

```bash
# 1. Chạy Unit Tests (13 tests kiểm định phạm vi, chuẩn LF, parser, kiểm tra biên & logic rolling)
python3 silver/scripts/test_silver_pipeline.py -v

# 2. Chạy tái tạo Silver từ snapshot Bronze xác định
python3 silver/scripts/noaa_bronze_to_silver.py --snapshot-dir bronze/data/ingest_date=2026-10-17 --overwrite

# 3. Kiểm chứng độ tương đồng 100% giữa Silver và Gold climate_weekly (Parquet + CSV)
python3 silver/scripts/verify_silver_to_gold.py --weeks 20200107 20210601 20220628
```
