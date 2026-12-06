# NOAA Teleconnections Climate Data Lakehouse
## Kiến trúc Medallion 3 Tầng: Bronze → Silver → Gold (2020 – 2022)

Kho dữ liệu chỉ số viễn liên khí hậu (NOAA/CPC Teleconnections: **AO, NAO, PNA, ENSO Niño 3.4**) được chuẩn hóa theo kiến trúc Medallion 3 tầng, đồng bộ 100% theo lịch Thứ Ba hằng tuần của **U.S. Drought Monitor (USDM)** phục vụ phân tích, trực quan hóa và mô hình hóa dự báo hạn hán trên toàn lãnh thổ Hoa Kỳ liền kề (CONUS).

- **Người phụ trách**: Nguyễn Trung Kiên (NOAA Teleconnections — Nhóm 7, IT5425)
- **Tham chiếu phương pháp**: Erhardt et al. (2024), *Scientific Data* 11, 375 — script gốc `TeleconnectionsForDryad.R` (`heplersa/USDMdata`)
- **Đồng bộ báo cáo**: Khớp hoàn toàn với **Mục 2.4 (`Bao_cao_Nhom_7.pdf`)** về phạm vi điều chỉnh (910 ngày `AO/NAO/PNA`, 141 tuần `ENSO` từ `23/10/2019`, 130 tuần Gold).

---

## 1. Sơ đồ Tổng quan Hệ thống (System Architecture)

Toàn bộ dữ liệu và mã nguồn xử lý được tổ chức đồng bộ theo cấu trúc chuẩn của nhóm:

```text
NOAA_KienNT/
│
├── bronze/                         # TẦNG DỮ LIỆU THÔ (RAW INGESTION)
│   ├── data/                       # ingest_date=2026-10-17/ (3 CSV ngày × 910 dòng + wksst9120.for 141 tuần + _manifest.json)
│   │                               # manifest_download.csv (nhật ký trạng thái tải về, chuẩn LF)
│   ├── scripts/                    # crawl_noaa_cpc.py, inspect_data.py
│   └── README.md                   # Hướng dẫn chi tiết tầng Bronze
│
├── silver/                         # TẦNG DỮ LIỆU CHUẨN HÓA (CONFORMED PARQUET)
│   ├── data/                       # climate_daily.parquet (910 ngày, 4 cột), enso_weekly.parquet (141 tuần, 3 cột)
│   │                               # quality_reports/ (quality_report.json, quality_report.csv)
│   │                               # manifests/ (manifest.json — Data Lineage SHA-256)
│   │                               # metadata/ (schema.json — đặc tả cột, đơn vị, mốc khí hậu, ngày nạp)
│   ├── scripts/                    # noaa_bronze_to_silver.py, verify_silver_to_gold.py,
│   │                               # test_silver_pipeline.py, requirements.txt
│   └── README.md                   # Hướng dẫn chi tiết tầng Silver
│
├── gold/                           # TẦNG DỮ LIỆU TINH LUYỆN (ML-READY WEEKLY MART)
│   ├── data/                       # climate_weekly.parquet (130 tuần × 8 cột), climate_weekly.csv,
│   │                               # usdm_week_dates.csv, validation.txt,
│   │                               # comparison_reports/ (weekly_lineage.csv, verification_summary.json)
│   ├── scripts/                    # noaa_silver_to_gold.py, input_manifest.csv, environment_info.txt
│   └── README.md                   # Hướng dẫn chi tiết tầng Gold
│
├── references/                     # TÀI LIỆU & NGUỒN THAM CHIẾU NGHIÊN CỨU
│   └── README.md                   # Dryad dataset, GitHub heplersa/USDMdata, quy ước đối chiếu
│
├── requirements.txt                # Thư viện Python phụ thuộc (pandas, numpy, pyarrow, pytest)
├── .gitignore                      # Loại trừ file tạm Python/OS
└── README.md                       # TÀI LIỆU KIẾN TRÚC TỔNG THỂ
```

---

## 2. Phạm vi dữ liệu điều chỉnh & Bảng đối chiếu các tầng (Data Pipeline Matrix)

Phạm vi lưu giữ tại Bronze và Silver được xác định ngược trực tiếp từ lịch Gold (130 tuần Thứ Ba `07/01/2020 – 28/06/2022`) và độ dài cửa sổ tính toán lớn nhất:
- **AO, NAO, PNA**: tuần đầu `07/01/2020` cần 7 ngày `01/01–07/01/2020` ⇒ không cần phần đệm năm 2019; giữ đúng **`01/01/2020 – 28/06/2022`** (`910` ngày).
- **ENSO Niño 3.4**: tuần đầu `07/01/2020` gắn với Thứ Tư `08/01/2020`; cửa sổ `enso84` (12 Thứ Tư) cần lùi 11 tuần về **`23/10/2019`** (10 mốc cuối 2019 + 2 mốc đầu 2020); tuần cuối `28/06/2022` cần Thứ Tư **`29/06/2022`** ⇒ giữ đúng **`23/10/2019 – 29/06/2022`** (`141` tuần).

| Tiêu chí | Bronze Layer | Silver Layer | Gold Layer |
| :--- | :--- | :--- | :--- |
| **Thư mục tích hợp** | `bronze/` | `silver/` | `gold/` |
| **Dữ liệu (`data/`)** | 3 CSV ngày (`AO/NAO/PNA`) + 1 fixed-width `.for` (`wksst9120.for`) | Parquet (Snappy): `climate_daily.parquet` + `enso_weekly.parquet` | Parquet & CSV: `climate_weekly.parquet`, `climate_weekly.csv` |
| **Mã nguồn (`scripts/`)** | `crawl_noaa_cpc.py`, `inspect_data.py` | `noaa_bronze_to_silver.py`, `verify_silver_to_gold.py`, `test_silver_pipeline.py` | `noaa_silver_to_gold.py` |
| **Phạm vi & Quy mô** | `AO/NAO/PNA`: `01/01/2020–28/06/2022` (910 dòng/chuỗi)<br>`ENSO`: `23/10/2019–29/06/2022` (141 tuần)<br>**Tổng 4 nguồn: `3 × 910 + 141 = 2.871` dòng** | `climate_daily`: **910 dòng, 4 cột** (`01/01/2020–28/06/2022`)<br>`enso_weekly`: **141 dòng, 3 cột** (`23/10/2019–29/06/2022`) | **130 tuần × 8 cột** (`07/01/2020–28/06/2022`, **910 giá trị số**), khớp 100% lịch USDM |
| **Đơn vị & Mốc khí hậu** | `AO/NAO/PNA`: không đơn vị (chuỗi CDAS)<br>`ENSO`: °C (mốc 1991–2020 chỉ áp dụng cho SSTA) | Giữ nguyên đơn vị nguồn, không chuẩn hóa lại z-score | `ao/nao/pna`: không đơn vị (2 chữ số)<br>`enso`: °C (2 chữ số); `enso14/28/84`: °C (3 chữ số) |
| **Kiểm tra chất lượng** | Xác thực SHA-256 nguồn & tệp lưu, chuẩn hóa byte xuống dòng `LF` | Chặn ngày khuyết, lệch biên đầu/cuối/số dòng kỳ vọng, trùng ngày, `NaN`/`inf`, sentinel (`\|x\| ≥ 99`), tách đúng âm dính nhau (`25.7-0.9`) | Cố định 130 dòng × 8 cột, 0 null, 0 trùng lặp, đối sánh Silver → Gold đạt 100% (`910/910` ô) |
| **Mục đích sử dụng** | Lưu trữ bất biến theo phân vùng `ingest_date=YYYY-MM-DD` | Single Source of Truth đã chuẩn hóa, bảo toàn phần đệm ENSO | Feature khí hậu cho mô hình phân tích & dự báo hạn hán |

---

## 3. Hướng dẫn vận hành nhanh (Quickstart)

Tất cả các script đều **tự động nhận diện thư mục gốc của repository** (`repo_root`), có thể chạy trực tiếp từ thư mục gốc `NOAA_KienNT`:

```bash
cd NOAA_KienNT

# Cài đặt thư viện (nếu chưa có)
python3 -m pip install -r requirements.txt

# --- 1. TẦNG BRONZE: Kiểm tra toàn vẹn SHA-256, LF & số bản ghi (2.871 dòng) ---
python3 bronze/scripts/inspect_data.py
# (Tùy chọn) Thu thập snapshot mới tự suy phạm vi từ gold/data/usdm_week_dates.csv:
# python3 bronze/scripts/crawl_noaa_cpc.py

# --- 2. TẦNG SILVER: Chạy Unit Tests và pipeline Bronze -> Silver ---
python3 silver/scripts/test_silver_pipeline.py -v
python3 silver/scripts/noaa_bronze_to_silver.py --snapshot-dir bronze/data/ingest_date=2026-10-17 --overwrite

# --- 3. TẦNG GOLD: Tổng hợp chuỗi tuần khớp lịch USDM ---
python3 gold/scripts/noaa_silver_to_gold.py --overwrite

# --- 4. KIỂM CHỨNG: Đối sánh 100% Silver -> Gold (và lịch tuần USDM) ---
python3 silver/scripts/verify_silver_to_gold.py --weeks 20200107 20210601 20220628
# Nếu có repo USDM cạnh bên, kiểm chứng chéo trực tiếp với usdmfinal.csv:
# python3 silver/scripts/verify_silver_to_gold.py --usdm-csv ../USDM_PQA_draftrepo/gold/data/usdmfinal.csv
```

---

## 4. Quy ước ghép nối với dữ liệu USDM / NLDAS Gold

Bảng `gold/data/climate_weekly.parquet` lưu **1 dòng cho mỗi tuần** (không lặp lại theo **3.258 ô lưới** CONUS để tránh phình dung lượng và không làm tăng số quan sát khí hậu độc lập). Khi tích hợp vào bảng nền 3.258 ô × 130 tuần (`423.540` dòng ở USDM Gold, hoặc 129 tuần = `420.282` dòng ở Data Warehouse), thực hiện `left join` nhiều–một theo khóa tuần:

```python
import pandas as pd

usdm = pd.read_csv("usdmfinal.csv", dtype={"time": str})
usdm["week_date"] = pd.to_datetime(usdm["time"], format="%Y%m%d")
noaa = pd.read_parquet("gold/data/climate_weekly.parquet")

merged = usdm.merge(noaa, on="week_date", how="left", validate="many_to_one")
```
