# Gold Layer (Curated / ML-Ready Weekly Climate Mart)
## NOAA Teleconnections (2020 – 2022, USDM-Aligned)

Tầng dữ liệu tinh luyện (**Curated Mart**) tổng hợp các chỉ số viễn liên khí hậu theo đúng quy tắc của **Erhardt et al. (2024)** (`TeleconnectionsForDryad.R`), đồng bộ hoàn toàn với 130 tuần Thứ Ba của U.S. Drought Monitor (`07/01/2020 – 28/06/2022`), sẵn sàng ghép nhiều–một theo khóa tuần vào bảng ô lưới–tuần (`3.258` ô CONUS).

---

## 1. Cấu trúc thư mục

```text
gold/
├── data/
│   ├── climate_weekly.parquet              # Bảng tuần chuẩn hóa (130 dòng × 8 cột, Snappy)
│   ├── climate_weekly.csv                  # Bản xuất CSV phẳng tương đương (chuẩn xuống dòng LF)
│   ├── usdm_week_dates.csv                 # Lịch 130 ngày Thứ Ba tham chiếu từ USDM Gold
│   ├── validation.txt                      # Báo cáo kiểm định & thống kê mô tả
│   └── comparison_reports/
│       ├── weekly_lineage.csv              # Bảng truy vết 130 tuần (week_date <-> cửa sổ ngày & Thứ Tư ENSO)
│       └── verification_summary.json       # Kết quả đối sánh độc lập Silver -> Gold -> USDM
├── scripts/
│   ├── noaa_silver_to_gold.py              # Pipeline tổng hợp Silver -> Gold
│   ├── input_manifest.csv                  # Bảng kê tệp đầu vào & SHA-256
│   └── environment_info.txt                # Nhật ký phiên bản Python, pandas, numpy, pyarrow
└── README.md
```

---

## 2. Đặc tả dữ liệu & Quy tắc tổng hợp

- **Đầu vào Silver**: `climate_daily.parquet` (**910 ngày**, `2020-01-01..2022-06-28`) và `enso_weekly.parquet` (**141 tuần Thứ Tư**, `2019-10-23..2022-06-29`).
- **Kích thước bảng `climate_weekly`**: **130 dòng × 8 cột** (`2020-01-07` → `2022-06-28`, **910 giá trị số**), 100% là Thứ Ba, 0 null, 0 trùng lặp.
- **Khóa chính**: `week_date` (khớp 100% với cột `time` trong `usdmfinal.csv`).

| Cột | Kiểu dữ liệu | Đơn vị | Quy tắc tính toán (theo `TeleconnectionsForDryad.R`) | Làm tròn |
| :--- | :--- | :--- | :--- | :---: |
| `week_date` | `datetime64[ns]` | ISO date | Ngày Thứ Ba hiệu lực của kỳ USDM (`YYYY-MM-DD`) | — |
| `ao` | `float64` | Không đơn vị | Trung bình 7 ngày của AO kết thúc vào `week_date` (`[t-6, t]`) | 2 chữ số |
| `nao` | `float64` | Không đơn vị | Trung bình 7 ngày của NAO kết thúc vào `week_date` (`[t-6, t]`) | 2 chữ số |
| `pna` | `float64` | Không đơn vị | Trung bình 7 ngày của PNA kết thúc vào `week_date` (`[t-6, t]`) | 2 chữ số |
| `enso` | `float64` | °C | `nino34_ssta` (mốc 1991–2020) tại Thứ Tư kế tiếp (`t + 1 ngày`) | 2 chữ số |
| `enso14` | `float64` | °C | Trung bình trượt 2 tuần của `nino34_ssta` kết thúc tại `t + 1 ngày` | 3 chữ số |
| `enso28` | `float64` | °C | Trung bình trượt 4 tuần của `nino34_ssta` kết thúc tại `t + 1 ngày` | 3 chữ số |
| `enso84` | `float64` | °C | Trung bình trượt 12 tuần của `nino34_ssta` kết thúc tại `t + 1 ngày` | 3 chữ số |

### Lưu ý kiểm định, đối chiếu & giới hạn sử dụng
- **Làm tròn sau phép trung bình**: Chỉ làm tròn sau khi hoàn thành trung bình trượt từ chuỗi Silver gốc; không tính cửa sổ dài từ giá trị Gold đã làm tròn.
- **Điều kiện đầy đủ (`min_periods=window`)**: Mỗi cửa sổ phải đủ 100% quan sát (`7` ngày và `1/2/4/12` tuần); dừng lỗi ngay nếu khuyết dữ liệu (khác với `na.rm=TRUE` trong R gốc).
- **Bất biến giá trị sau thu hẹp đầu vào**: Thu hẹp Bronze/Silver từ cả năm 2019–2022 về đúng vùng cửa sổ tính toán giữ nguyên 100% giá trị Gold (`enso84`: `0,492` ngày `07/01/2020`; `-0,458` ngày `01/06/2021`; `-0,900` ngày `28/06/2022`; trung bình `enso = -0,5200`, `std = 0,5083`; trung bình `enso84 = -0,4667`, `std = 0,4984`).
- **Truy vết & tương đương định dạng**: `comparison_reports/weekly_lineage.csv` lưu rõ cửa sổ ngày, ngày Thứ Tư ENSO gốc và mốc đầu từng cửa sổ (`2019-10-23` cho `enso84` tuần đầu). `verify_silver_to_gold.py` kiểm chứng tương đương giá trị + thứ tự cột giữa Parquet và CSV (phân biệt với tính giống nhau từng byte).
- **Cảnh báo dự báo thời gian thực**: Cửa sổ NOAA tính cả ngày Thứ Ba (khác NLDAS kết thúc trước Thứ Ba) và ánh xạ ENSO Thứ Tư → Thứ Ba là quy ước hồi cứu; khi dùng cho dự báo thực tế cần kiểm tra thời điểm công bố để tránh rò rỉ dữ liệu tương lai.

---

## 3. Cách chạy tái tạo Gold Layer

```bash
# Chạy với lịch tuần usdm_week_dates.csv có sẵn trong repo
python3 gold/scripts/noaa_silver_to_gold.py --overwrite

# Hoặc đồng bộ trực tiếp lịch tuần từ file USDM Gold usdmfinal.csv
python3 gold/scripts/noaa_silver_to_gold.py --usdm-csv ../USDM_PQA_draftrepo/gold/data/usdmfinal.csv --overwrite
```
