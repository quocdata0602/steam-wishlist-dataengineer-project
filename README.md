# 🎮 `steam-wishlist-dataengineer-project`

> **Steam Vietnam Sale & Wishlist Intelligence Lakehouse** — Quét giá các game trên Steam (`VNĐ ₫`), lưu lịch sử giá theo ngày, tra cứu 269.000+ Game/DLC, xem Giới thiệu + Cấu hình PC (cơ bản) và chỉ gửi Gmail khi game giảm giá nhiều (`≥ 70%`, chạm giá target, thấp hơn các giá trong lịch sử, hoặc Free 100%).

---

## 💡 Vì sao mình làm dự án này?
Giá game trên Steam lúc giảm nhiều lúc giảm ít, có khi mình mua với giá cao nhưng tuần sau nó lại còn giá thấp. Mình không chơi game nhiều, nhưng lâu lâu thấy game rẻ thì vẫn có mua trải nghiệm chơi. Có game có khi mình còn chưa chơi hết. Tại vì ý tưởng bất chợt và cũng rảnh nên mình làm hệ thống này để quăng cả đống game muốn chơi vào một Wishlist riêng — cứ để hệ thống tự chạy ngầm mỗi sáng, khi nào giá thật sự rẻ thì mới báo về Gmail, kèm sẵn lịch sử giá VNĐ :))

---

## 🤖 Minh bạch về quy trình làm dự án (Vibe Coding)
Đây là một **dự án Vibe Coding** được xây dựng theo kiểu kết hợp giữa mình và AI:
* **AI:** Đề xuất kiến trúc kỹ thuật (Medallion Lakehouse, Parquet + DuckDB, API batching, CI/CD) và hỗ trợ viết code, SQL, unit test & tài liệu.
* **Mình:** Trực tiếp đặt bài toán, kiểm soát hướng đi, chốt hạ phương án, tự cấu hình API/bảo mật, thử nghiệm thực tế và đưa ra yêu cầu sửa đổi/tối ưu qua từng phiên bản.

---

## 🏗️ Kiến Trúc & Điểm Nổi Bật
* **Medallion Data Lakehouse (0đ):**
  * **Bronze:** Raw JSON phân vùng `dt=YYYY-MM-DD` từ API chính chủ Steam (`IStoreService`, `ISteamChartsService`, `featuredcategories`, `appdetails?cc=vn`).
  * **Silver:** Snappy Parquet đã lọc sạch rác (loại trailer, video, demo, phần cứng), chuẩn hóa VNĐ (`/ 100`), bóc thẻ HTML cấu hình PC, kiểm định Data Quality (`~98.3%`).
  * **Gold:** DuckDB Star Schema (`dim_all_steam_games`, `dim_game_details`, `dim_wishlist`, `fact_daily_prices`, `fact_top10_steam`, `fact_steam_events`) + SQL Window Functions (`LAG`/`MIN`) tính đáy lịch sử & luật chống spam.
* **Tối ưu API thực tế:** Batching **40 AppID/req** lấy giá VNĐ (giảm 97% lượt gọi), Delta Sync `if_modified_since` (< 2 giây/ngày), và **Incremental + On-Demand Cache** cho Cấu hình PC.
* **1 Giao diện HTML ([docs/index.html](docs/index.html)):**
  * **Local Mode (`python -m src.server`):** Tra cứu SQL tức thì 269k+ game (`< 15ms`), thêm/sửa/xóa Wishlist đồng bộ giá VNĐ ngay (`< 1s`), tải Cấu hình PC On-Demand, nút đồng bộ GitHub 1 click.
  * **GitHub Actions + GitHub Pages (CI/CD):** Tự chạy `pytest` + quét giá mỗi 08:00 sáng hằng ngày + gửi Gmail chống spam + tự deploy Dashboard online 24/7.

---

## 📁 Cấu Trúc Dự Án
```text
steam-wishlist-dataengineer-project/
├── .github/workflows/daily_steam_lakehouse.yml  # CI/CD (pytest + Cron 08:00 VN + GitHub Pages)
├── data/wishlist.csv                            # Danh sách game theo dõi (target_price_vnd, min_discount_pct=70)
├── docs/index.html                              # 1 Giao diện HTML duy nhất (Local Mode & GitHub Pages)
├── sql/gold_marts.sql                           # SQL Analytical Views & Smart Alert Engine
├── src/                                         # extract, transform, warehouse, game_details, delivery, dashboard, server, pipeline
├── tests/test_lakehouse.py                      # Unit & End-to-End tests (pytest)
└── requirements.txt
```

---

## 🚀 Chạy Nhanh

### 1. Chạy Local (Chỉnh Wishlist, tra 269k+ game & xem Cấu hình PC)
```powershell
python -m venv .venv
.\.venv\Scripts\activate
pip install -r requirements.txt

pytest -v
python -m src.pipeline
python -m src.server
```
Mở trình duyệt tại **`http://127.0.0.1:8000`**.

### 2. Tự động hóa trên GitHub (08:00 sáng hằng ngày)
1. Đẩy repo lên GitHub với tên **`steam-wishlist-dataengineer-project`** (`.gitignore` đã chặn sẵn `.env`, `.duckdb`, `data/lake/`).
2. Vào **Settings → Pages → Source** chọn **`GitHub Actions`**.
3. Vào **Settings → Secrets and variables → Actions** thêm 4 biến: `STEAM_API_KEY`, `SMTP_USER`, `SMTP_PASSWORD` (Gmail App Password 16 ký tự), `EMAIL_RECIPIENT`.
4. Vào tab **Actions → Run workflow** (lần đầu chọn `full_catalog = true` để nạp kho 269k+ game vào `actions/cache`).
