# Data Warehouse hỗ trợ tìm giảng viên hướng dẫn NCKH

Hệ thống Data Warehouse tích hợp dữ liệu học thuật của giảng viên Đại học Đà Nẵng, giúp sinh viên tìm giảng viên hướng dẫn phù hợp với đề tài nghiên cứu khoa học.

<img width="3946" height="1866" alt="architecture" src="https://github.com/user-attachments/assets/2ab26d7f-ae75-4368-b99f-06b391142f62" />


## Dữ liệu
- Nguồn: trang thông tin khoa học cá nhân - Đại học Đà Nẵng
- 8 bảng chính (thông tin chung, bài báo, đề tài, sách, môn giảng dạy, hướng dẫn sau đại học, giải thưởng, khen thưởng), liên kết bằng `id_giangvien`

## Kiến trúc
1. **Crawl**: n8n tự động thu thập dữ liệu theo lịch hàng tuần, lưu JSON vào MinIO
2. **Bronze**: nạp toàn bộ dữ liệu thô (full load) vào SQL Server
3. **Silver**: Python (Pandas, Regex) làm sạch và chuẩn hóa dữ liệu
4. **Gold**: SSIS chuyển dữ liệu sang mô hình Star Schema (ERD)
5. **Điều phối**: Apache Airflow giám sát và chạy tự động, triển khai bằng Docker

## Khai phá dữ liệu
- K-Means: phân cụm theo thành tích
- Random Forest, KNN, Linear Regression: dự đoán khả năng NCKH

## Dashboard (Tableau)
Tổng quan giảng viên, thành tích (bài báo, sách, giải thưởng) và top giảng viên nổi bật.

<img width="592" height="337" alt="Screenshot 2026-12-18 155722" src="https://github.com/user-attachments/assets/6ee2d891-6175-4ec5-9acc-6898c2712cfd" />


[Xem dashboard trên Tableau Public](https://public.tableau.com/app/profile/huy.pham3264/viz/Kinn_DW_17772871676080/Thnhtch)

## Demo video
[Xem video demo dashboard](DÁN_LINK_VIDEO_TẠI_ĐÂY)
