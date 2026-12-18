# Data Warehouse & Data Visualization Về Thông Tin Khoa Học Giảng viên Đại học Đà Nẵng

<img width="3946" height="1866" alt="architecture" src="https://github.com/user-attachments/assets/2ab26d7f-ae75-4368-b99f-06b391142f62" />


## Dữ liệu
[Nguồn: trang thông tin khoa học cá nhân - Đại học Đà Nẵng](https://scv.udn.vn/dhdn)


## Kiến trúc
1. **Crawl**: n8n tự động thu thập dữ liệu theo lịch hàng tuần
2. **Bronze**: nạp toàn bộ dữ liệu thô (full load) ở dạng file json lưu vào MinIO
3. **Silver**: Python làm sạch và chuẩn hóa dữ liệu
4. **Gold**: SSIS chuyển dữ liệu sang mô hình Star Schema
5. **Điều phối**: Apache Airflow giám sát và chạy tự động, triển khai bằng Docker

## Khai phá dữ liệu với Orange Data Mining
- K-Means
- Random Forest, KNN, Linear Regression

## Dashboard (Tableau)
<img width="603" height="341" alt="Screenshot 2026-12-19 010822" src="https://github.com/user-attachments/assets/7a9a97c2-e9e5-4d92-b409-94806df1c528" />

<img width="592" height="337" alt="Screenshot 2026-12-18 155722" src="https://github.com/user-attachments/assets/6ee2d891-6175-4ec5-9acc-6898c2712cfd" />


[Xem dashboard trên Tableau Public(mở bằng google để không lỗi)](https://public.tableau.com/app/profile/huy.pham3264/viz/Kinn_DW_17772871676080/Thnhtch)

## Demo video
[Xem video demo dashboard](https://youtu.be/2bWS9CPabTY))
