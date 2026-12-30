# Chương 12 · Hệ thống tệp phân tán

**Khoa Công nghệ Thông tin 2**<br>
Học viện Công nghệ Bưu chính Viễn thông - Phân viện Thành phố Hồ Chí Minh<br>
**Học phần** INT1405 Hệ thống Phân tán<br>
**Sinh viên** Nguyễn Ngọc Duy · **Mã SV** N23DCCN015<br>
**Email trường** n23dccn015@student.ptithcm.edu.vn

## Lab 12 · Mô phỏng NFS và HDFS

Tạo một server quản lý VFS và metadata cùng ba tiến trình client qua TCP. Tra cứu FileHandle, thực hiện cache Close-to-Open và kiểm tra mtime khi TTL hết hạn. Chia tệp thành chunk, lưu hai bản sao trên các DataNode, mô phỏng lỗi một nút và phục hồi đủ bản sao. Ghi lại các RPC.

[Mã nguồn](Lab12/code/) · [Nhật ký chạy](Lab12/console_trace.txt) · [Bài tập và lời giải](B%C3%A0i%20T%E1%BA%ADp.docx) · [Báo cáo thiết kế](B%C3%A1o%20C%C3%A1o.docx)

<details>
<summary>Đề bài gốc và tiêu chí chấm · Nhóm 1, dòng 10 trong bảng giao bài</summary>

**Distributed File System (NFS/HDFS) Simulator**<br>
Python, Java, or Go (Sockets)

Socket-based VFS/Metadata Server and 3 Clients implementing NFS file handles, Close-to-Open TTL, and HDFS 2x chunks.

Server & client source code, RPC interaction console trace, design report.

- NFS File Handle & RPC VFS Lookup Implementation (30%): Opaque file handle generation and VFS path lookup table.
- Close-to-Open Caching & TTL Attribute Validation (30%): Client caching with mtime TTL expiration and cache invalidation.
- HDFS Chunk Slicing & Replication Recovery (25%): 2x chunk replication across simulated DataNodes and failure recovery.
- Code Quality, Documentation & Design Report (15%): Clean socket architecture, trace logs, and concise report.

</details>

Nội dung thực hành theo tài liệu Lecture 12, trang 44–45 của tệp PDF.

## Cài đặt và chạy

1. Cài Python 3.9 trở lên và kiểm tra bằng `python --version`. Chương trình dùng thư viện chuẩn của Python.
2. Mở PowerShell tại thư mục `lect12-htpt` và chạy `.\Lab12\run.bat`. Bạn cũng có thể nhấp đúp vào [run.bat](Lab12/run.bat) trong File Explorer.
3. Đọc kết quả trong cửa sổ lệnh. Khi kịch bản hoàn tất, nhấn phím bất kỳ để đóng cửa sổ.

Để chạy trực tiếp từ `lect12-htpt`, dùng lệnh sau.

```powershell
python -X utf8 -u .\Lab12\code\main.py
```

## Kết quả chạy

CLIENT_1 mở `/docs/file.txt`. CLIENT_2 thay đổi nội dung và ghi về server khi đóng tệp. CLIENT_1 đọc bản cũ trong 0,60 giây TTL. Khi TTL hết hạn, `GETATTR` phát hiện mtime thay đổi và `READ` lấy nội dung mới. CLIENT_3 nhận bản mới khi mở tệp.

HDFS chia 146 byte thành 5 chunk, mỗi chunk tối đa 32 byte. Khi DataNode_2 dừng, hệ thống tạo lại 4 chunk 104, 105, 107, 108. Chunk 106 đã có đủ hai bản sao. Ghép 5 chunk trên từng nút DataNode_1 và DataNode_3 đều thu được nội dung khớp từng byte với dữ liệu ban đầu.

[Dữ liệu mẫu](mau/) gồm [tệp phục hồi](mau/demo.txt) và các chunk đã lưu. Bốn chunk trên DataNode_2 là dữ liệu còn trên đĩa của nút đã dừng. Mỗi lần chạy tạo thư mục `Lab12/data_nodes/run_…` riêng.

## Ảnh chụp màn hình

![Cache NFS và kiểm tra mtime](screenshots/demo-1.png)

![Phục hồi chunk trên hai DataNode](screenshots/demo-2.png)
