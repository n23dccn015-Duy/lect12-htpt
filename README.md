# Chương 12 · Hệ thống tệp phân tán

**Khoa Công nghệ Thông tin 2**<br>
Học viện Công nghệ Bưu chính Viễn thông - Thành phố Hồ Chí Minh<br>
**Học phần** INT1405 Hệ thống Phân tán<br>
**Sinh viên** Nguyễn Ngọc Duy · **Mã SV** N23DCCN015<br>
**Email trường** n23dccn015@student.ptithcm.edu.vn

## Lab 12 · Mô phỏng NFS và HDFS

Tạo một server quản lý VFS và metadata cùng ba tiến trình client qua TCP. Tra cứu FileHandle, thực hiện cache Close-to-Open và kiểm tra mtime khi TTL hết hạn. Chia tệp thành chunk, lưu hai bản sao trên các DataNode, mô phỏng lỗi một nút và phục hồi đủ bản sao. Ghi lại các RPC.

[Mã nguồn](Lab12/code/) · [Nhật ký chạy](Lab12/console_trace.txt) · [Bài tập và lời giải](B%C3%A0i%20T%E1%BA%ADp.pdf) · [Báo cáo thiết kế](B%C3%A1o%20C%C3%A1o.pdf)

## Cài đặt và chạy

1. Cài Python 3.9 trở lên và kiểm tra bằng `python --version`. Chương trình dùng thư viện chuẩn của Python.
2. Mở PowerShell tại thư mục `lect12-htpt` và chạy `.\Lab12\run.bat`. Bạn cũng có thể nhấp đúp vào [run.bat](Lab12/run.bat) trong File Explorer.
3. Khi kịch bản kết thúc, nhấn phím bất kỳ để đóng cửa sổ.

### Giải thích lệnh chạy

`run.bat` gọi `code\main.py` để khởi động một server và ba tiến trình client qua TCP. Chương trình chạy phần NFS trước, sau đó chuyển sang HDFS. Mỗi lần chạy tạo một thư mục `Lab12/data_nodes/run_…` để lưu chunk.

### Chạy trực tiếp bằng Python

```powershell
python -X utf8 -u .\Lab12\code\main.py
```

Cờ `-X utf8` bật chế độ UTF-8 và `-u` hiển thị log ngay khi chương trình ghi ra.

## Tình huống demo

1. **NFS – mở và ghi tệp.** CLIENT_1 tra cứu `/docs/file.txt` bằng `LOOKUP`, nhận FileHandle và mở tệp. CLIENT_2 sửa nội dung trong cache rồi gửi `WRITE` khi đóng tệp.
2. **NFS – kiểm tra cache.** CLIENT_1 đọc lại trong TTL 0,60 giây và thấy bản cũ. Sau khi TTL hết hạn, `GETATTR` phát hiện mtime thay đổi, tiếp đó `READ` lấy bản mới. CLIENT_3 nhận nội dung mới ngay khi mở tệp.
3. **HDFS – phục hồi bản sao.** CLIENT_3 gọi `HDFS_PUT` để lưu tệp. CLIENT_2 yêu cầu dừng DataNode_2. So sánh hai lần `HDFS_STATUS` để kiểm tra vị trí bản sao trước và sau sự cố. Lệnh `HDFS_GET` đọc lại tệp để đối chiếu với dữ liệu gốc.

## Kết quả chạy

HDFS chia 146 byte thành 5 chunk, mỗi chunk tối đa 32 byte. Sau sự cố, hệ thống tạo lại 4 chunk 104, 105, 107, 108. Chunk 106 đã có đủ hai bản sao. Ghép 5 chunk trên từng nút DataNode_1 và DataNode_3 đều thu được nội dung khớp từng byte với dữ liệu ban đầu.

[Dữ liệu mẫu](mau/) gồm [tệp phục hồi](mau/demo.txt) và các chunk đã lưu. Bốn chunk trên DataNode_2 là dữ liệu còn trên đĩa của nút đã dừng.

## Ảnh chụp màn hình

![Cache NFS và kiểm tra mtime](screenshots/demo-1.png)

![Phục hồi chunk trên hai DataNode](screenshots/demo-2.png)
