# Bài tập: Thông báo đăng ký môn học với RabbitMQ

### 1. Đăng ký 1 môn: Email, Học phí, Thời khóa biểu có đều nhận được thông báo không?

**Có**, cả 3 chương trình đều nhận được thông báo. Vì chương trình Đăng ký gửi thông báo lên một **fanout exchange** (`course_registration`), còn Email, Học phí và Thời khóa biểu mỗi chương trình tạo một **queue riêng** (`email_queue`, `tuition_queue`, `schedule_queue`) và **bind** vào exchange đó. Khi có message đến (`MSG-EA482D` — `SV001`, `IT101`, `3` tín chỉ), fanout exchange tự động sao chép và phát tới tất cả các queue đã liên kết theo mô hình **Publish/Subscribe**.

![](screenshots/cau1.png)

### 2. Nếu cả 3 chương trình cùng đọc một hàng đợi thì chuyện gì xảy ra? Vì sao?

Mỗi thông báo chỉ được giao cho **duy nhất 1** chương trình xử lý (chia lượt luân phiên theo cơ chế **round-robin**), hai chương trình còn lại sẽ không nhận được thông báo đó. Nguyên nhân là khi nhiều consumer cùng lắng nghe trên **một queue duy nhất** (`shared_queue`), RabbitMQ hoạt động theo mô hình **Competing Consumers** (Work Queue) để chia tải: sau khi một consumer nhận và gửi `ack`, message sẽ bị xóa khỏi queue. Trong thử nghiệm gửi 5 môn (`IT101`–`IT105`), Email chỉ nhận 2 môn (`IT101`, `IT104`), Học phí nhận 2 môn (`IT102`, `IT105`), còn Thời khóa biểu chỉ nhận 1 môn (`IT103`).

![](screenshots/cau2.png)

### 3. Tắt Học phí, đăng ký 5 môn rồi bật lại: Học phí có nhận đủ 5 không? Nếu mất thì sửa thế nào?

- **Trường hợp bị mất (`0/5`):** Nếu dùng queue tạm không đặt tên (`exclusive=True`, `durable=False`), khi tắt chương trình Học phí thì queue tạm (`amq.gen-Ty24Awzv0H768pnnm5np0A`) bị xóa ngay lập tức. 5 thông báo gửi trong lúc tắt không có queue nào lưu giữ nên bị mất; khi bật lại sẽ tạo một queue tạm mới hoàn toàn (`amq.gen-A8Pya7rvsCDXrRZG-abcmg`) và không nhận được môn nào.

![](screenshots/cau3a.png)

- **Cách sửa & kết quả (`5/5`):** Đặt tên cố định cho queue (`tuition_queue`), bật **`durable=True`** cho cả exchange và queue, gửi message với thuộc tính **`persistent` (`delivery_mode=2`)** để RabbitMQ lưu xuống đĩa (tránh mất cả khi restart RabbitMQ), và dùng **manual ack (`auto_ack=False`)** để message chỉ bị xóa sau khi xử lý xong. Khi áp dụng cấu hình này, bật lại Học phí sẽ nhận **đủ cả 5/5 môn** (`IT101`–`IT105`) và cộng đúng tổng **`7.500.000 VNĐ`** (15 tín chỉ).

![](screenshots/cau3b.png)

### 4. Muốn thêm chương trình Thống kê sĩ số từng môn, có phải sửa chương trình Đăng ký không?

**Không** cần sửa chương trình Đăng ký. Vì `register.py` chỉ gửi thông báo tới `fanout exchange` (`course_registration`) mà không cần biết có bao nhiêu consumer đang lắng nghe (giảm ghép nối — **loose coupling**). Chỉ cần viết thêm `stats_service.py`, khai báo một queue riêng (`stats_queue`) và bind vào cùng exchange `course_registration`. Khi gửi đăng ký `IT101` cho `SV001` (`MSG-249226`) và `SV002` (`MSG-8375B9`), 3 dịch vụ cũ vẫn hoạt động bình thường và `stats_service.py` tự động cập nhật `IT101: 1 SV` → `IT101: 2 SV`.

![](screenshots/cau4.png)

### 5. Một thông báo bị gửi 2 lần: học phí có bị cộng 2 lần không? Sửa thế nào?

- **Chưa xử lý chống trùng:** **Có**, học phí bị cộng **2 lần**, vì RabbitMQ đảm bảo giao hàng ít nhất một lần (*at-least-once delivery*) và coi mỗi lần publish là một message bình thường. Khi gửi lại `MSG-F8AC9D` (`SV001`, `IT101`, `3` tín chỉ), tổng học phí bị tăng từ `1.500.000 VNĐ` lên **`3.000.000 VNĐ`**.

![](screenshots/cau5a.png)

- **Cách sửa (Idempotency):** Tận dụng **mã riêng của thông báo (`message_id`)**. Ở dịch vụ Học phí (bật cờ `--dedup`), lưu lại danh sách các `message_id` đã xử lý vào `tuition_state.json` (hoặc database). Trước khi cộng tiền, kiểm tra xem `message_id` đã tồn tại chưa; nếu rồi thì **bỏ qua** (không cộng lại) và vẫn gửi `basic_ack` để xóa message khỏi hàng đợi. Khi gửi lại `MSG-BF4E11`, hệ thống in `[BỎ QUA] Mã TB MSG-BF4E11 đã được xử lý trước đó!` và giữ nguyên tổng **`1.500.000 VNĐ`**.

![](screenshots/cau5b.png)
