# Lab Pub/Sub: thông báo đăng ký môn (RabbitMQ - AMQP 1.0)

Bài tập cuối slide *Bonus: Publisher-Subscriber Design pattern* (môn học Kiến trúc phần mềm, UET).

| File                      | Vai trò                                                                                               | Queue riêng      |
|:--------------------------|:------------------------------------------------------------------------------------------------------|:-----------------|
| `CourseRegistration.java` | **Đăng ký** (publisher): gửi thông báo khi SV đăng ký môn, hoặc chọn menu `2` để gửi lại thông báo cũ | –                |
| `Email.java`              | **Email**: in thông báo xác nhận gửi email cho SV                                                     | `queue.email`    |
| `Tuition.java`            | **Học phí**: cộng `credits × 500.000đ` cho từng SV, in tổng tiền                                      | `queue.tuition`  |
| `Schedule.java`           | **Thời khóa biểu**: thêm môn vào danh sách của SV, in danh sách môn                                   | `queue.schedule` |
| `CourseStats.java`        | **Thống kê sĩ số** (câu 4): thêm vào mà không sửa `CourseRegistration.java`                           | `queue.stats`    |
| `Helper.java`             | Phân tích cú pháp JSON (`CourseEvent` record) dùng chung cho các consumer                             | –                |

Mỗi thông báo gồm: `eventId` (UUID, mã riêng của thông báo), `studentId`, `courseCode`, `credits`.

```text
CourseRegistration ──► exchange "course.registered" (fanout) ──┬─► queue.email    ──► Email
                                                               ├─► queue.tuition  ──► Tuition
                                                               ├─► queue.schedule ──► Schedule
                                                               └─► queue.stats    ──► CourseStats
```

## Cách chạy

```bash
# 1. Khởi chạy RabbitMQ 4 (hỗ trợ sẵn AMQP 1.0), Web UI: http://localhost:15672 (guest/guest)
docker run --rm -d --name rabbitmq -p 5672:5672 -p 15672:15672 rabbitmq:4-management

# 2. Chạy từng consumer trên các terminal riêng biệt
./mvnw compile exec:java -Dexec.mainClass="Email"
./mvnw compile exec:java -Dexec.mainClass="Tuition"
./mvnw compile exec:java -Dexec.mainClass="Schedule"

# 3. Chạy chương trình Đăng ký (nhập dữ liệu hoặc gửi lại thông báo cũ qua menu CLI)
./mvnw compile exec:java -Dexec.mainClass="CourseRegistration"
```

## Trả lời câu hỏi

### 1. Đăng ký 1 môn: Email, Học phí, Thời khóa biểu có đều nhận được thông báo không?

**Có, cả ba đều nhận**. CourseRegistration chỉ publish một lần vào exchange fanout `course.registered`. Exchange sao chép message vào tất cả các queue đang bind với nó (`queue.email`, `queue.tuition`, `queue.schedule`), nên mỗi subscriber đều nhận
được một bản sao độc lập.

![Question 1](images/question01.png)

### 2. Nếu cả 3 chương trình cùng đọc một hàng đợi thì chuyện gì xảy ra? Vì sao?
Mỗi thông báo chỉ đến tay một chương trình (theo round-robin). Ví dụ khi gửi 3 thông báo liên tiếp: Email nhận tin 1, Tuition nhận tin 2, Schedule nhận tin 3. Kết quả là dữ liệu bị thiếu hụt ở cả 3 dịch vụ (SV không nhận được email, không bị tính học phí, hoặc thiếu môn trong thời khóa biểu).

**Lý do**: Exchange chỉ chép bản sao vào từng queue, còn bên trong một queue thì RabbitMQ áp dụng cơ chế Competing Consumers (chia đều tuần tự - Round-Robin). Mỗi message chỉ được giao cho một consumer duy nhất đang lắng nghe queue đó.

![Question 2](images/question02.png)

## 3. Tắt Học phí, đăng ký 5 môn rồi bật lại: Học phí có nhận đủ 5 không? Nếu mất thì sửa thế nào?
Học phí nhận đủ 5 tin (tổng 15 tín = 9.000.000) vì RabbitMQ (AMQP 1.0) mặc định bật `durable=true`. Queue không biến mất khi consumer bị tắt. Message được lưu bền vững (`durable`) và áp dụng cơ chế manual ack (`context.accept()`) đảm bảo mesage không bị mất ngay cả khi broker restart. Chỉ xoá message khỏi queue sau khi nhận `ack`. Nếu `TuitionFee` đang tính giữa chừng bị crash mà message chưa `ack` thì sẽ được gửi lại.

![Question 3](images/question03.png)

## 4. Muốn thêm chương trình Thống kê sĩ số từng môn, có phải sửa chương trình Đăng ký không?
**Không**. Chỉ cần viết thêm `CourseStats.java` tự khai báo queue `stats` và bind vào exchange `course.registered`. Mã nguồn của CourseRegistration.java giữ nguyên không cần sửa đổi hay biên dịch lại, vì publisher chỉ giao tiếp với exchange mà không biết subscriber nào. Thêm hay bớt subscriber đều không ảnh hưởng publisher. Nhưng lúc này là thêm mới queue nên subcriber này sẽ không thể nhận được tin trước đó.

![Question 4](images/question04.png)

## 5. Một thông báo bị gửi 2 lần: học phí có bị cộng 2 lần không? Sửa thế nào?

**Chưa xử lý chống trùng**: Có, học phí bị cộng 2 lần. ví dụ môn `int3311` của sinh viên `sv005` bị cộng 2 lần.

![Question 5](images/question05a.png)

**Cách sửa**: Mỗi thông báo đều mang một mã định danh duy nhất (`eventId`) làm `idenpotent key`. Trong `TuitionFee` lưu các tập `eventId` đã xử lý (lưu trước khi `ack`). Mỗi lần gặp `eventId` đã tồn tại thì bỏ qua. Có thể dung file để lưu bền vững hoặc Set tạm thời nhưng sẽ bị mất khi restart.

![Question 5](images/question05b.png)
