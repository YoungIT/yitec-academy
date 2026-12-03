# Bài toán thương mại điện tử: Khai phá dữ liệu bán hàng và trực quan hóa chỉ số kinh doanh

Tài liệu được phát triển từ `De_xuat_BTL_Phat_hien_loi_HTTP_5xx.pdf`, chuyển trọng tâm từ giám sát lỗi kỹ thuật sang **phân tích dữ liệu bán hàng, khai phá hành vi mua sắm và xây dựng dashboard trực quan**. Kafka, Spark và HDFS được giữ lại làm nền tảng xử lý dữ liệu lớn.

## 1. Phát biểu bài toán

Một sàn thương mại điện tử phát sinh lượng lớn dữ liệu về lượt xem sản phẩm, thêm vào giỏ hàng, đơn hàng, thanh toán và chi tiết mặt hàng được mua. Nếu chỉ lưu log mà không tổng hợp, nhà quản lý khó trả lời nhanh các câu hỏi:

- Mặt hàng nào đang được mua nhiều nhất?
- Sản phẩm nào tạo ra nhiều doanh thu nhất?
- Doanh thu và số đơn thay đổi như thế nào theo giờ hoặc theo ngày?
- Nhóm hàng nào đóng góp nhiều nhất vào kết quả kinh doanh?
- Khách hàng rời bỏ hành trình mua sắm ở bước nào?
- Những sản phẩm nào thường được mua cùng nhau?

Bài toán đặt ra là xây dựng hệ thống thu thập, xử lý và khai phá dữ liệu thương mại điện tử để tạo ra một **dashboard trực quan, có bộ lọc và cập nhật gần thời gian thực**. Người dùng phải nhìn vào dashboard để nắm được tình hình kinh doanh và đi sâu vào từng sản phẩm, nhóm hàng hoặc khoảng thời gian.

Kết quả chính của đề tài không phải là một cảnh báo lỗi trên terminal mà là các bảng, biểu đồ và chỉ số có thể kiểm chứng như:

- Top 10 mặt hàng bán chạy theo số lượng.
- Top 10 mặt hàng theo doanh thu.
- Doanh thu, số đơn hàng, số sản phẩm đã bán và giá trị đơn hàng trung bình.
- Xu hướng doanh thu theo thời gian.
- Phễu chuyển đổi từ xem sản phẩm đến thanh toán.
- Các cặp hoặc nhóm sản phẩm thường được mua cùng nhau.

## 2. Mục tiêu và ý nghĩa kinh doanh

### 2.1. Mục tiêu

- Biến dữ liệu sự kiện và đơn hàng thô thành thông tin kinh doanh dễ quan sát.
- Xác định sản phẩm và nhóm hàng có đóng góp nổi bật theo số lượng hoặc doanh thu.
- Theo dõi biến động bán hàng trong các kịch bản bình thường và khuyến mãi.
- Nhận diện bước có tỷ lệ rời bỏ cao trong hành trình mua sắm.
- Khai phá quan hệ đồng mua để hỗ trợ gợi ý trưng bày, bán chéo hoặc tạo combo.
- So sánh kết quả streaming với Spark SQL trên cùng dữ liệu để kiểm chứng tính đúng đắn.

### 2.2. Giá trị kinh doanh

| Kết quả trực quan | Quyết định được hỗ trợ |
|---|---|
| Mặt hàng bán chạy | Theo dõi nhu cầu, ưu tiên bổ sung hàng và lựa chọn sản phẩm trưng bày |
| Sản phẩm có doanh thu cao | Nhận diện sản phẩm chủ lực, tránh chỉ đánh giá theo số lượng bán |
| Doanh thu theo giờ/ngày | Nhận biết cao điểm, đánh giá diễn biến trong chiến dịch mô phỏng |
| Cơ cấu doanh thu theo nhóm hàng | Xác định nhóm hàng đóng góp chính và nhóm cần phân tích thêm |
| Phễu chuyển đổi | Tìm bước có lượng rời bỏ lớn để ưu tiên kiểm tra trải nghiệm hoặc chính sách |
| Sản phẩm thường mua cùng nhau | Hỗ trợ ý tưởng bán chéo, combo hoặc bố trí sản phẩm liên quan |
| Chất lượng thanh toán | Nhận biết phương thức hoặc trạng thái thanh toán cần được điều tra |

Các kết quả này là thông tin hỗ trợ ra quyết định, không mặc nhiên chứng minh quan hệ nhân quả giữa một chiến dịch và doanh thu.

## 3. Phạm vi và đối tượng sử dụng

Hệ thống sử dụng dữ liệu mô phỏng của một sàn thương mại điện tử, gồm:

- Danh mục sản phẩm và nhóm hàng.
- Lượt xem sản phẩm.
- Lượt thêm sản phẩm vào giỏ.
- Đơn hàng và chi tiết mặt hàng trong đơn.
- Trạng thái thanh toán.

Người dùng chính của dashboard:

- **Quản lý kinh doanh:** theo dõi doanh thu, đơn hàng và sản phẩm chủ lực.
- **Nhân sự vận hành sàn:** quan sát nhóm hàng, tồn kho cần ưu tiên kiểm tra và diễn biến cao điểm.
- **Nhóm marketing:** tìm sản phẩm có nhu cầu cao và các nhóm sản phẩm đồng mua để xây dựng ý tưởng combo.
- **Nhóm dữ liệu/kỹ thuật:** kiểm tra chất lượng dữ liệu, độ trễ và hiệu năng đường ống xử lý.

Ngoài phạm vi:

- Thanh toán hoặc giao dịch tài chính thật.
- Dữ liệu định danh cá nhân của khách hàng.
- Khẳng định doanh thu tăng do một nguyên nhân cụ thể nếu chưa có thiết kế thí nghiệm phù hợp.
- Tự động đưa ra quyết định nhập hàng hoặc thay đổi giá.

## 4. Yêu cầu về dữ liệu

### 4.1. Dữ liệu sản phẩm

| Trường | Kiểu | Vai trò |
|---|---|---|
| `product_id` | Chuỗi | Định danh sản phẩm |
| `product_name` | Chuỗi | Tên hiển thị trên dashboard |
| `category` | Chuỗi | Nhóm hàng như điện tử, thời trang, gia dụng |
| `brand` | Chuỗi | Thương hiệu, nếu có |
| `list_price` | Số | Giá niêm yết |

### 4.2. Dữ liệu sự kiện

| Trường | Kiểu | Vai trò |
|---|---|---|
| `event_id` | Chuỗi | Định danh sự kiện và kiểm tra trùng |
| `run_id` | Chuỗi | Định danh lần chạy |
| `event_type` | Chuỗi | `view`, `add_to_cart`, `checkout`, `order`, `payment` |
| `event_time` | Timestamp UTC | Thời điểm phát sinh, dùng cho phân tích theo thời gian |
| `sent_at` | Timestamp UTC | Thời điểm gửi, dùng đo độ trễ |
| `session_id` | Chuỗi | Liên kết các bước trong một phiên mua sắm, không định danh cá nhân |
| `product_id` | Chuỗi, nullable | Sản phẩm liên quan đến sự kiện |
| `order_id` | Chuỗi, nullable | Đơn hàng liên quan đến sự kiện |
| `quantity` | Số nguyên, nullable | Số lượng sản phẩm |
| `unit_price` | Số, nullable | Giá bán tại thời điểm ghi nhận |
| `discount_amount` | Số, nullable | Giá trị giảm giá của dòng hàng |
| `payment_method` | Chuỗi, nullable | Phương thức thanh toán mô phỏng |
| `status` | Chuỗi | Trạng thái đơn, thanh toán hoặc sự kiện |

### 4.3. Quy ước tính chỉ số

- **Số lượng bán:** tổng `quantity` của các dòng hàng thuộc đơn hợp lệ.
- **Doanh thu gộp:** tổng `quantity × unit_price` của các dòng hàng thuộc đơn hợp lệ.
- **Doanh thu sau giảm giá:** doanh thu gộp trừ `discount_amount`.
- **Số đơn hàng:** số `order_id` khác nhau thuộc tập đơn hợp lệ.
- **Giá trị đơn hàng trung bình – AOV:** doanh thu sau giảm giá chia cho số đơn hợp lệ.
- Đơn hủy hoặc hoàn phải được loại khỏi doanh thu bán hàng, hoặc trình bày riêng nếu phân tích hủy/hoàn.
- Bản ghi trùng `event_id` chỉ được tính một lần trong phạm vi trạng thái hệ thống theo dõi được.
- Dashboard phải ghi rõ đang sử dụng doanh thu gộp, doanh thu sau giảm giá hay doanh thu đã thanh toán.

Tập đơn hợp lệ và trạng thái thanh toán thành công phải được định nghĩa thống nhất trong mã nguồn, dữ liệu kiểm thử và báo cáo.

### 4.4. Kịch bản dữ liệu mô phỏng

Bộ sinh dữ liệu phải hỗ trợ:

- Nhiều nhóm hàng, sản phẩm có mức độ phổ biến khác nhau.
- Sản phẩm bán chạy theo số lượng nhưng giá thấp và sản phẩm bán ít nhưng doanh thu cao.
- Một số cặp sản phẩm thường xuất hiện cùng nhau trong đơn.
- Giai đoạn bình thường và giai đoạn khuyến mãi có lưu lượng tăng.
- Đơn có nhiều mặt hàng.
- Đơn hủy, thanh toán thất bại, sự kiện đến muộn, bản ghi trùng và JSON sai định dạng.
- Tái tạo dữ liệu từ seed và cấu hình.

Mỗi lần chạy phải lưu seed, tốc độ sinh, số sản phẩm, số phiên, số đơn, số sự kiện và khoảng thời gian mô phỏng.

## 5. Yêu cầu trực quan hóa

Dashboard là sản phẩm trung tâm. Mỗi biểu đồ phải có tiêu đề, đơn vị, chú thích và khoảng thời gian đang hiển thị; có tooltip khi rê chuột và xử lý được trạng thái không có dữ liệu.

### V1. Thẻ chỉ số tổng quan

Hiển thị theo bộ lọc hiện tại:

- Doanh thu.
- Số đơn hàng hợp lệ.
- Số sản phẩm đã bán.
- Giá trị đơn hàng trung bình.
- Số phiên mua sắm hoặc số người mua mô phỏng nếu dữ liệu hỗ trợ.

Người dùng phải phân biệt được số liệu toàn kỳ và số liệu trong khoảng thời gian đã chọn.

### V2. Mặt hàng được mua nhiều

- Biểu đồ cột ngang Top 10 sản phẩm theo số lượng bán.
- Cho phép chuyển sang xếp hạng theo doanh thu.
- Hiển thị tên sản phẩm, nhóm hàng, số lượng và doanh thu.
- Lọc theo khoảng thời gian và nhóm hàng.
- Khi số lượng bằng nhau, áp dụng quy tắc xếp hạng xác định và ghi rõ trong tài liệu.

Đây là màn hình trọng tâm của demo: người xem phải nhận biết ngay **mặt hàng nào bán nhiều nhất và mặt hàng nào tạo ra nhiều doanh thu nhất**.

### V3. Xu hướng bán hàng

- Biểu đồ đường thể hiện doanh thu và số đơn theo giờ hoặc theo ngày.
- Có thể chuyển giữa doanh thu gộp và doanh thu sau giảm giá.
- Cho phép chọn khoảng thời gian.
- Với dữ liệu streaming, biểu đồ cập nhật theo cửa sổ và ghi rõ thời điểm cập nhật gần nhất.

### V4. Đóng góp theo nhóm hàng

- Biểu đồ cột hoặc treemap thể hiện doanh thu theo `category`.
- Hiển thị số lượng bán và tỷ trọng doanh thu.
- Chọn một nhóm hàng để lọc các biểu đồ liên quan.

### V5. Phễu hành trình mua sắm

Trực quan hóa số phiên hoặc số định danh phù hợp đi qua các bước:

```text
Xem sản phẩm → Thêm vào giỏ → Bắt đầu thanh toán → Đặt hàng/Thanh toán thành công
```

Yêu cầu:

- Hiển thị số lượng và tỷ lệ chuyển đổi giữa hai bước liên tiếp.
- Chỉ rõ bước có tỷ lệ rời bỏ lớn nhất.
- Không trộn lẫn số sự kiện với số phiên hoặc số đơn.
- Có chú thích cách tính để tránh diễn giải sai phễu.

### V6. Phân tích thanh toán

- Số giao dịch theo trạng thái.
- Tỷ lệ thanh toán thành công và thất bại.
- Phân bố theo phương thức thanh toán.
- Bộ lọc theo thời gian và nhóm hàng nếu liên kết dữ liệu cho phép.

Thanh toán thất bại là một trạng thái nghiệp vụ; không đồng nhất với lỗi HTTP 5xx.

### V7. Sản phẩm thường được mua cùng nhau

- Khai phá luật kết hợp trên các đơn có từ hai sản phẩm trở lên.
- Hiển thị bảng gồm sản phẩm A, sản phẩm B, support, confidence và lift.
- Cho phép đặt ngưỡng tối thiểu và số luật hiển thị.
- Có câu diễn giải mẫu: “Trong dữ liệu đã chọn, các đơn chứa A có tỷ lệ xuất hiện B là …%".
- Không trình bày luật kết hợp như một quan hệ nhân quả.

### V8. Bộ lọc và khả năng tương tác

Dashboard phải có:

- Bộ lọc khoảng thời gian.
- Bộ lọc nhóm hàng và sản phẩm.
- Bộ lọc trạng thái đơn/thanh toán khi phù hợp.
- Nút quay về toàn bộ dữ liệu.
- Các biểu đồ chính phản ánh cùng một bộ lọc.
- Bảng dữ liệu chi tiết để đối chiếu các sản phẩm đứng sau biểu đồ.

## 6. Yêu cầu chức năng

### F1. Sinh dữ liệu thương mại điện tử

- Sinh sản phẩm, phiên mua sắm, đơn hàng, chi tiết đơn và thanh toán theo cấu hình.
- Cho phép thay đổi số sản phẩm, số đơn, tỷ lệ chuyển đổi, giá, số lượng và cường độ đồng mua.
- Tái tạo được dữ liệu từ seed.
- Lưu cấu hình và số bản ghi thực tế của từng lần chạy.

### F2. Thu thập dữ liệu qua Kafka

- Gửi sự kiện vào Kafka theo tốc độ cấu hình.
- Ghi số bản ghi gửi thành công và tốc độ thực tế.
- Có khả năng phát lại cùng dữ liệu để kiểm thử và demo.

### F3. Kiểm tra, chuẩn hóa và lưu dữ liệu

- Spark đọc dữ liệu, kiểm tra schema và các trường bắt buộc.
- Chuẩn hóa thời gian, mã sản phẩm, trạng thái và kiểu số.
- Tách bản ghi sai định dạng để thống kê.
- Xử lý bản ghi trùng và sự kiện đến muộn theo quy tắc đã công bố.
- Lưu dữ liệu hợp lệ dạng Parquet trên HDFS, phân vùng theo `event_date`.

### F4. Tổng hợp chỉ số bán hàng

Tính được các chỉ số phục vụ V1–V6:

- Doanh thu gộp và doanh thu sau giảm giá.
- Số đơn, số lượng bán và AOV.
- Top sản phẩm theo số lượng và doanh thu.
- Doanh thu theo thời gian và nhóm hàng.
- Số lượng, tỷ lệ chuyển đổi và tỷ lệ rời bỏ giữa các bước.
- Thống kê trạng thái thanh toán.

Phải kiểm tra bằng một tập dữ liệu nhỏ có kết quả tính tay trước.

### F5. Dashboard trực quan

- Hiện thực các yêu cầu V1–V8 theo mức ưu tiên đã thống nhất.
- Dữ liệu batch và streaming phải sử dụng cùng định nghĩa chỉ số.
- Có bảng chi tiết để truy vết từ biểu đồ về sản phẩm hoặc nhóm hàng.
- Hiển thị thời điểm cập nhật và thông báo khi dữ liệu chưa sẵn sàng.

### F6. Khai phá luật kết hợp

- Dùng Spark MLlib FP-Growth hoặc phương pháp tương đương.
- Đầu vào là các giỏ hàng/đơn hàng đã loại trùng sản phẩm trong cùng đơn khi tính luật.
- Cho phép cấu hình `minSupport`, `minConfidence` và số luật đầu ra.
- Lưu kết quả để dashboard hiển thị mà không phải khai phá lại sau mỗi thao tác lọc nhỏ.
- Kiểm tra kết quả trên tập đơn nhỏ có luật biết trước.

### F7. Truy vấn lịch sử bằng Spark SQL

Thực hiện được tối thiểu:

- Top sản phẩm theo số lượng và doanh thu trong một khoảng ngày.
- Doanh thu theo ngày và nhóm hàng.
- Số đơn, số lượng bán và AOV.
- Chi tiết các đơn tạo nên một sản phẩm bán chạy.
- Đối chiếu kết quả streaming với batch trên cùng tập sự kiện đủ điều kiện.

### F8. Xuất kết quả

- Xuất bảng tổng hợp dạng CSV hoặc JSON.
- Xuất kết quả luật kết hợp.
- Lưu cấu hình, số đo, thông tin môi trường và kết quả benchmark.
- Có ảnh chụp dashboard hoặc bản ghi demo từ lần chạy thực tế.

## 7. Kiến trúc đề xuất

```text
Bộ sinh dữ liệu sản phẩm, phiên, đơn hàng và thanh toán
                         ↓
                       Kafka
                         ↓
             Spark Structured Streaming
             ├── Kiểm tra, chuẩn hóa, loại trùng
             ├── Tổng hợp chỉ số theo cửa sổ
             └── Ghi dữ liệu/kết quả phục vụ dashboard
                         ↓
                  Parquet trên HDFS
                         ↓
          Spark SQL batch + FP-Growth + Dashboard
```

Yêu cầu kiến trúc:

- Nhánh streaming phục vụ số liệu cập nhật nhanh.
- Nhánh batch phục vụ truy vấn lịch sử, đối chiếu và khai phá luật kết hợp.
- Checkpoint và dữ liệu từng lần chạy có đường dẫn riêng.
- Dashboard có thể dùng Streamlit/Plotly hoặc công nghệ tương đương đã được nhóm thống nhất.
- Nếu dashboard đọc kết quả trung gian thay vì truy vấn trực tiếp HDFS, phải ghi rõ cách đồng bộ và độ trễ.

Công nghệ nền tảng dự kiến:

- PySpark DataFrame, Spark SQL và Spark MLlib.
- Spark 3.5.6, connector Kafka tương thích.
- Kafka và HDFS.
- Java 17, Python 3.11.
- Môi trường ưu tiên là máy hoặc VM Linux; phiên bản thực tế phải được khóa sau thử tích hợp.

## 8. Yêu cầu phi chức năng

### N1. Độ trễ và khả năng cập nhật

- Mục tiêu tải ban đầu: 200 sự kiện/giây trong 5 phút.
- Dashboard có mục tiêu làm mới 5–10 giây ở cấu hình demo.
- Đo độ trễ từ `sent_at` đến khi kết quả đầu ra sẵn sàng, báo cáo p50 và p95.
- Ghi rõ đây là mục tiêu thiết kế và báo cáo kết quả đạt hoặc chưa đạt.

### N2. Khôi phục và tính nhất quán

- Khởi động lại truy vấn với cùng checkpoint.
- Kiểm tra offset tiếp tục, bản ghi trùng và kết quả tổng hợp sau phục hồi.
- Việc phát lại không được làm nhân đôi doanh thu hoặc số đơn.
- Đối chiếu kết quả với batch trên cùng tập dữ liệu và cùng quy tắc thời gian.

### N3. Tái lập

- Khóa phiên bản, lưu seed, cấu hình, ngưỡng và lệnh chạy.
- Một thành viên khác có thể chạy lại từ README.
- Cùng seed và cấu hình phải tái tạo được cùng dữ liệu đầu vào.

### N4. Hiệu năng và khả năng mở rộng

- Thử streaming ở 200, 500 và 1.000 sự kiện/giây.
- Thử batch với 0,5 triệu, 1 triệu và 2 triệu sự kiện.
- So sánh ít nhất ba cấu hình tài nguyên hoặc partition.
- Ghi tốc độ xử lý, lag, thời gian micro-batch, CPU, RAM, shuffle, spill và dung lượng Parquet.
- Theo dõi số tệp nhỏ và thử gộp tệp nếu cần.

### N5. Khả dụng và dễ hiểu

- Các chỉ số chính phải đọc được mà không cần hiểu Kafka hoặc Spark.
- Không phụ thuộc duy nhất vào màu sắc để phân biệt trạng thái.
- Số tiền, số lượng và phần trăm phải có định dạng nhất quán.
- Có chú thích cho doanh thu, đơn hợp lệ, tỷ lệ chuyển đổi và các ngưỡng luật kết hợp.

## 9. Kiểm thử và nghiệm thu

### E1. Kiểm tra tính đúng của chỉ số

Dùng tập dữ liệu nhỏ có kết quả tính tay. Ví dụ:

| Đơn | Nội dung | Trạng thái |
|---|---|---|
| O1 | A: 2 × 100.000; B: 1 × 50.000 | Hợp lệ |
| O2 | A: 1 × 100.000; C: 1 × 200.000 | Hợp lệ |
| O3 | C: 10 × 200.000 | Đã hủy, loại khỏi doanh thu |

Kết quả bắt buộc:

- Sản phẩm A bán 3 đơn vị, doanh thu 300.000.
- Sản phẩm C bán 1 đơn vị, doanh thu 200.000.
- Sản phẩm B bán 1 đơn vị, doanh thu 50.000.
- Tổng doanh thu hợp lệ: 550.000.
- Số đơn hợp lệ: 2.
- AOV: 275.000.
- A đứng đầu theo số lượng; C đứng đầu theo doanh thu.

Đơn vị tiền tệ có thể thay đổi nhưng cách tính phải giữ nguyên.

### E2. Kiểm tra dashboard

- Năm câu hỏi nghiệp vụ ở mục 1 phải trả lời được từ dashboard.
- Bộ lọc thời gian và nhóm hàng làm thay đổi đúng các biểu đồ liên quan.
- Top sản phẩm khớp với truy vấn Spark SQL trên cùng dữ liệu.
- Tooltip, chú thích, đơn vị và trạng thái không có dữ liệu hiển thị đúng.
- Dữ liệu streaming sau cập nhật không làm thay đổi sai các kỳ đã chốt.

### E3. Kiểm tra luật kết hợp

- Dùng tập đơn nhỏ có kết quả biết trước để kiểm tra support, confidence và lift.
- Các ngưỡng phải lọc đúng số luật.
- Đơn có một sản phẩm không được đưa vào phép khai phá.
- Kết quả hiển thị trên dashboard phải khớp với tệp kết quả đã lưu.

### E4. Kiểm thử tải streaming

Thử 200, 500 và 1.000 sự kiện/giây, giữ schema, phân bố dữ liệu, partition và tài nguyên trong từng phép so sánh. Đo tốc độ gửi/xử lý, lag, độ trễ, thời gian micro-batch, CPU và RAM.

### E5. Kiểm thử batch và tài nguyên

- Thử 0,5 triệu, 1 triệu và 2 triệu sự kiện.
- So sánh ít nhất ba cấu hình tài nguyên hoặc partition.
- Đo thời gian chạy, records/giây, speedup, efficiency, shuffle và spill.
- Mỗi cấu hình đo ít nhất ba lần sau bước làm nóng; báo cáo trung vị và khoảng dao động.

## 10. Kịch bản demo

Demo 3–5 phút tập trung vào những gì người xem nhìn thấy:

1. Mở dashboard với dữ liệu bán hàng mô phỏng và giới thiệu các chỉ số tổng quan.
2. Chỉ vào biểu đồ **Top mặt hàng được mua nhiều**, phân biệt sản phẩm dẫn đầu theo số lượng và theo doanh thu.
3. Lọc theo một nhóm hàng; các biểu đồ liên quan thay đổi đồng bộ.
4. Chạy kịch bản khuyến mãi, quan sát doanh thu, số đơn và thứ hạng sản phẩm cập nhật.
5. Mở phễu mua sắm và chỉ ra bước có tỷ lệ rời bỏ lớn nhất.
6. Mở bảng sản phẩm đồng mua và diễn giải một luật có lift lớn hơn 1.
7. Đối chiếu một kết quả trên dashboard với Spark SQL hoặc bảng dữ liệu đã lưu.

Thông điệp kết thúc: hệ thống không chỉ lưu log mà đã chuyển dữ liệu lớn thành thông tin trực quan để nhận diện sản phẩm chủ lực, hành vi mua sắm và cơ hội cải thiện kinh doanh.

## 11. Sản phẩm bàn giao

- Mã nguồn và README hướng dẫn chạy lại.
- Bộ sinh dữ liệu sản phẩm, phiên, đơn hàng và thanh toán.
- Dữ liệu mẫu nhỏ kèm kết quả tính tay.
- Cấu hình Kafka, Spark và HDFS.
- Dashboard cùng hướng dẫn sử dụng bộ lọc.
- Các truy vấn Spark SQL và kết quả đối chiếu.
- Kết quả luật kết hợp, benchmark gốc và log từng lần chạy.
- Báo cáo, slide, ảnh chụp dashboard và video demo dự phòng.

Đề tài hoàn thành khi dashboard trả lời đúng các câu hỏi kinh doanh bằng dữ liệu có thể truy vết, kết quả streaming và batch khớp nhau trong phạm vi đã thống nhất, đồng thời có số liệu kiểm chứng về độ trễ, thông lượng và khả năng mở rộng.
