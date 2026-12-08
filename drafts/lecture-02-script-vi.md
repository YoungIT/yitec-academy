# Kịch bản thuyết trình · Lecture 02 · From Raw Data to Value

**Từ dữ liệu thô đến giá trị.** Pipeline Big Data của yitech: một cú click của người mua trở thành doanh thu trên dashboard bán hàng như thế nào.

**Mục tiêu:** sau buổi này, người nghe giải thích được từng mắt xích của một pipeline dữ liệu thật (Kafka → Spark → HDFS + PostgreSQL → dashboard) và vì sao con số trên dashboard đáng tin.

**Thời lượng mục tiêu:** khoảng 60 phút trình bày, 41 slide. Hỏi đáp sau đó, dùng Phụ lục A.

| Phần | Slide | Thời lượng |
|---|---|---|
| Mở đầu | 1 | ≈ 1 phút |
| Phần 1 · Data & Ingestion — Dữ liệu và thu thập | 2–11 | ≈ 13,5 phút |
| Phần 2 · Kafka & Storage — Kafka và lưu trữ | 12–22 | ≈ 15 phút |
| Phần 3 · Processing & Consumption — Xử lý và khai thác | 23–31 | ≈ 15,5 phút |
| Phần 4 · End-to-End Demo — Demo đầu-cuối | 32–40 | ≈ 14 phút |
| Kết thúc | 41 | ≈ 1 phút |
| **Tổng** | 1–41 | **≈ 60 phút** |

## Cách dùng kịch bản

- Mỗi slide có: **Lời nói** (nói tự nhiên, không đọc nguyên văn), **Ý chính cần nhấn**, **Thao tác** (chỉ khi có việc phải làm trên màn hình) và **Chuyển tiếp** (một câu dẫn sang slide sau).
- Thời lượng in nghiêng dưới mỗi tiêu đề là mục tiêu. Nếu trễ giờ, rút ngắn các slide bảng so sánh (17, 22, 30) trước; giữ nguyên phần demo.
- Điều khiển deck: **mũi tên trái/phải** (hoặc PageUp/PageDown) để chuyển slide; phím **N** bật/tắt ghi chú (notes) của người trình bày; ô số trang ở góc dưới cho phép nhảy thẳng tới một slide.
- Flip card (slide 9, 13, 16, 18, 20): đọc câu hỏi ở mặt trước, chờ khán giả nghĩ, rồi bấm vào thẻ (hoặc Enter/Space) để lật.
- Sau khi bấm một nút trên slide (stepper ở slide 34, ô chọn slide), nút đó giữ focus và phím mũi tên sẽ không chuyển slide: bấm ra vùng trống trước.
- Số trong lời nói viết theo kiểu Việt Nam (63.706; 7,6 giây); tên trong code giữ nguyên.

## Mục lục

- [Mở đầu](#sec-open)
  - [Slide 1 · From Raw Data to Value](#slide-1) — *≈ 1 phút*
- [Phần 1 · Data & Ingestion — Dữ liệu và thu thập](#sec-di)
  - [Slide 2 · Data & Ingestion](#slide-2) — *≈ 0,5 phút*
  - [Slide 3 · One pipeline, one storyline](#slide-3) — *≈ 1,5 phút*
  - [Slide 4 · Raw data: the single source of truth](#slide-4) — *≈ 1,5 phút*
  - [Slide 5 · Structured, semi-structured, unstructured](#slide-5) — *≈ 1,5 phút*
  - [Slide 6 · When data becomes big: the 5 V’s](#slide-6) — *≈ 1,5 phút*
  - [Slide 7 · Push or pull?](#slide-7) — *≈ 1,5 phút*
  - [Slide 8 · Batch or streaming ingestion?](#slide-8) — *≈ 1 phút*
  - [Slide 9 · Event, message, record](#slide-9) — *≈ 1,5 phút*
  - [Slide 10 · JSON, Avro, or Protobuf?](#slide-10) — *≈ 1,5 phút*
  - [Slide 11 · Four ways to collect data](#slide-11) — *≈ 1,5 phút*
- [Phần 2 · Kafka & Storage — Kafka và lưu trữ](#sec-ks)
  - [Slide 12 · Kafka & Storage](#slide-12) — *≈ 0,5 phút*
  - [Slide 13 · Why Kafka?](#slide-13) — *≈ 1,5 phút*
  - [Slide 14 · Inside Kafka: producers, partitions, readers](#slide-14) — *≈ 2 phút*
  - [Slide 15 · Key, offset, retention](#slide-15) — *≈ 2 phút*
  - [Slide 16 · Reading does not delete](#slide-16) — *≈ 1 phút*
  - [Slide 17 · Database, warehouse, lake, lakehouse](#slide-17) — *≈ 1,5 phút*
  - [Slide 18 · A lake is not a big database](#slide-18) — *≈ 1 phút*
  - [Slide 19 · Bronze, silver, gold](#slide-19) — *≈ 1,5 phút*
  - [Slide 20 · Keep the raw data](#slide-20) — *≈ 1 phút*
  - [Slide 21 · HDFS or object storage?](#slide-21) — *≈ 1,5 phút*
  - [Slide 22 · HDFS vs object storage: trade-offs](#slide-22) — *≈ 1,5 phút*
- [Phần 3 · Processing & Consumption — Xử lý và khai thác](#sec-pc)
  - [Slide 23 · Processing & Consumption](#slide-23) — *≈ 0,5 phút*
  - [Slide 24 · From raw to query-ready: ETL or ELT](#slide-24) — *≈ 1,5 phút*
  - [Slide 25 · Batch or stream processing?](#slide-25) — *≈ 1,5 phút*
  - [Slide 26 · Apache Spark in one slide](#slide-26) — *≈ 2 phút*
  - [Slide 27 · What Spark does in our pipeline](#slide-27) — *≈ 2 phút*
  - [Slide 28 · How Spark reads from Kafka](#slide-28) — *≈ 2,5 phút*
  - [Slide 29 · How each micro-batch is written](#slide-29) — *≈ 2,5 phút*
  - [Slide 30 · Why Spark, not MapReduce?](#slide-30) — *≈ 1,5 phút*
  - [Slide 31 · Where the value shows up](#slide-31) — *≈ 1,5 phút*
- [Phần 4 · End-to-End Demo — Demo đầu-cuối](#sec-demo)
  - [Slide 32 · End-to-End Demo](#slide-32) — *≈ 0,5 phút*
  - [Slide 33 · What we analyse: e-commerce sales](#slide-33) — *≈ 1,5 phút*
  - [Slide 34 · Follow one order event](#slide-34) — *≈ 2,5 phút*
  - [Slide 35 · Generate and produce the events](#slide-35) — *≈ 1,5 phút*
  - [Slide 36 · Spark: clean, dedupe, write idempotently](#slide-36) — *≈ 1,5 phút*
  - [Slide 37 · The overall architecture](#slide-37) — *≈ 2 phút*
  - [Slide 38 · Another way: the same pipeline as ELT](#slide-38) — *≈ 1,5 phút*
  - [Slide 39 · Did it work? Run e2e1](#slide-39) — *≈ 1,5 phút*
  - [Slide 40 · What production would change](#slide-40) — *≈ 1,5 phút*
- [Kết thúc](#sec-close)
  - [Slide 41 · Questions?](#slide-41) — *≈ 1 phút*
- [Phụ lục A · Câu hỏi thường gặp](#phu-luc-a)
- [Phụ lục B · Checklist trước buổi thuyết trình](#phu-luc-b)

---

<a id="sec-open"></a>

## Mở đầu

<a id="slide-1"></a>

### Slide 1 · From Raw Data to Value — Từ dữ liệu thô đến giá trị

*≈ 1 phút*

**Lời nói:**

Chào mọi người. Hôm nay mình sẽ đi một vòng: từ lúc một người mua hàng bấm nút trên trang web cho đến lúc doanh thu của đơn đó hiện lên dashboard bán hàng. Tên buổi là **From Raw Data to Value**, từ dữ liệu thô đến giá trị.

Mình sẽ không liệt kê công nghệ theo kiểu sách giáo khoa. Cả buổi bám theo một pipeline thật, tức là chuỗi các bước đưa dữ liệu từ nơi sinh ra đến nơi được dùng: pipeline Big Data của yitech, phân tích bán hàng cho một cửa hàng thương mại điện tử. Khái niệm nào mình nói cũng sẽ chỉ ra được nó nằm ở đâu trong pipeline đó.

Buổi có bốn phần: dữ liệu và thu thập; Kafka và lưu trữ; xử lý và khai thác; và cuối cùng là demo đầu-cuối với số liệu thật của một lần chạy. Tổng khoảng một tiếng. Ai thắc mắc giữa chừng cứ hỏi, câu nào dài mình để dành cuối buổi.

**Ý chính cần nhấn:**

- Câu chuyện xuyên suốt: một cú click trở thành doanh thu trên dashboard.
- Mọi khái niệm đều gắn với một project có thật, chạy được.

**Chuyển tiếp:** Bắt đầu với phần một: dữ liệu trông như thế nào, và nó đến từ đâu.

---

<a id="sec-di"></a>

## Phần 1 · Data & Ingestion — Dữ liệu và thu thập

<a id="slide-2"></a>

### Slide 2 · Data & Ingestion — Dữ liệu và thu thập

*≈ 0,5 phút · slide mở phần*

**Lời nói:**

Phần một trả lời ba câu hỏi: dữ liệu trông như thế nào, nó đến từ đâu, và ta gom nó về bằng cách nào. Trong tiếng Anh, bước gom về này gọi là **ingestion**.

Đây là phần nền. Các khái niệm ở đây, như push và pull, batch và streaming, hay serialization, sẽ được dùng lại suốt buổi.

**Ý chính cần nhấn:**

- Ba câu hỏi: hình dạng dữ liệu, nguồn, cách thu thập.
- Ingestion là mắt xích đầu tiên của pipeline.

**Chuyển tiếp:** Trước khi đi vào chi tiết, mình cho mọi người xem tấm bản đồ của cả buổi.

<a id="slide-3"></a>

### Slide 3 · One pipeline, one storyline — Một pipeline, một mạch chuyện

*≈ 1,5 phút*

**Lời nói:**

Đây là bản đồ của cả buổi. Mọi từ khóa hôm nay đều là một thành phần hoặc một khái niệm nằm trong một mắt xích của chuỗi này.

Đi từ trái sang phải. **Nguồn** là một bộ sinh dữ liệu có seed, giả lập cửa hàng: lượt xem, thêm vào giỏ, đặt hàng, thanh toán. **Thu thập** là một producer Python gửi thẳng vào Kafka. **Kafka** là bộ đệm: nơi nhận, giữ và phân phối luồng sự kiện; mỗi lần chạy có một topic riêng, tức một luồng sự kiện có tên, chia làm 3 partition. **Xử lý** là Spark Structured Streaming, chạy mỗi 5 giây. **Lưu trữ** có hai nơi: Parquet trên HDFS và PostgreSQL. Cuối cùng là **khai thác**: dashboard Streamlit và các báo cáo Spark batch.

Câu hỏi xuyên suốt của buổi: sản phẩm nào bán được nhiều đơn vị nhất, sản phẩm nào mang về nhiều doanh thu nhất, và dashboard biết điều đó nhanh cỡ nào? Demo cuối buổi trả lời bằng đúng chuỗi này.

Một lưu ý về phiên bản để không ai hiểu nhầm. Kafka 4.x không còn dùng ZooKeeper, dịch vụ điều phối bên ngoài mà Kafka đời cũ dùng để giữ metadata; từ Kafka 4.0, ra tháng 3/2025, chỉ còn chế độ KRaft. Spark hiện ở dòng 4.x: ANSI SQL bật mặc định, kiểu VARIANT, Spark Connect. Project này cố ý ghim **Spark 3.5.6** và **Confluent Platform 7.5**, tức Kafka 3.5 vẫn chạy với ZooKeeper, vì đề bài yêu cầu vậy. Các khái niệm hôm nay áp dụng y nguyên cho bản mới.

**Ý chính cần nhấn:**

- Sáu mắt xích: sinh ra, thu thập, đệm và phân phối, xử lý, lưu trữ, khai thác.
- Câu hỏi xuyên suốt: bán nhiều nhất, doanh thu cao nhất, và dashboard biết nhanh cỡ nào.
- Project ghim Spark 3.5.6 và Kafka 3.5 + ZooKeeper; dòng hiện tại là Kafka 4.x (chỉ KRaft) và Spark 4.x.

**Chuyển tiếp:** Mắt xích đầu tiên là dữ liệu thô. Vậy dữ liệu thô thật sự trông như thế nào?

<a id="slide-4"></a>

### Slide 4 · Raw data: the single source of truth — Dữ liệu thô: nguồn sự thật duy nhất

*≈ 1,5 phút*

**Lời nói:**

Dữ liệu thô là dữ liệu đúng y như nguồn sinh ra, trước mọi bước làm sạch, kiểm tra hay đổi hình dạng.

Bên trái là một sự kiện đặt hàng thật, đọc từ Kafka, của lần chạy tên `e2e1`. Mọi người để ý ba chỗ: `product_id` là "  p023 ", có khoảng trắng và viết thường; `quantity` và `unit_price` là số nhưng gửi dưới dạng chuỗi; còn `event_type` là "ORDER" và `status` là "Placed", hoa thường lẫn lộn. Sự kiện này dính nhiễu "dirty format" 3% mà bộ sinh cố ý cài vào. Spark sẽ sửa nó chứ không loại bỏ.

Bên phải là cách ta giữ nó nguyên trạng: bộ sinh gửi mọi sự kiện vào Kafka; Spark giữ chuỗi gốc trong cột `raw_value`; Kafka giữ sự kiện 7 ngày; bản ghi nào bị loại thì vẫn giữ `raw_value` trong vùng cách ly, gọi là quarantine.

Vì sao phải giữ? Vì dữ liệu thô là **nguồn sự thật duy nhất**. Khi logic nghiệp vụ đổi hoặc phát hiện bug, ta chạy lại phần xử lý từ dữ liệu thô. Trong mô hình medallion mà mình sẽ nói ở phần hai, đây là tầng bronze: giữ đầu vào gốc để dựng lại các bảng phía sau mà không phải quay về hệ thống nguồn.

**Ý chính cần nhấn:**

- Sự kiện trên slide là thật (run e2e1), có nhiễu định dạng cài sẵn.
- Spark sửa dữ liệu bẩn chứ không vứt; chuỗi gốc được giữ trong `raw_value`.
- Raw là nguồn sự thật: đổi logic hay sửa bug thì chạy lại từ raw.

**Chuyển tiếp:** Bản ghi này là JSON. Vậy nó thuộc loại dữ liệu nào?

<a id="slide-5"></a>

### Slide 5 · Structured, semi-structured, unstructured — Có cấu trúc, bán cấu trúc, phi cấu trúc

*≈ 1,5 phút*

**Lời nói:**

Có ba loại dữ liệu. **Có cấu trúc** là dữ liệu có schema cố định, tức khuôn cột và kiểu dữ liệu định sẵn: bảng quan hệ, file CSV cột cố định. Ví dụ trong project là bảng `products(product_id, product_name, category, brand, list_price)`: file danh mục CSV, và các bảng PostgreSQL như `order_lines`.

**Bán cấu trúc** là dữ liệu tự mô tả bằng key hoặc tag, schema linh hoạt và lồng nhau: JSON, XML, Avro, log dạng key=value. Năm loại sự kiện của cửa hàng (view, add_to_cart, checkout, order, payment) đều là JSON. Loại này hay nằm ở Kafka topic, data lake, document DB.

**Phi cấu trúc** là dữ liệu không có mô hình định sẵn: ảnh, video, audio, PDF, văn bản tự do. Ví dụ ảnh sản phẩm, đánh giá của khách, đoạn chat hỗ trợ. Chúng thường nằm trên object storage như S3 và đi vào pipeline ML/AI.

Loại dữ liệu quyết định nó nằm ở đâu và xử lý thế nào: warehouse thích dữ liệu có cấu trúc, còn lake nhận cả ba. Spark 4.0 còn thêm hẳn kiểu VARIANT cho dữ liệu bán cấu trúc. Project này xử lý hai loại đầu; đánh giá và ảnh sẽ là bước tiếp theo, ví dụ phân tích cảm xúc hay tìm kiếm bằng hình.

**Ý chính cần nhấn:**

- Có cấu trúc: danh mục CSV, bảng PostgreSQL. Bán cấu trúc: sự kiện JSON. Phi cấu trúc: ảnh, review, chat.
- Loại dữ liệu quyết định nơi lưu và cách xử lý.
- Variety, một trong các chữ V ở slide sau, chủ yếu là chuyện xử lý cả ba loại cùng lúc.

**Chuyển tiếp:** Có loại dữ liệu rồi; câu hỏi tiếp là: khi nào thì dữ liệu được gọi là "big"?

<a id="slide-6"></a>

### Slide 6 · When data becomes big: the 5 V’s — Khi nào dữ liệu thành "lớn": 5 chữ V

*≈ 1,5 phút*

**Lời nói:**

Định nghĩa thực dụng nhất: dữ liệu thành "big" khi dung lượng lưu trữ, bộ nhớ hoặc thông lượng của một máy không theo kịp nữa. Small data nằm gọn trên một máy, cỡ MB đến GB: Excel, pandas, một PostgreSQL. Big data là TB đến PB, hoặc luồng tốc độ cao: lúc đó ta cần Kafka, Spark, HDFS hay object storage.

Bảng 5 chữ V, mỗi chữ gắn với pipeline của mình. **Volume**: test batch tới 2 triệu sự kiện. **Velocity**: chạy ở 200, 500 và 1.000 sự kiện mỗi giây. **Variety**: danh mục CSV cộng năm loại sự kiện JSON. **Veracity**, độ tin cậy: 1.240 bản trùng, 302 bản lỗi, 179 bản đến muộn. **Value**: top sản phẩm, phễu mua hàng, các cặp hay mua cùng nhau.

Hai điều cần nói thẳng. Thứ nhất, 5 V là khung để dạy, không phải chuẩn chính thức: chỉ Volume, Velocity, Variety đến từ bài viết năm 2001 của Doug Laney ở META Group; Veracity và Value do người khác thêm sau, và mỗi tác giả liệt kê một kiểu. Chính Laney nói veracity "không phải thước đo độ lớn", dù nó quan trọng với hầu hết dữ liệu.

Thứ hai, một lần chạy demo, khoảng 64.000 sự kiện, là small data. Điểm mấu chốt là cùng một đoạn code chạy nguyên vẹn trên cụm lớn hơn. Nhiễu trong dữ liệu là cài sẵn: 2% trùng, 2% đến muộn từ 2 đến 25 phút, 0,5% JSON hỏng, 3% sai định dạng.

**Ý chính cần nhấn:**

- "Big" = một máy không theo kịp về lưu trữ, bộ nhớ hoặc thông lượng.
- 5 V là khung giảng dạy; chỉ 3 V đầu là của Laney (2001).
- Thành thật: demo là small data; giá trị nằm ở chỗ code mở rộng được mà không phải sửa.

**Chuyển tiếp:** Dữ liệu được sinh ra rồi. Ai chủ động đưa nó đi: bên gửi hay bên nhận?

<a id="slide-7"></a>

### Slide 7 · Push or pull? — Đẩy hay kéo?

*≈ 1,5 phút*

**Lời nói:**

**Push** là bên gửi chủ động. Bộ sinh của mình gửi vào Kafka; một cổng thanh toán gọi webhook của mình. Dòng code trên slide là lệnh `produce`: key là `session_id`, value là sự kiện JSON. Ưu điểm: độ trễ thấp, bên gửi quyết định thời điểm. Nhược điểm: bên nhận có thể bị ngập.

**Pull** là bên nhận chủ động. Spark tự lấy dữ liệu từ topic; một job batch truy vấn database đơn hàng; Prometheus đi "scrape" số liệu. Hai dòng cấu hình trên slide: mỗi lần lấy tối đa 50.000 offset, mỗi 5 giây một lần. Offset là số thứ tự của bản ghi trong Kafka, phần hai nói kỹ. Ưu điểm: bên nhận tự điều tiết tốc độ, tức có backpressure tự nhiên, và dễ đọc lại. Nhược điểm: tốn công hỏi liên tục, độ trễ phụ thuộc chu kỳ hỏi.

Kafka dùng cả hai. Producer, tức bên ghi, đẩy vào broker, tức máy chủ Kafka; consumer, tức bên đọc, mà ở đây là Spark, tự kéo về mỗi 5 giây. Nhờ vậy consumer chậm không bao giờ làm producer chậm theo; tài liệu Kafka nói producer "không bao giờ phải chờ consumer".

Cùng một hệ thống có thể vừa là nguồn vừa là đích: Kafka là đích của bộ sinh và là nguồn của Spark. Trong pha khuyến mãi, lưu lượng tăng 2,5 lần; đợt tăng vọt đó nằm chờ trong Kafka, còn Spark vẫn chỉ lấy tối đa 50.000 offset mỗi micro-batch 5 giây. Micro-batch nghĩa là Spark gom dữ liệu mới thành từng mẻ nhỏ để xử lý; phần ba sẽ nói kỹ.

**Ý chính cần nhấn:**

- Push: bên gửi quyết định, độ trễ thấp nhưng bên nhận dễ quá tải.
- Pull: bên nhận tự điều tiết (backpressure), dễ đọc lại.
- Kafka = push vào, pull ra; nên đợt khuyến mãi được Kafka "hấp thụ".
- Phía nguồn quan tâm ít ảnh hưởng tới hệ thống đang chạy; phía đích quan tâm định dạng, schema, phân vùng và ghi idempotent.

**Chuyển tiếp:** Ai chủ động là một trục; trục còn lại là nhịp: gom theo lô hay theo luồng.

<a id="slide-8"></a>

### Slide 8 · Batch or streaming ingestion? — Thu thập theo lô hay theo luồng?

*≈ 1 phút*

**Lời nói:**

**Batch ingestion** gom từng khối lớn theo lịch, hằng giờ hay hằng ngày; độ trễ từ vài phút đến vài giờ. Công cụ: export SQL theo lịch, thả file, Airflow cộng Spark batch. Hợp với báo cáo, nạp dữ liệu lịch sử, tối ưu chi phí. Ví dụ: export bảng `orders` mỗi đêm.

**Streaming ingestion** liên tục: từng sự kiện một, hoặc micro-batch; độ trễ từ mili giây đến vài giây. Công cụ: Kafka, Debezium, Spark Structured Streaming. Hợp với dashboard bán hàng trực tiếp, phát hiện gian lận, cá nhân hóa thời gian thực. Ví dụ: mọi sự kiện của cửa hàng vào Kafka trong vòng một giây.

Dashboard của mình cần streaming. Nếu chạy batch mỗi đêm thì đợt tăng vọt trong 60 phút khuyến mãi sáng hôm sau mới thấy, lúc khuyến mãi đã kết thúc.

Nói thêm: project cũng đọc được cùng topic theo kiểu batch. Lệnh `make kafka-batch` đọc topic từ đầu đến cuối, dùng cùng logic biến đổi và cùng đường ghi HDFS và PostgreSQL. Khác biệt là batch không có watermark, nên sự kiện đến muộn vẫn được tính.

**Ý chính cần nhấn:**

- Batch: khối lớn, theo lịch, phút đến giờ. Streaming: liên tục, mili giây đến giây.
- Khuyến mãi 60 phút chỉ có ích nếu thấy được trong lúc nó đang diễn ra.
- `make kafka-batch`: cùng topic, cùng transform, không watermark.

**Chuyển tiếp:** Nãy giờ mình dùng "sự kiện", "bản ghi" lẫn lộn. Vậy event, message, record có khác nhau không?

<a id="slide-9"></a>

### Slide 9 · Event, message, record — Sự kiện, thông điệp, bản ghi

*≈ 1,5 phút · flip card*

**Thao tác:**

1. Slide mở ở mặt trước. Đọc câu hỏi: "Event, message, record: có phải là ba thứ khác nhau không?"
2. Chờ 5–10 giây, mời một hai người trả lời.
3. Bấm vào thẻ (hoặc Enter/Space) để lật sang đáp án.

**Lời nói:**

Câu trả lời ngắn: trong các cuộc thảo luận về Kafka, ba từ này gần như dùng thay nhau. Nhưng về khái niệm, chúng là ba góc nhìn của cùng một sự thật.

**Event** là ý nghĩa: một sự thật rằng "có chuyện đã xảy ra", ví dụ một người mua đặt 2 bình giữ nhiệt. **Message** là góc vận chuyển: sự kiện được gói lại cho hệ thống nhắn tin, gồm payload cộng header hoặc metadata. **Record** là góc lưu trữ: đơn vị đã serialize nằm trong một log, file hay bảng. Chính tài liệu Kafka viết: một event "ghi lại sự thật rằng có chuyện đã xảy ra", và "còn được gọi là record hoặc message".

Phía dưới là cấu trúc một event Kafka: key, value, timestamp, và header tùy chọn. Đây là bản ghi thật của lần chạy e2e1: topic `ecommerce-events.e2e1`, partition 0, offset 890. Key là `session_id`; value là JSON, trên slide đã rút gọn; timestamp do producer đặt khi gửi; project này không dùng header.

Partition và offset này mình đọc ngược lại từ Parquet sạch, nơi Spark lưu chúng thành hai cột `kafka_partition` và `kafka_offset`. Tức là từ một dòng dữ liệu sạch, ta truy được về đúng vị trí của nó trong Kafka.

**Ý chính cần nhấn:**

- Event = ý nghĩa, message = vận chuyển, record = lưu trữ; trong Kafka dùng thay nhau.
- Một event Kafka có key, value, timestamp, header tùy chọn.
- Bản ghi trên slide là thật; truy ngược được nhờ `kafka_partition` và `kafka_offset`.

**Chuyển tiếp:** Value ở đây là JSON dạng text. Nhưng JSON có phải lựa chọn tốt nhất không?

<a id="slide-10"></a>

### Slide 10 · JSON, Avro, or Protobuf? — JSON, Avro hay Protobuf?

*≈ 1,5 phút*

**Lời nói:**

**Serialization** là biến object trong bộ nhớ thành chuỗi byte để gửi đi hoặc lưu lại; deserialization là chiều ngược lại. Có ba lựa chọn phổ biến.

**JSON** là text, không bắt buộc schema, người đọc được, nhưng to nhất và chậm nhất, và không ai kiểm soát việc schema thay đổi. Hợp với web API, log, prototype, demo. **Avro** là nhị phân, bắt buộc schema viết bằng JSON, gọn và nhanh. Điểm mạnh là schema evolution: bên đọc tự hòa giải schema của người ghi với schema của mình, có giá trị mặc định và alias. Hay đi với Kafka và Schema Registry. **Protobuf** cũng nhị phân, schema viết bằng file `.proto` rồi sinh code, rất gọn và rất nhanh; trường được nhận diện bằng số, và theo tài liệu thì "không bao giờ được dùng lại số của trường". Hay dùng cho gRPC và microservice.

Project này gửi JSON, vì hai lý do: đọc được ngay trên màn hình, và cho phép bộ sinh cố ý cài bản ghi hỏng. Pipeline Kafka trên production thường chuyển sang Avro hoặc Protobuf với một **Schema Registry**, tức dịch vụ lưu và kiểm tra schema cho từng topic.

Schema Registry bắt buộc tương thích schema và giảm kích thước message. Nếu có nó, phần lớn trong 302 sự kiện lỗi của lần chạy e2e1 đã bị chặn ngay ở producer, thay vì đến Spark mới phát hiện.

**Ý chính cần nhấn:**

- JSON: dễ đọc, không ràng buộc. Avro/Protobuf: nhị phân, có schema, tiến hóa schema an toàn.
- Project chọn JSON có chủ đích: dễ trình bày và cài được dữ liệu hỏng.
- Production: Avro hoặc Protobuf + Schema Registry, chặn lỗi sớm ở producer.

**Chuyển tiếp:** Định dạng xong; giờ xem dữ liệu được gom về bằng những con đường nào.

<a id="slide-11"></a>

### Slide 11 · Four ways to collect data — Bốn cách thu thập dữ liệu

*≈ 1,5 phút*

**Lời nói:**

**HTTP API**: nguồn mở một REST endpoint cho ta kéo, hoặc ta mở endpoint cho nguồn đẩy vào. Hợp với dữ liệu SaaS, khối lượng thấp đến vừa. Ví dụ: cổng thanh toán gọi webhook của mình với từng kết quả thanh toán.

**Theo file**: file được thả lên SFTP, S3 hay thư mục chung, hoặc một agent đọc dần một file đang lớn lên. Trong project, danh mục sản phẩm đến dưới dạng CSV: mỗi lần chạy ghi một file `products.csv`.

**CDC**, change data capture, tức bắt thay đổi dữ liệu: thay vì truy vấn bảng, ta đọc **transaction log** của database. Debezium, chạy trên Kafka Connect, đẩy từng thay đổi vào Kafka: đọc WAL ở PostgreSQL, binlog ở MySQL, redo log qua LogMiner ở Oracle. Mỗi sự kiện có mã thao tác: c là tạo, u là cập nhật, d là xóa, r là đọc snapshot; kèm trạng thái trước và sau và metadata nguồn. Giá trị trong ví dụ trên slide chỉ là minh họa. Lợi ích: độ trễ thấp, bắt được cả lệnh xóa, không tạo tải truy vấn lên bảng.

**Message broker**: Kafka, RabbitMQ, Pulsar; tách producer khỏi consumer, nhiều consumer đăng ký độc lập. Kafka là lựa chọn mặc định cho thu thập thông lượng cao vì nó còn **lưu và phát lại** được luồng. Riêng project này: bộ sinh chính là một Kafka producer, không có agent hay CDC ở giữa.

Ở một cửa hàng thật, clickstream, thay đổi của database đơn hàng và webhook thanh toán đều sẽ đổ về Kafka; ở đây một bộ sinh có seed đóng cả ba vai. (Nói thêm nếu có thời gian: Control Center của project có thêm một "Nguồn DB" với connector **polling CDC**, không phải Debezium, quét bảng nguồn mỗi giây. Lát nữa sẽ thấy ở slide kiến trúc.)

**Ý chính cần nhấn:**

- Bốn đường: HTTP API, file, CDC, message broker.
- CDC đọc transaction log: độ trễ thấp, bắt được delete, không đè tải lên bảng.
- Kafka thắng vì vừa tách rời producer và consumer, vừa lưu và phát lại.

**Chuyển tiếp:** Cả bốn con đường cuối cùng đều đổ về Kafka. Sang phần hai: vì sao lại là Kafka, và sau Kafka thì cất dữ liệu ở đâu.

---

<a id="sec-ks"></a>

## Phần 2 · Kafka & Storage — Kafka và lưu trữ

<a id="slide-12"></a>

### Slide 12 · Kafka & Storage — Kafka và lưu trữ

*≈ 0,5 phút · slide mở phần*

**Lời nói:**

Phần hai có hai nửa. Nửa đầu: dùng Kafka làm bộ đệm cho luồng sự kiện. Nửa sau: cất cả dữ liệu thô lẫn dữ liệu đã tinh chế sao cho rẻ và bền.

Hai câu hỏi dẫn đường: Kafka giữ dữ liệu như thế nào, và giữ lâu dài thì dùng loại kho nào.

**Ý chính cần nhấn:**

- Kafka: đệm và phân phối luồng.
- Lưu trữ: rẻ, bền, giữ cả raw lẫn refined.

**Chuyển tiếp:** Mở đầu bằng câu hỏi mọi người hay hỏi nhất khi lần đầu gặp Kafka.

<a id="slide-13"></a>

### Slide 13 · Why Kafka? — Vì sao cần Kafka?

*≈ 1,5 phút · flip card*

**Thao tác:**

1. Đọc câu hỏi ở mặt trước: "Sao không nối thẳng mỗi nguồn tới mỗi đích cho xong?"
2. Chờ vài giây cho khán giả nghĩ; gợi ý: thử tưởng tượng thêm một nguồn mới hoặc một đích mới.
3. Bấm để lật thẻ.

**Lời nói:**

Nếu không có broker, mỗi nguồn nối với mỗi đích: **N × M** đường tích hợp điểm-điểm. Thêm một nguồn là phải nối với mọi đích. Tệ hơn, một consumer chậm hoặc chết có thể chặn bên gửi, hoặc làm mất dữ liệu.

Đặt Kafka ở giữa thì được bốn thứ. **Tách rời**: producer và consumer, theo đúng tài liệu Kafka, "hoàn toàn tách rời và không cần biết nhau". **Phát lại**: "sự kiện không bị xóa sau khi được đọc". **Fan-out**: một topic nuôi cùng lúc query clean và query invalid của Spark, một lần đọc lại theo batch, và có thể thêm một dịch vụ chống gian lận. **Mở rộng và chịu lỗi**: nhờ partition và replication.

Tóm lại, Kafka là một bộ đệm bền và mở rộng được: publish và subscribe, lưu trữ, và xử lý luồng sự kiện.

**Ý chính cần nhấn:**

- Không broker: N × M đường nối, consumer chậm kéo cả hệ thống.
- Có Kafka: tách rời, phát lại, fan-out, mở rộng và chịu lỗi.
- Ví dụ thật: một topic đang nuôi cả query clean, query invalid và job batch.

**Chuyển tiếp:** Vậy bên trong Kafka có gì mà làm được những chuyện đó?

<a id="slide-14"></a>

### Slide 14 · Inside Kafka: producers, partitions, readers — Bên trong Kafka: producer, partition và bên đọc

*≈ 2 phút*

**Lời nói:**

Đọc từ trái sang phải. Bên trái là các **producer**, đẩy dữ liệu vào. Trong demo chỉ có bộ sinh; ở một cửa hàng thật sẽ có clickstream từ web và app, Debezium từ database đơn hàng, và cổng thanh toán.

Ở giữa là topic `ecommerce-events.e2e1` với 3 **partition**: P0, P1, P2, cả ba nằm trên broker 1. Partition là một mảnh của topic, và mỗi partition là một log có thứ tự, chỉ ghi thêm vào cuối (append-only). Sự kiện mới luôn nối vào đuôi, chỗ mũi tên. Partition cũng là đơn vị song song: mỗi partition được đọc bởi một task riêng.

Bên phải là hai query của Spark, tự kéo dữ liệu về. Query **clean** đưa dòng hợp lệ vào HDFS và PostgreSQL; query **invalid** đọc chính những sự kiện đó nhưng giữ offset của riêng nó. Hai màu đánh dấu là offset kế tiếp mà mỗi query sẽ đọc; mỗi query lưu vị trí của mình trong **checkpoint** riêng, tức thư mục Spark ghi lại tiến độ để khởi động lại không mất và không lặp. Vị trí trên hình chỉ là minh họa; số thật ở slide sau.

Một điểm hay bị hỏi: Spark giữ offset trong checkpoint, không commit vào consumer group của Kafka. Vì thế lệnh `kafka-consumer-groups --list` với project này trả về rỗng.

Còn dòng chữ dưới cùng: từ Kafka 4.0 **không còn ZooKeeper**. Một nhóm controller node bầu chọn theo giao thức Raft giữ metadata của cụm trong một log nội bộ có replication tên `__cluster_metadata`; đó là chế độ KRaft. Cụm đang dùng ZooKeeper phải chuyển sang KRaft ở bản cầu nối 3.9 trước khi lên 4.x; trang Kafka hiện liệt kê các bản tới 4.4. Kafka 4.0 cũng mở bản thử sớm Queues for Kafka (KIP-932, share group). Project vẫn chạy Kafka 3.5 với ZooKeeper vì đề bài yêu cầu, và demo chỉ có 1 broker; production cần ít nhất 3.

**Ý chính cần nhấn:**

- Partition = log có thứ tự, append-only, và là đơn vị song song.
- Hai query Spark đọc cùng dữ liệu, mỗi query một checkpoint, không dùng consumer group.
- Kafka 4.0+: chỉ KRaft. Project: Kafka 3.5 + ZooKeeper, 1 broker. Vị trí offset trên hình là minh họa.

**Chuyển tiếp:** Ba khái niệm nhỏ quyết định cách Kafka giữ thứ tự và giữ dữ liệu: key, offset và retention.

<a id="slide-15"></a>

### Slide 15 · Key, offset, retention — Key, offset, retention

*≈ 2 phút*

**Lời nói:**

**Key**: các sự kiện cùng key luôn vào cùng một partition, và được đọc đúng thứ tự đã ghi. Mình dùng `session_id` làm key, nên chuỗi view, thêm giỏ, checkout, đặt hàng, thanh toán của một người mua luôn giữ đúng thứ tự. Không có key thì sự kiện rải đều các partition, và thứ tự chỉ được đảm bảo trong từng partition.

**Offset**: số thứ tự tăng dần của mỗi sự kiện trong một partition, bắt đầu từ 0, 1, 2… Spark lưu offset kế tiếp cần đọc vào checkpoint của từng query trên HDFS. Đây là batch cuối của lần chạy e2e1: partition 0 là 42.255, partition 1 là 42.405, partition 2 là 42.752.

Cộng lại được 127.412, đúng bằng 2 × 63.706. Lý do: lần chạy được gửi một lần, rồi phát lại toàn bộ để test khả năng phục hồi, và mọi bản ghi vẫn nằm trong topic. Nếu dùng consumer group thông thường thì offset sẽ được commit vào topic nội bộ `__consumer_offsets`; Spark thì không.

**Retention**: Kafka giữ bao lâu hoặc bao nhiêu, theo từng topic, bất kể đã có ai đọc hay chưa. `log.retention.hours` mặc định là 168, tức 7 ngày, và project đặt rõ giá trị này; `log.retention.bytes` mặc định là −1, nghĩa là không giới hạn dung lượng. Kafka xóa nguyên **segment**, tức từng file con mà log của partition được chia ra, chứ không xóa từng message. Còn một chế độ khác là log compaction, `cleanup.policy=compact`: giữ giá trị mới nhất cho mỗi key.

Dòng cuối là **replication**: chép mỗi partition sang nhiều broker. Production hay dùng replication factor 3; một broker như ở đây nghĩa là factor 1.

**Ý chính cần nhấn:**

- Cùng key → cùng partition → giữ thứ tự (key = `session_id`).
- Offset kế tiếp của e2e1 cộng lại = 127.412 = 2 × 63.706 (gửi một lần + phát lại toàn bộ).
- Retention 168 giờ, không giới hạn byte; xóa theo segment, không theo message.

**Chuyển tiếp:** Từ đây suy ra một điều mà nhiều người hiểu nhầm, chính là câu hỏi tiếp theo.

<a id="slide-16"></a>

### Slide 16 · Reading does not delete — Đọc không có nghĩa là xóa

*≈ 1 phút · flip card*

**Thao tác:**

1. Đọc câu hỏi: "Đọc xong thì Kafka có xóa message không?"
2. Hỏi nhanh: ai nghĩ là có thì giơ tay. Chờ vài giây.
3. Bấm để lật thẻ.

**Lời nói:**

Không. Đọc chỉ làm dịch chuyển offset của bên đọc. Việc dữ liệu cũ bị xóa lúc nào là do retention quyết định.

Đọc thì làm gì? Spark kéo sự kiện về và ghi các offset đã xong vào **checkpoint** của nó trên HDFS. Query `invalid` đọc cùng những sự kiện đó một cách độc lập, với checkpoint riêng. Khởi động lại job với cùng checkpoint thì nó đọc tiếp từ offset kế tiếp.

Thứ gì xóa dữ liệu? **Retention** của topic, theo thời gian (mặc định 168 giờ, tức 7 ngày) hoặc theo dung lượng; Kafka xóa nguyên **segment** log chứ không xóa từng message. Hoặc **compaction**: chỉ giữ giá trị mới nhất cho mỗi key.

Câu chốt: Kafka làm cho việc phát lại khả thi; sink idempotent làm cho phát lại an toàn. Sink là nơi ghi kết quả, còn idempotent nghĩa là ghi một lần hay nhiều lần cũng ra cùng kết quả. Thực tế đã kiểm chứng: khởi động lại Spark và gửi lại toàn bộ lần chạy e2e1, doanh thu không đổi.

**Ý chính cần nhấn:**

- Đọc chỉ dịch offset; retention mới xóa (168 giờ, theo segment).
- Mỗi query có checkpoint riêng; restart thì đọc tiếp đúng chỗ.
- Replay khả thi nhờ Kafka, an toàn nhờ sink idempotent: phát lại e2e1, doanh thu giữ nguyên.

**Chuyển tiếp:** Kafka giữ dữ liệu bảy ngày. Còn lâu dài thì giữ ở đâu? Có bốn loại kho cần phân biệt.

<a id="slide-17"></a>

### Slide 17 · Database, warehouse, lake, lakehouse — Database, warehouse, data lake và lakehouse

*≈ 1,5 phút*

**Lời nói:**

**Database vận hành** chạy ứng dụng: chèn và sửa từng dòng, giữ trạng thái hiện tại, chuẩn hóa để nhất quán. Câu hỏi điển hình: "chèn đơn #123". PostgreSQL, MySQL, Oracle. Trong project, PostgreSQL 16 là kho phục vụ cho dashboard.

**Data warehouse** để phân tích lịch sử toàn doanh nghiệp: dữ liệu đã sạch, có cấu trúc. Schema-on-write, nghĩa là dữ liệu phải khớp schema ngay lúc ghi, thường theo mô hình star hoặc snowflake. Câu hỏi điển hình: "doanh thu theo vùng, theo tháng, trong 3 năm". Redshift, BigQuery, Snowflake, Synapse. Project này không có warehouse; PostgreSQL đóng vai phục vụ.

**Data lake** giữ mọi thứ ở định dạng gốc, mọi loại dữ liệu; schema-on-read, tức schema chỉ được áp lúc đọc. Người dùng chính là data engineer và data scientist. S3 hoặc HDFS cộng các file. Trong project: Parquet trên HDFS; Parquet là định dạng file lưu theo cột, nén tốt và đọc nhanh cho phân tích.

**Lakehouse** đưa tính năng của warehouse lên thẳng file trong lake: Delta Lake, Iceberg, Hudi trên S3. Một open table format thêm ACID transaction, schema evolution, time travel, update và delete. Project chưa có; đó là bước tiếp theo khi lên production.

Tin mới 2025–2026: spec Iceberg v3 thêm deletion vector, kiểu variant, row lineage, kiểu địa lý và timestamp nano giây. Delta Lake 4.0 ra cùng Spark 4.0, và Delta UniForm cho phép một bảng được đọc như cả Delta lẫn Iceberg. Các định dạng đang hội tụ, nên chọn cái nào ngày càng ít bị khóa chặt. Rủi ro: lake không có quản trị sẽ thành "data swamp", đầm lầy dữ liệu; còn warehouse thì cứng nhắc và đắt khi chứa dữ liệu thô hay phi cấu trúc.

**Ý chính cần nhấn:**

- Database chạy ứng dụng; warehouse phân tích lịch sử; lake giữ mọi thứ; lakehouse = lake + tính năng bảng.
- Project: PostgreSQL phục vụ dashboard, Parquet trên HDFS là lake, chưa có lakehouse.
- Delta và Iceberg đang hội tụ; lake thiếu quản trị thành data swamp.

**Chuyển tiếp:** Nhìn bảng này, câu hỏi tự nhiên là: lake với database khác nhau thật không?

<a id="slide-18"></a>

### Slide 18 · A lake is not a big database — Data lake không phải một database cỡ lớn

*≈ 1 phút · flip card*

**Thao tác:**

1. Đọc câu hỏi: "Data lake có phải chỉ là một database to không?"
2. Chờ vài giây cho một hai câu trả lời.
3. Bấm để lật thẻ.

**Lời nói:**

Không. **Database chạy ứng dụng**: rất nhiều giao dịch nhỏ, nhanh, trên trạng thái hiện tại; cấu trúc định nghĩa từ đầu, chuẩn hóa để nhất quán. Ở đây PostgreSQL giữ `order_lines` và `sales_minute`, và trả lời dashboard mỗi 10 giây.

**Lake giữ file**: khối lượng lớn, định dạng mở, từ có cấu trúc đến phi cấu trúc, trên kho rẻ như HDFS hay S3. Schema-on-read: cấu trúc được áp khi đọc chứ không phải khi ghi. Đường dẫn trên slide là nơi dữ liệu sạch của e2e1 nằm thật: mỗi cấp thư mục `run_id=…` và `event_date=…` là một phân vùng, giúp Spark chỉ đọc đúng phần cần.

Câu chốt: lake chỉ lưu; phần tính toán do một engine như Spark mang tới. Không có quản trị thì lake thành "data swamp".

**Ý chính cần nhấn:**

- Database: giao dịch nhỏ, trạng thái hiện tại, schema định sẵn.
- Lake: file định dạng mở, schema-on-read, phân vùng theo thư mục.
- Lake lưu, engine tính.

**Chuyển tiếp:** Trong lake, dữ liệu không nằm một cục mà được tinh chế qua từng tầng: mô hình medallion.

<a id="slide-19"></a>

### Slide 19 · Bronze, silver, gold — Bronze, silver, gold: ba tầng đồng, bạc, vàng

*≈ 1,5 phút*

**Lời nói:**

Câu trích trên đầu slide tóm gọn ý tưởng: "cải thiện cấu trúc và chất lượng dữ liệu một cách tăng dần, qua từng tầng". Đây là thuật ngữ của Databricks, còn gọi là "multi-hop": bronze là thô, silver là đã kiểm tra, gold là đã làm giàu.

**Bronze**, tầng thô: topic Kafka `ecommerce-events.<run>` cộng `raw_value` trong vùng cách ly. JSON đúng như lúc sinh ra; bản ghi bị loại vẫn giữ `raw_value` và lý do bị loại.

**Silver**, đã làm sạch và kiểm tra: Parquet ở `clean/events`, với các cột như `event_id`, `event_type`, `product_id`, `quantity`, `unit_price`, `net_revenue`. Các bước: parse, chuẩn hóa, nối với danh mục sản phẩm, kiểm tra, khử trùng trong phạm vi watermark. Watermark là ngưỡng thời gian Spark dùng để quyết định sự kiện nào đã quá muộn; ở đây là 10 phút, phần ba nói kỹ.

**Gold**, sẵn sàng cho nghiệp vụ: bảng `sales_minute(run_id, window_start, product_id, units, gross, discount, net)`, tức tổng theo phút × sản phẩm, cùng các báo cáo KPI và `association_rules`.

Nói cho chính xác: các bảng PostgreSQL `order_lines`, `payments`, `session_events` thật ra là dòng mức silver được chép vào database phục vụ; còn `sales_minute`, báo cáo batch và `association_rules` mới là tầng gold. Tên bảng trên slide đều là tên thật trong project.

**Ý chính cần nhấn:**

- Bronze = thô, silver = sạch và đã kiểm tra, gold = con số nghiệp vụ.
- Veracity được tạo ra ở silver; value được giao từ gold.
- Tên trên slide là tên thật trong project.

**Chuyển tiếp:** Nếu silver và gold đã sạch, sao còn phải giữ bronze?

<a id="slide-20"></a>

### Slide 20 · Keep the raw data — Hãy giữ dữ liệu thô

*≈ 1 phút · flip card*

**Thao tác:**

1. Đọc câu hỏi: "Đằng nào cũng làm sạch, giữ dữ liệu thô làm gì?"
2. Chờ vài giây.
3. Bấm để lật thẻ.

**Lời nói:**

Vì luật làm sạch sẽ thay đổi, và bug sẽ được phát hiện. Có dữ liệu thô thì dựng lại được.

Bronze giữ đầu vào gốc, nên silver và gold có thể **dựng lại từ đó** mà không phải quay về hệ thống nguồn. Có logic nghiệp vụ mới? Chạy lại phần xử lý trên toàn bộ lịch sử.

Nhưng **Kafka không phải kho lưu trữ**: nó chỉ giữ sự kiện trong thời gian retention, ở đây 168 giờ. Trong project này, bronze là topic cộng `raw_value` trong vùng cách ly, và lần chạy nào cũng sinh lại được từ seed. Một hệ thống production sẽ thêm một **raw archiver**, tức thành phần chép mọi sự kiện xuống kho rẻ tiền.

Câu chốt: nạp thô trước, biến đổi sau; đó là thói quen ELT. Demo này dựa vào Kafka và seed thay cho archiver; production thì không nên làm vậy. Mình nói thẳng điểm yếu này.

**Ý chính cần nhấn:**

- Luật thay đổi, bug xuất hiện: raw cho phép dựng lại silver và gold.
- Kafka chỉ giữ 168 giờ, không phải kho lưu trữ lâu dài.
- Demo dựa vào seed; production cần raw archiver.

**Chuyển tiếp:** Vậy lưu lâu dài thì lưu trên gì: HDFS hay object storage?

<a id="slide-21"></a>

### Slide 21 · HDFS or object storage? — HDFS hay object storage?

*≈ 1,5 phút*

**Lời nói:**

**HDFS**, hệ thống file phân tán của Hadoop: một **NameNode** giữ metadata, tức cây thư mục và vị trí các block; các **DataNode** giữ chính các block dữ liệu. File được cắt thành block lớn; tài liệu HDFS viết "kích thước block điển hình là 128 MB", và mỗi block thường được nhân bản 3 lần. Tính toán và lưu trữ đặt cùng chỗ; metadata của NameNode giới hạn khả năng mở rộng. Trong project: Hadoop 3.2.1, 1 NameNode và 1 DataNode, nên thực tế không có bản sao thứ hai.

**Object storage**, như S3 hay MinIO: lưu **object** (byte cộng metadata) trong các **bucket**, truy cập theo key qua HTTP API. Mở rộng gần như không giới hạn, lưu trữ tách khỏi tính toán. **S3 API** là chuẩn de facto mà Spark, Iceberg, Delta đều nói được. Ngày nay đây là mặc định cho data lake và lakehouse trên cloud.

Mình dùng HDFS vì đề bài yêu cầu. Lake mới thường chọn storage tương thích S3; còn MinIO tự host thì không còn là lựa chọn mặc định. MinIO Community Edition vào chế độ bảo trì ngày 3/12/2025; ngày 12/2/2026 README ghi "kho mã này không còn được bảo trì"; repository bị archive ngày 25/4/2026, có nguồn nói 13/2. Các mốc này lấy từ nguồn thứ cấp. Với production mới, nên xem Ceph, Garage, SeaweedFS, S3 của cloud, hoặc mua license MinIO thương mại.

**Ý chính cần nhấn:**

- HDFS: NameNode giữ metadata, DataNode giữ block 128 MB, thường 3 bản sao.
- Object storage: bucket + key qua HTTP, mở rộng gần như vô hạn, S3 API là chuẩn.
- Project dùng HDFS vì đề bài; MinIO CE không còn được bảo trì.

**Chuyển tiếp:** Nói "object storage thắng" thì dễ; cụ thể được gì, mất gì?

<a id="slide-22"></a>

### Slide 22 · HDFS vs object storage: trade-offs — HDFS và object storage: được và mất

*≈ 1,5 phút*

**Lời nói:**

Bảng này đọc theo ký hiệu: dấu cộng là điểm mạnh, dấu trừ là điểm yếu, cộng-trừ là tùy.

**Mở rộng**: NameNode giữ toàn bộ metadata trong RAM, nên hàng triệu file nhỏ là vấn đề; object storage gần như không giới hạn và không có máy chủ metadata đơn lẻ. **Tính toán và lưu trữ**: HDFS gắn chặt, thêm ổ là thêm máy; object storage tách rời, mở rộng Spark và kho độc lập. **Chi phí và vận hành**: HDFS chạy máy 24/7, tự lo NameNode HA, DataNode, ổ đĩa; object storage trả theo GB và cloud lo vận hành.

Nhưng HDFS thắng ở **commit và checkpoint**: nó có rename nguyên tử (atomic rename), nên việc Spark commit file và ghi checkpoint streaming rất rẻ. Trên object storage, rename là copy rồi delete, phải dùng S3A committer, và checkpoint chậm hơn. HDFS cũng có độ trễ mỗi thao tác thấp và append rẻ, còn object storage thì mỗi lệnh là một HTTP request, liệt kê file chậm hơn.

**Độ bền**: HDFS thường 3 bản sao trên máy của mình, riêng project này chỉ 1; object storage có độ bền rất cao do nhà cung cấp lo. **Nơi chạy**: HDFS chạy on-premise không cần cloud, Spark đọc được block nằm cục bộ. **Hệ sinh thái**: HDFS là stack Hadoop cổ điển; S3 API là chuẩn của Iceberg, Delta, Trino.

Một chi tiết hay bị hỏi: Amazon S3 đã nhất quán mạnh (strong consistency) cho đọc-sau-ghi và cho listing từ tháng 12/2020, nên cảnh báo "eventual consistency" cũ không còn đúng; thứ còn thiếu là rename nguyên tử. Nếu chuyển project sang object storage: đổi đường dẫn sang `s3a://`, thêm thư viện hadoop-aws, dùng S3A committer, và tự host SeaweedFS hoặc Garage, không dùng MinIO Community Edition.

**Ý chính cần nhấn:**

- Object storage thắng về quy mô, chi phí và hệ sinh thái.
- HDFS thắng về commit nguyên tử rẻ và sự đơn giản on-premise.
- Vì vậy checkpoint streaming trên S3 cần cẩn thận hơn.

**Thao tác:**

- Không đọc hết tám dòng. Chỉ vào ký hiệu +, −, ± ở đầu ô và chọn ba bốn dòng: mở rộng, commit/checkpoint, chi phí, hệ sinh thái.

**Chuyển tiếp:** Dữ liệu đã được gom và cất. Phần ba: biến nó thành con số đáng tin, rồi đưa tới người dùng.

---

<a id="sec-pc"></a>

## Phần 3 · Processing & Consumption — Xử lý và khai thác

<a id="slide-23"></a>

### Slide 23 · Processing & Consumption — Xử lý và khai thác

*≈ 0,5 phút · slide mở phần*

**Lời nói:**

Phần ba: biến sự kiện thô thành con số đáng tin, rồi đặt con số đó trước mặt con người và các hệ thống khác.

Đây là phần Spark là nhân vật chính. Mình sẽ đi từ khái niệm, qua cách Spark đọc Kafka và ghi kết quả, đến chỗ giá trị thật sự xuất hiện.

**Ý chính cần nhấn:**

- Từ sự kiện thô đến con số đáng tin.
- Spark là nhân vật chính của phần này.

**Chuyển tiếp:** Bắt đầu bằng câu hỏi: vì sao dữ liệu thô chưa dùng được ngay?

<a id="slide-24"></a>

### Slide 24 · From raw to query-ready: ETL or ELT — Từ thô đến sẵn sàng truy vấn: ETL hay ELT

*≈ 1,5 phút*

**Lời nói:**

Dữ liệu thô thì thiếu, không nhất quán, bị trùng, lẫn định dạng, và quá chi tiết so với câu hỏi nghiệp vụ. Chuỗi trên slide là chính lần chạy e2e1, chạy ở 500 sự kiện mỗi giây.

Bắt đầu với **63.706 sự kiện thô**. Bước **Clean** bỏ 1.240 bản trùng, 302 bản lỗi, 179 bản đến quá muộn. Bước **Transform** chuẩn hóa, nối danh mục sản phẩm, tính doanh thu. Bước **Aggregate** ra `sales_minute`: số lượng và doanh thu theo phút × sản phẩm. Cuối cùng là **một biểu đồ**: top 10 sản phẩm theo số lượng hoặc doanh thu. Phép tính khớp chính xác: 63.706 − 1.240 − 302 − 179 = **61.985** dòng sạch.

Hai cách sắp xếp các bước. **ETL**, extract-transform-load: biến đổi trong một engine riêng rồi mới nạp vào đích; thường không giữ dữ liệu thô; hợp với warehouse truyền thống, schema chặt, cần che dữ liệu trước khi nạp. Công cụ: Informatica, SSIS, job Spark chạy trước khi nạp. **ELT**, extract-load-transform: nạp thô trước rồi biến đổi ngay trong warehouse hoặc lakehouse bằng SQL hay Spark; giữ được raw, chính là tầng bronze. Công cụ: dbt, Spark SQL, SQL của BigQuery hay Snowflake.

Project này gần với **ETL**: Spark biến đổi rồi mới nạp vào HDFS và PostgreSQL; dữ liệu thô chỉ còn trong Kafka 7 ngày và trong vùng cách ly. Ở phần demo mình sẽ có một slide vẽ lại chính pipeline này theo kiểu ELT để so sánh.

**Ý chính cần nhấn:**

- 63.706 − 1.240 − 302 − 179 = 61.985 dòng sạch, khớp chính xác.
- ETL: biến đổi rồi nạp. ELT: nạp thô rồi biến đổi tại chỗ.
- Project gần ETL; raw chỉ còn trong Kafka (7 ngày) và quarantine.

**Chuyển tiếp:** Biến đổi thì có hai nhịp: chạy theo lô hay chạy theo luồng.

<a id="slide-25"></a>

### Slide 25 · Batch or stream processing? — Xử lý theo lô hay theo luồng?

*≈ 1,5 phút*

**Lời nói:**

**Batch** xử lý dữ liệu có giới hạn (bounded), ví dụ file của một ngày; mất vài phút đến vài giờ; đơn giản, dễ chạy lại. Câu SQL bên trái lấy top 10 sản phẩm theo số lượng từ các dòng hàng hợp lệ, rút gọn từ file `f7_queries.sql`. Lệnh `make sql` chạy kiểu truy vấn này cho bất kỳ khoảng thời gian nào trong quá khứ, đọc từ Parquet trên HDFS.

**Stream** xử lý sự kiện không giới hạn (unbounded), đến liên tục; độ trễ mili giây đến giây. Cái khó nằm ở state, dữ liệu đến muộn, và đảm bảo exactly-once, tức mỗi sự kiện được tính đúng một lần. Đoạn code bên phải là `readStream` từ Kafka. Con số trên dashboard nhích lên theo mỗi micro-batch 5 giây.

Ý tưởng của **Structured Streaming**: viết query streaming giống hệt query batch, Spark tự chạy nó theo kiểu tăng dần. Mặc định nó dùng engine micro-batch; tài liệu Spark nói engine này đạt "độ trễ đầu-cuối thấp tới 100 mili giây và đảm bảo chịu lỗi exactly-once", nhờ checkpoint và write-ahead log. Các khái niệm chính: cửa sổ theo event time, tức giờ sự kiện xảy ra chứ không phải giờ xử lý; watermark; output mode (append, update, complete); và vị trí checkpoint.

Số đo thật của mình ở 500 sự kiện mỗi giây: từ `sent_at` đến lúc commit vào PostgreSQL, **p50 là 7,6 giây, p95 là 11,6 giây**. p50 là trung vị, p95 nghĩa là 95% sự kiện nhanh hơn mức đó.

**Ý chính cần nhấn:**

- Batch: dữ liệu có giới hạn, dễ chạy lại. Stream: không giới hạn, phải lo state, dữ liệu muộn, exactly-once.
- Structured Streaming: viết như batch, Spark chạy tăng dần.
- Đo thật: p50 7,6 s, p95 11,6 s ở 500 sự kiện/giây.

**Chuyển tiếp:** Cả hai nhịp đều chạy trên cùng một engine: Apache Spark. Một slide về Spark.

<a id="slide-26"></a>

### Slide 26 · Apache Spark in one slide — Apache Spark trong một slide

*≈ 2 phút*

**Lời nói:**

Spark là engine phân tán cho xử lý dữ liệu lớn, có API cho Python (PySpark), Scala, Java, SQL và R.

Ba vai trong một ứng dụng Spark. **Driver** chạy hàm `main()` của chương trình, ở đây là bên trong container `spark-master` qua `spark-submit`; driver lập kế hoạch và gửi task, tức các đơn vị công việc nhỏ. **Cluster manager** cấp phát tài nguyên; ở đây là Spark standalone master, ngoài ra còn có YARN hay Kubernetes. **Executor** là các tiến trình thực sự chạy task, nằm trên 2 worker, mỗi worker 3 lõi và 3 GB; job streaming chiếm 2 lõi.

Nếu cần hình ảnh dễ nhớ: một bếp nhà hàng. Driver là bếp trưởng: đọc đơn, chia việc. Cluster manager là quản lý nhà hàng: cấp cho bếp trưởng bao nhiêu đầu bếp, bao nhiêu bếp. Executor là các đầu bếp: nấu đúng phần được giao.

Bốn lớp API. **RDD** là lớp gốc, cấp thấp, bất biến và chia partition, dựng lại được từ lineage, tức chuỗi phép biến đổi đã tạo ra nó; giờ hiếm khi viết trực tiếp. **DataFrame** là bảng phân tán có cột có kiểu, được trình tối ưu Catalyst tối ưu; đây là API nên dùng. **Spark SQL** chạy SQL thẳng trên DataFrame và bảng, cùng một engine. **Structured Streaming** là xử lý luồng xây trên chính engine Spark SQL.

Về phiên bản: Spark 4.x bật ANSI SQL mặc định, cần Java 17, có kiểu VARIANT và Spark Connect (client mỏng). Spark 4.0 ra ngày 23/5/2025: ép kiểu sai và chia cho 0 giờ báo lỗi thay vì trả NULL, và có thêm `transformWithState`. Spark 4.1 ra ngày 16/12/2025, thêm Spark Declarative Pipelines và Real-time Mode cho Structured Streaming. Trang tin của Apache Spark liệt kê 4.3.0 (30/10/2026) là bản mới nhất. Project ghim 3.5.6 với Java 17 và Python 3.11; jar connector Kafka được cài sẵn trong image (`spark-sql-kafka-0-10_2.12-3.5.6`, `kafka-clients 3.4.1`). Giao diện web: master ở cổng 8080 (máy host 26080), ứng dụng đầu tiên ở 4040 (máy host 26040).

**Ý chính cần nhấn:**

- Driver lập kế hoạch, cluster manager cấp tài nguyên, executor chạy task.
- Cụm của project: 2 worker × 3 lõi, 3 GB; streaming giữ 2 lõi.
- Dùng DataFrame/SQL; RDD hiếm khi viết tay.
- Dòng hiện tại 4.x; project ghim 3.5.6.

**Chuyển tiếp:** Biết Spark là gì rồi; cụ thể nó làm gì trong pipeline của mình?

<a id="slide-27"></a>

### Slide 27 · What Spark does in our pipeline — Spark làm gì trong pipeline của chúng ta

*≈ 2 phút*

**Lời nói:**

Kafka vận chuyển dữ liệu, HDFS và PostgreSQL cất giữ; còn Spark là nơi sự kiện thô trở thành dữ liệu sạch và con số kinh doanh. Chuỗi trên slide vẽ thẳng hàng cho gọn, nhưng lưu ý: Spark ghi **cả** HDFS lẫn PostgreSQL trong cùng một lần xử lý; PostgreSQL không nạp lại từ HDFS.

**Làm sạch và kiểm tra**: ép kiểu và chuẩn hóa trường bẩn, ví dụ " p001 " thành `P001`, "2" thành số 2. Bản ghi không sửa được thì vào vùng cách ly kèm lý do. `event_id` trùng và sự kiện muộn quá watermark 10 phút thì bị loại.

**Micro-batch mỗi 5 giây**: đây là engine mặc định của Structured Streaming. Mỗi trigger, `processingTime='5 seconds'`, xử lý các offset mới như một batch nhỏ, tối đa 50.000 offset mỗi trigger (`maxOffsetsPerTrigger`). Spark gắn cho mỗi dòng phút của nó (`window_start`); số lượng và doanh thu theo phút × sản phẩm được cộng ngay trong transaction PostgreSQL, chỉ từ những dòng mới được chèn. Checkpoint cho phép khởi động lại mà không mất và không đếm đôi.

**Phân tích theo batch**: đọc lại Parquet sạch để chạy báo cáo Spark SQL (`make report`, `make sql`), luật kết hợp FP-Growth (`make rules`), đối chiếu streaming với batch (`make reconcile`) và gộp file nhỏ (`make compact`).

Nói thẳng: đây là streaming kiểu micro-batch, không phải xử lý từng sự kiện; độ trễ đo được p50 7,6 giây, p95 11,6 giây. Muốn xử lý từng sự kiện thì có continuous mode (còn experimental) của Spark, Real-time Mode của Spark 4.1, hoặc engine như Flink, Kafka Streams. Job streaming giữ 2 trong 6 lõi của cụm cho đến khi dừng.

**Ý chính cần nhấn:**

- Một engine, một bộ định nghĩa nghiệp vụ (`spark-apps/common`): streaming, SQL và ML tính doanh thu y như nhau.
- Ghi idempotent (`ON CONFLICT`) + checkpoint = replay an toàn; `make reconcile` kiểm số dashboard bằng tính lại batch.
- Micro-batch 5 s, tối đa 50.000 offset mỗi lần; không phải từng sự kiện.

**Chuyển tiếp:** Giờ zoom vào từng bước: Spark lấy dữ liệu từ Kafka như thế nào.

<a id="slide-28"></a>

### Slide 28 · How Spark reads from Kafka — Spark đọc Kafka như thế nào

*≈ 2,5 phút*

**Lời nói:**

Sáu bước, lặp lại ở mỗi trigger 5 giây. **Một**: driver hỏi Kafka offset mới nhất của từng partition của topic `ecommerce-events.<run_id>`, 3 partition. **Hai**: driver lập kế hoạch một khoảng offset cho mỗi partition, từ offset đã xử lý cuối cùng (lưu trong checkpoint) đến offset mới nhất, bị chặn bởi `maxOffsetsPerTrigger`: tổng 50.000 mỗi batch, chia cho các partition.

**Ba**: ghi kế hoạch trước. Các khoảng offset được ghi vào file checkpoint `offsets/<batch>` trên HDFS trước khi bắt đầu làm gì; đây là write-ahead log, tức "ghi ý định trước, làm sau". **Bốn**: mỗi partition Kafka thành một task. Mỗi task chạy trên một executor và kéo đúng khoảng của mình thẳng từ broker. Dòng đến có key, value (dạng byte), topic, partition, offset, timestamp; hàm `from_kafka` ép value thành chuỗi.

**Năm**: biến đổi, rồi `foreachBatch` ghi Parquet lên HDFS và một transaction PostgreSQL. `foreachBatch` là hàm Spark gọi cho mỗi micro-batch, nhận cả batch dưới dạng DataFrame. **Sáu**: đánh dấu xong bằng cách ghi `commits/<batch>`. Nếu khởi động lại, batch đã lên kế hoạch mà chưa commit sẽ chạy lại với đúng những khoảng offset đó; ghi idempotent (`ON CONFLICT`) làm việc này an toàn.

Câu chốt: **Spark kéo; Kafka không bao giờ đẩy sang Spark.** Checkpoint, chứ không phải consumer group của Kafka, là nguồn sự thật về những gì đã đọc. Spark dùng group id tự sinh và không commit offset, nên Kafka UI không thấy lag của nó; Control Center vì thế đọc thẳng checkpoint.

Vài chi tiết trong đoạn code: `startingOffsets` chỉ có tác dụng khi checkpoint còn mới tinh. `failOnDataLoss=false` nghĩa là nếu retention đã xóa mất offset thì bỏ qua thay vì làm job chết. Mỗi query, clean và invalid, chạy sáu bước này riêng với checkpoint riêng. Còn job batch `kafka_batch_ingest.py` dùng `spark.read` với `startingOffsets` và `endingOffsets` cụ thể, để đọc một khoảng có giới hạn. Code trên slide rút gọn từ `sales_streaming.py`.

**Ý chính cần nhấn:**

- Spark pull; driver lập kế hoạch, executor kéo dữ liệu, mỗi partition một task.
- `offsets/N` ghi trước, `commits/N` ghi sau: batch dở dang được chạy lại với cùng khoảng offset.
- Không có consumer group commit; checkpoint là nguồn sự thật.

**Thao tác:**

- Chỉ lần lượt sáu ô theo thứ tự 1 → 6. Nhấn vào ô 3 và ô 6: hai file checkpoint "kẹp" phần việc ở giữa.

**Chuyển tiếp:** Bước năm nói "ghi". Ghi thế nào để không bao giờ đếm đôi doanh thu? Slide sau.

<a id="slide-29"></a>

### Slide 29 · How each micro-batch is written — Mỗi micro-batch được ghi ra sao

*≈ 2,5 phút*

**Lời nói:**

**Bước 0, đã làm chưa?** Driver kiểm tra bảng `pipeline_batches`: nếu batch N đã có ở đó thì bỏ qua.

**Bước 1, HDFS trước.** Các executor ghi nối Parquet song song, phân vùng theo `run_id` và `event_date`, thêm hai cột `batch_id` và `ingested_at`.

**Bước 2, rồi một transaction PostgreSQL.** Driver gom batch về (`toPandas`), dùng `COPY` nạp vào một bảng tạm. Sau đó `INSERT … ON CONFLICT DO NOTHING` vào `order_lines`, `payments`, `session_events`. Bảng `sales_minute` chỉ cộng những dòng đơn `placed` mà mệnh đề `RETURNING` báo là mới chèn. Ghi batch N vào `pipeline_batches`. `COMMIT`. Transaction ở đây nghĩa là tất cả hoặc không gì cả: dashboard không bao giờ thấy nửa batch.

Bản ghi lỗi đi query riêng: Parquet vào thư mục `quarantine/` trên HDFS, cộng số đếm theo lý do vào bảng `invalid_counts`.

Ba lớp chống đếm đôi. **Lớp batch**: `pipeline_batches` bỏ qua batch chạy lại đã commit. **Lớp sự kiện**: khóa chính `(run_id, event_id)` với `ON CONFLICT DO NOTHING`, không sự kiện nào được lưu hai lần. **Lớp tổng**: `sales_minute` chỉ cộng các dòng thật sự được chèn. Đoạn SQL trên slide rút gọn từ `MERGE_ORDER_LINES` trong `common/pg.py`: CTE `ins` chèn và trả về dòng mới, rồi upsert vào `sales_minute` với `units = s.units + EXCLUDED.units`.

Trường hợp xấu: job chết sau khi ghi Parquet nhưng trước khi commit PostgreSQL. Khi chạy lại, batch được ghi lên HDFS lần nữa, nên HDFS **có thể chứa bản trùng**. Vì vậy mọi job batch đọc HDFS đều khử trùng theo `event_id` (hàm `read_clean_events`), và `make reconcile` kiểm hai bên khớp nhau. Một giới hạn nữa: phần ghi PostgreSQL đi qua driver (`toPandas`); ổn với batch 5 giây tối đa 50.000 dòng, nhưng không mở rộng ngang được như phần ghi HDFS ở executor.

**Ý chính cần nhấn:**

- HDFS trước, rồi một transaction PostgreSQL: không bao giờ thấy nửa batch.
- Ba lớp chống đếm đôi: batch marker, khóa chính + ON CONFLICT, `sales_minute` chỉ cộng dòng mới.
- HDFS có thể trùng sau sự cố, nên đọc batch luôn dedup theo `event_id`.

**Chuyển tiếp:** Spark làm được những việc này. Nhưng trước Spark người ta dùng MapReduce; sao không dùng MapReduce?

<a id="slide-30"></a>

### Slide 30 · Why Spark, not MapReduce? — Vì sao Spark mà không phải MapReduce?

*≈ 1,5 phút*

**Lời nói:**

Cả hai đều chia việc ra nhiều máy và mang tính toán tới chỗ dữ liệu. Khác biệt cốt lõi: MapReduce ghi xuống đĩa sau mỗi bước; Spark giữ dữ liệu trung gian trong bộ nhớ và lập kế hoạch cho cả job.

Đi nhanh qua bảng. **Dữ liệu trung gian**: MapReduce ghi đĩa giữa mỗi map và reduce; Spark giữ trong RAM, chỉ tràn xuống đĩa (spill) khi cần. **Job nhiều bước**: MapReduce là chuỗi job rời, mỗi job đọc lại HDFS; Spark là một DAG, tức đồ thị các stage, được Catalyst tối ưu tổng thể. **Lặp nhiều vòng**: MapReduce mỗi vòng một lượt đĩa; Spark cache dữ liệu qua các vòng, rất quan trọng cho MLlib và FP-Growth. **Lập trình**: hàm map và reduce bằng Java, so với DataFrame, SQL, Python, Scala, R. **Streaming**: MapReduce chỉ có batch.

Công bằng mà nói, MapReduce có điểm mạnh: chạy được với rất ít RAM, hợp job batch rất lớn và đơn giản. Spark cần đủ bộ nhớ cho executor, thiếu thì tràn đĩa và chậm lại. Về chịu lỗi, MapReduce chạy lại task hỏng từ output trên đĩa; Spark tính lại partition bị mất từ lineage, và dùng checkpoint cho stream. Ý tưởng lineage đến từ bài báo RDD của Zaharia và cộng sự ở NSDI 2012; DataFrame và Catalyst ra đời sau.

Trong project: một engine Spark chạy cả job streaming 5 giây, báo cáo Spark SQL (`make sql`) và FP-Growth (`make rules`). Với MapReduce thì cần ba công cụ khác nhau, và vẫn không stream được. Lưu ý: đừng trích con số "nhanh hơn tới 100 lần" ngày xưa, vì mức tăng tốc phụ thuộc workload.

**Ý chính cần nhấn:**

- Cùng ý tưởng chia việc; Spark đổi RAM lấy ít lượt đọc ghi đĩa hơn.
- Spark: một DAG tối ưu, cache cho thuật toán lặp, có streaming.
- MapReduce vẫn đi kèm Hadoop, hợp job lớn, đơn giản, ít RAM; đừng quote "100×".

**Chuyển tiếp:** Cuối cùng của phần này: giá trị thực sự xuất hiện ở đâu?

<a id="slide-31"></a>

### Slide 31 · Where the value shows up — Giá trị xuất hiện ở đâu

*≈ 1,5 phút*

**Lời nói:**

Pipeline chỉ đáng tiền ở chỗ con người và hệ thống dùng dữ liệu đã tinh chế. Bốn chỗ.

**BI và dashboard**, chính là demo của mình: Streamlit + Plotly đọc PostgreSQL, làm mới mỗi 10 giây; có thẻ KPI, top 10 theo số lượng và theo doanh thu, xu hướng, tỷ trọng theo nhóm hàng, phễu. Ngoài thực tế thì là Power BI, Tableau, Looker, Superset, Metabase.

**Phân tích và báo cáo**: câu hỏi mô tả (chuyện gì đã xảy ra) và chẩn đoán (vì sao). `make report` xuất KPI ra CSV và JSON, đối chiếu với đáp án đúng mà bộ sinh lưu lại; `make reconcile` tính lại từ HDFS.

**Bán chéo, mua cùng nhau**: FP-Growth của Spark MLlib khai phá các giỏ hàng là đơn `placed` có ít nhất 2 sản phẩm. Ví dụ: "đơn có vợt cầu lông thường có cả ống cầu lông", kèm support, confidence, lift trong tab Mua cùng nhau. Support là tỷ lệ giỏ chứa cả cặp; confidence là trong các giỏ có vợt, bao nhiêu phần có ống cầu; lift lớn hơn 1 nghĩa là hai món đi cùng nhau nhiều hơn ngẫu nhiên. Cặp vợt và ống cầu là một trong 7 cặp mà bộ sinh cài sẵn; kịch bản demo trong README ghi lift khoảng 14.

**Machine learning và AI**: lake cung cấp dữ liệu huấn luyện từ silver và gold; stream cung cấp feature thời gian thực; ngày càng nhiều thứ đổ vào ứng dụng LLM và RAG. Ví dụ: dự báo nhu cầu từng sản phẩm từ nhiều tháng `sales_minute` để chuẩn bị hàng trước đợt khuyến mãi sau. Nói rõ: dự báo nhu cầu là ý tưởng, không nằm trong project.

**Ý chính cần nhấn:**

- Dashboard (demo), báo cáo, mua cùng nhau (FP-Growth), ML/AI.
- Cặp vợt + ống cầu là cặp cài sẵn, lift ≈ 14.
- Dự báo nhu cầu chỉ là ý tưởng, chưa làm.

**Chuyển tiếp:** Lý thuyết đủ rồi. Phần cuối: chạy thật từ đầu đến cuối.

---

<a id="sec-demo"></a>

## Phần 4 · End-to-End Demo — Demo đầu-cuối

<a id="slide-32"></a>

### Slide 32 · End-to-End Demo — Demo từ đầu đến cuối

*≈ 0,5 phút · slide mở phần*

**Lời nói:**

Phần cuối: phân tích bán hàng thương mại điện tử, từ một bộ sinh dữ liệu cửa hàng có seed đến một dashboard bán hàng chạy trực tiếp.

Mình sẽ đi theo thứ tự: bài toán nghiệp vụ, một đơn hàng đi qua pipeline, code sinh dữ liệu và code Spark, kiến trúc tổng thể, một phương án ELT, kết quả, và những gì phải đổi khi lên production.

**Ý chính cần nhấn:**

- Từ bộ sinh có seed đến dashboard trực tiếp.
- Mọi con số trong phần này là số thật của lần chạy e2e1.

**Thao tác:**

- Kiểm tra nhanh các tab đã mở sẵn theo checklist: dashboard http://localhost:26501 và Control Center http://127.0.0.1:26500, có một lần chạy `cc-` đang có dữ liệu.

**Chuyển tiếp:** Trước hết: cửa hàng muốn biết điều gì?

<a id="slide-33"></a>

### Slide 33 · What we analyse: e-commerce sales — Chúng ta phân tích gì: doanh số thương mại điện tử

*≈ 1,5 phút*

**Lời nói:**

Cửa hàng muốn biết cái gì bán chạy, cái gì mang tiền về, và khách rơi rụng ở bước nào, **ngay trong lúc khuyến mãi còn chạy**. Các câu hỏi: bán nhiều đơn vị nhất; doanh thu cao nhất, và lưu ý đây không phải cùng một danh sách; doanh thu và số đơn theo thời gian; tỷ trọng theo nhóm hàng; tỷ lệ rời bỏ trong phễu; và các món hay mua cùng nhau.

Định nghĩa phải chốt trước. **Đơn hợp lệ** là sự kiện `order` có status `placed`; đơn `cancelled` bị loại. **Doanh thu gộp** là tổng số lượng × đơn giá trên các dòng hợp lệ. **Doanh thu thuần** là gộp trừ giảm giá, và là mặc định trên dashboard. **AOV**, giá trị đơn trung bình, là doanh thu thuần chia số đơn hợp lệ. **Phễu** đếm theo phiên, một cách nghiêm ngặt: xem → giỏ → checkout → đã thanh toán; một phiên chỉ được tính ở một bước nếu đã qua mọi bước trước đó.

Bảng bên phải là test E1, tính tay. O1: A 2 × 100.000 cộng B 1 × 50.000, placed. O2: A 1 × 100.000 cộng C 1 × 200.000, placed. O3: C 10 × 200.000, cancelled. Kết quả: A 3 sản phẩm, 300.000; C 1 sản phẩm, 200.000; B 1 sản phẩm, 50.000. Tổng 550.000, 2 đơn hợp lệ, AOV 275.000. Nếu lỡ tính cả đơn hủy O3 thì C đứng đầu cả hai bảng xếp hạng.

Các định nghĩa này nằm đúng một chỗ, `spark-apps/common/metrics.py`, và được lặp lại trong SQL của dashboard; `make reconcile` kiểm hai bên cho cùng kết quả. Chuyện bên lề, nếu có thời gian: tài liệu yêu cầu ghi rằng trong ví dụ này C dẫn đầu doanh thu. Không đúng: A 300.000 so với C 200.000. Đó chính là lý do test phải tính tay.

**Ý chính cần nhấn:**

- Top theo số lượng ≠ top theo doanh thu.
- Đơn hợp lệ = `placed`; doanh thu thuần là mặc định; phễu đếm theo phiên, nghiêm ngặt.
- E1: A dẫn đầu cả hai bảng; tính nhầm đơn hủy thì C lên đầu.

**Thao tác:**

- Đố nhanh trước khi nói đáp án E1: "Với ba đơn O1, O2, O3 trên slide, sản phẩm nào dẫn đầu doanh thu?" Chờ vài giây.

**Chuyển tiếp:** Có định nghĩa rồi; giờ theo dấu đúng một đơn hàng đi qua cả pipeline.

<a id="slide-34"></a>

### Slide 34 · Follow one order event — Theo dấu một sự kiện đặt hàng

*≈ 2,5 phút · tương tác: stepper*

**Thao tác:**

1. Slide mở ở bước 1/5 (Generator). Dùng nút "Next stage →" hoặc bấm thẳng tên từng chặng: Generator → Kafka → Spark → Storage → Dashboard.
2. Generator: chỉ vào "ORDER", "  p023 ", "2", "220000", "Placed".
3. Kafka: chỉ partition 0, offset 890, key là session_id.
4. Spark: chỉ từng dòng chuyển đổi, dòng "14 checks: all passed", phép tính net_revenue và "micro-batch 2".
5. Storage: chỉ đường dẫn HDFS, dòng order_lines, và dòng sales_minute "+2, +440000".
6. Dashboard: chỉ top 10, xu hướng phút 00:18, tỷ trọng Gia dụng, và độ trễ p50.
7. Lưu ý: sau khi bấm nút trong stepper, nút vẫn giữ focus nên phím mũi tên không chuyển slide. Bấm ra vùng trống của slide trước rồi mới dùng mũi tên.

**Lời nói:**

Mình theo đúng một sự kiện: một đơn 2 bình giữ nhiệt, mã P023. **Chặng 1, Generator**: bộ sinh mô phỏng một phiên mua sắm. Đơn này dính nhiễu "dirty format" cài sẵn: loại sự kiện viết hoa, mã sản phẩm có khoảng trắng, số gửi dưới dạng chuỗi.

**Chặng 2, Kafka**: topic `ecommerce-events.e2e1`, partition 0, offset 890, key là `session_id`. Gửi với `acks=all` và idempotence, tức producer chờ broker xác nhận đầy đủ và không tạo bản trùng khi gửi lại. Key `session_id` giữ cả phiên trong một partition, đúng thứ tự. Kafka giữ 168 giờ.

**Chặng 3, Spark**, micro-batch số 2: `ORDER` thành `order`; "  p023 " thành `P023`, nối danh mục được tên "Bình giữ nhiệt 500ml", nhóm "Gia dụng"; "2" thành 2; "220000" thành 220000.00; `Placed` thành `placed`. Qua cả 14 bước kiểm tra. `net_revenue` = 2 × 220000.00 − 0.00 = 440000.00. `window_start` là 00:18:00. Đồng thời bỏ `event_id` trùng trong phạm vi watermark 10 phút.

**Chặng 4, Storage**: một lần `foreachBatch` ghi nối Parquet lên HDFS dưới `…/clean/events/run_id=e2e1/event_date=2026-12-01/`, rồi một transaction PostgreSQL chèn dòng `order_lines` (P023, số lượng 2, gộp và thuần đều 440000.00, placed, batch_id 2) với `ON CONFLICT DO NOTHING`, và chỉ cộng dòng mới vào `sales_minute`: ô (00:18, P023) được +2 sản phẩm, +440.000.

**Chặng 5, Dashboard**: Streamlit đọc PostgreSQL, tab Tổng quan làm mới mỗi 10 giây. Trong vài giây, đơn này xuất hiện ở top sản phẩm (+2 sản phẩm, +440.000), ở xu hướng doanh thu (phút 00:18 tăng 440.000) và ở tỷ trọng nhóm Gia dụng. Tab Kỹ thuật hiện độ trễ p50 7,6 giây; lưu ý đó là p50 của cả lần chạy, không phải độ trễ riêng của sự kiện này.

Mọi thứ trên slide đều thật, của lần chạy e2e1: sự kiện thô, topic, partition 0 và offset 890 (Spark lưu thành `kafka_partition`, `kafka_offset` trong Parquet sạch), dòng PostgreSQL, và micro-batch 2. Một điểm để nhắc: dừng job Spark, khởi động lại trên cùng checkpoint, tổng số không đổi.

**Ý chính cần nhấn:**

- Một sự kiện thật đi qua 5 chặng; truy ngược được từ Parquet về Kafka.
- Dữ liệu bẩn được sửa, không bị loại.
- +2 sản phẩm, +440.000 xuất hiện trên dashboard trong vài giây.

**Chuyển tiếp:** Đó là một sự kiện. Giờ xem cả 63.706 sự kiện được sinh ra và gửi đi thế nào.

<a id="slide-35"></a>

### Slide 35 · Generate and produce the events — Sinh và gửi sự kiện

*≈ 1,5 phút*

**Lời nói:**

Bên trái là kịch bản, đã rút gọn: một ngày mua sắm thu ngắn. 30 phiên mỗi phút; ba pha: bình thường từ phút 0 đến 90, **khuyến mãi** từ phút 90 đến 150 (lưu lượng ×2,5, tỷ lệ chuyển đổi ×1,3, giảm giá 20%), rồi bình thường từ 150 đến 240. Phễu: 30% thêm giỏ, 55% sang checkout, 75% đặt hàng, 90% thanh toán thành công. Nhiễu: 2% trùng, 2% muộn từ 2 đến 25 phút, 0,5% JSON hỏng, 3% sai định dạng. Theo README, với `make demo` ở 200 bản ghi mỗi giây, khoảng 5 phút thật bao trùm khoảng 4 giờ mô phỏng.

Bên phải là `KafkaSink`, cũng rút gọn: tạo topic 3 partition nếu chưa có; cấu hình producer `linger.ms` 20, tức chờ tối đa 20 mili giây để gom thành lô, `batch.num.messages` 2000, `acks` all, `enable.idempotence` true. Hàm `send` gửi với key là `session_id`, value là JSON; nếu hàng đợi cục bộ đầy (`BufferError`) thì chờ một chút rồi thử lại.

Không có agent ở giữa: bộ sinh chính là Kafka producer. Lần chạy e2e1 gửi 63.706 sự kiện, **0 lỗi giao nhận**.

Thêm vài chi tiết: seed mặc định 42; cùng seed, cùng kịch bản, cùng thời điểm bắt đầu thì ra đúng cùng chuỗi sự kiện, kể cả `event_id`; và bộ sinh lưu đáp án đúng vào một manifest cho mỗi lần chạy. Có 60 sản phẩm trong 6 nhóm, 7 cặp hay mua cùng nhau được cài sẵn. `acks=all` cộng idempotence giúp producer không mất và không nhân đôi bản ghi khi gửi lại; còn 2% bản trùng là nhiễu có chủ đích, gửi thành các bản ghi riêng.

**Ý chính cần nhấn:**

- Kịch bản: bình thường → khuyến mãi 60 phút (×2,5) → bình thường.
- Producer an toàn: acks=all + idempotence; e2e1: 63.706 sự kiện, 0 lỗi.
- Tái lập được: cùng seed → cùng sự kiện; đáp án đúng nằm trong manifest.

**Thao tác:**

- Tùy chọn: chuyển sang Control Center (http://127.0.0.1:26500), khối "Bộ sinh JSON", gửi thêm +100 sự kiện cho lần chạy `cc-` và chỉ "Trong Kafka" tăng lên. Hoặc nhắc lệnh terminal `make send RUN_ID=<run> RATE=200`.

**Chuyển tiếp:** Sự kiện đã vào Kafka; giờ xem đoạn code Spark xử lý chúng.

<a id="slide-36"></a>

### Slide 36 · Spark: clean, dedupe, write idempotently — Spark: làm sạch, khử trùng, ghi idempotent

*≈ 1,5 phút*

**Lời nói:**

Đây là bản rút gọn của `sales_streaming.py`, đã bỏ phần đọc tham số, listener và nạp danh mục; đường dẫn lấy từ `common/config.py`. Đọc bốn ô bên phải.

**Đọc Kafka**: mỗi dòng có `key`, `value` (nhị phân), `topic`, `partition`, `offset`, `timestamp`. Giữ `value` thành `raw_value`, parse mọi trường dưới dạng chuỗi rồi mới ép kiểu; nhờ vậy dữ liệu bẩn được sửa thay vì bị mất.

**Watermark 10 phút + khử trùng**: sự kiện cũ hơn event_time lớn nhất trừ 10 phút bị loại, 179 bản trong e2e1; `event_id` lặp lại trong phạm vi đó bị bỏ, 1.240 bản. Hàm `dropDuplicatesWithinWatermark` cần Spark 3.5 trở lên.

**Sink foreachBatch idempotent**: một transaction PostgreSQL, `INSERT … ON CONFLICT DO NOTHING RETURNING` nuôi phép upsert vào `sales_minute`; marker trong `pipeline_batches` bỏ qua batch chạy lại. Bản thân `foreachBatch` chỉ đảm bảo at-least-once, tức ít nhất một lần, có thể lặp; chính merge idempotent cộng batch marker mới giữ PostgreSQL chính xác. Còn phía HDFS, sự cố giữa lúc ghi Parquet và lúc commit PostgreSQL có thể lặp dòng, nên mọi job batch đọc HDFS đều dedup theo `event_id`.

**Khởi động lại an toàn**: mỗi query giữ offset Kafka trong checkpoint HDFS riêng. Restart cộng phát lại toàn bộ: tổng không đổi. Thêm nữa, một `StreamingQueryListener` ghi số dòng, độ trễ so với Kafka (`maxOffsetsBehindLatest`), watermark và số bản trùng bị bỏ vào bảng `stream_progress`; tab Kỹ thuật của dashboard đọc từ đó.

**Ý chính cần nhấn:**

- Parse dạng chuỗi rồi ép kiểu: sửa được dữ liệu bẩn.
- Watermark 10 phút: 179 muộn bị loại, 1.240 trùng bị bỏ.
- foreachBatch là at-least-once; merge idempotent + batch marker mới cho kết quả chính xác.

**Chuyển tiếp:** Ghép tất cả các mảnh lại: đây là kiến trúc tổng thể.

<a id="slide-37"></a>

### Slide 37 · The overall architecture — Kiến trúc tổng thể

*≈ 2 phút*

**Lời nói:**

Trên cùng là **Control Center**, cổng 26500: bật các nguồn, khởi động và dừng job, và quan sát Kafka, Spark, HDFS, PostgreSQL trực tiếp. Mỗi nút trên bản đồ của nó đọc số liệu thật của dịch vụ và tự làm mới mỗi 5 giây. Nó chỉ điều khiển các lần chạy do nó tạo ra, có tiền tố `cc-`; lần chạy khác thì chỉ xem.

**Nguồn** có ba loại: bộ sinh có seed; JSON lines tùy chỉnh, dán hoặc tải lên; và database cửa hàng qua **polling CDC**. Bảng nguồn `shop_src.orders` và `order_items` nằm ngay trong cùng instance PostgreSQL cho tiện demo; connector quét `(updated_at, order_id)` mỗi giây. Nó không phải Debezium và không thấy được lệnh xóa. Sự kiện CDC dùng giờ thật, nên dùng một lần chạy riêng cho nó. Tất cả vào **Kafka**: mỗi lần chạy một topic, 3 partition. Rồi **Spark Structured Streaming**, micro-batch 5 giây, với hai query `clean` và `invalid`. Dòng nhỏ trong ô Spark: hoặc chạy có giới hạn bằng `kafka_batch_ingest.py`, đọc một khoảng offset Kafka, cùng đường ghi; job này không có watermark nên sự kiện muộn vẫn được tính.

Sau Spark là **chỗ rẽ nhánh**, và đây là ý quan trọng nhất của slide: **một lần xử lý của Spark ghi cả HDFS lẫn PostgreSQL**. Mỗi micro-batch vào HDFS trước, rồi vào đúng một transaction PostgreSQL, như slide 29 đã nói. **PostgreSQL không bao giờ được nạp từ HDFS.** Nhánh PostgreSQL giữ các bảng phục vụ, cộng `invalid_counts` của query invalid; dashboard Streamlit đọc PostgreSQL, làm mới mỗi 10 giây.

Nhánh HDFS giữ Parquet sạch (ghi trước), vùng cách ly và checkpoint. Từ đó **Spark batch** đọc lại: `make report`, `rules`, `sql`, `reconcile`, `compact`; đầu ra là báo cáo KPI, luật FP-Growth và các phép đối chiếu.

Năm vai tóm lại: **Kafka tách rời** và cho phát lại; **Spark làm sạch** và ghi cả hai kho trong một lần; **HDFS giữ lịch sử** để batch tính lại; **PostgreSQL phục vụ** dashboard; **các job batch** làm báo cáo, khai phá luật và kiểm tra luồng stream.

**Ý chính cần nhấn:**

- Một lần Spark ghi cả HDFS và PostgreSQL; PostgreSQL KHÔNG nạp từ HDFS.
- Dashboard đọc PostgreSQL trong vài giây; batch đọc lại HDFS để báo cáo, khai phá luật và kiểm stream.
- Ba loại nguồn: bộ sinh, JSON tùy chỉnh, polling CDC (không phải Debezium, không thấy delete).
- Control Center (26500): điều khiển và quan sát trực tiếp, chỉ điều khiển run `cc-`.

**Thao tác:**

- Chỉ dải Control Center trên cùng trước, rồi đi từ trái sang phải: Sources → Kafka → Spark, dừng ở chỗ rẽ hai nhánh.
- Chỉ nhánh PostgreSQL → Dashboard, rồi nhánh HDFS → Spark batch → Consumption.
- Tùy chọn (khoảng 30 giây): chuyển sang http://127.0.0.1:26500 cho thấy bản đồ pipeline: Bộ sinh / Nguồn DB → Kafka → Spark → HDFS + PostgreSQL, hạt chạy trên các cạnh theo tốc độ đo được.

**Chuyển tiếp:** Kiến trúc này là ETL. Thử hỏi: nếu làm theo kiểu ELT thì cùng pipeline sẽ trông thế nào?

<a id="slide-38"></a>

### Slide 38 · Another way: the same pipeline as ELT — Một cách khác: cùng pipeline nhưng theo kiểu ELT

*≈ 1,5 phút*

**Lời nói:**

Slide này nối lại hai slide trước: slide 24 về ETL và ELT, và slide 19 về bronze, silver, gold. Hàng trên là **hôm nay, ETL, đã xây**: Kafka → Spark làm sạch, kiểm tra, tổng hợp → Parquet sạch trên HDFS cộng PostgreSQL → dashboard.

Hàng dưới là **phương án ELT, chưa xây**: Kafka → nạp JSON thô nguyên trạng thành tầng bronze, phân vùng theo ngày, bằng một sink connector hoặc một job Spark nhỏ → biến đổi ngay tại chỗ bằng SQL, Spark SQL hoặc dbt: silver là dữ liệu có kiểu, đã kiểm tra, đã khử trùng → gold là `sales_minute` và top sản phẩm → dashboard đọc gold.

So sánh từng mặt. **Giữ raw**: hôm nay raw chỉ còn trong Kafka 7 ngày cộng vùng cách ly; ELT giữ toàn bộ lịch sử thô để xử lý lại. **Logic nằm ở đâu**: hôm nay là code Python và Spark; ELT là các model SQL, ví dụ dbt, mà analyst đọc và sửa được. **Độ trễ**: hôm nay vài giây, vì Spark ghi thẳng vào bảng phục vụ; ELT thêm một tầng và SQL chạy theo lịch, nên thường vài phút, trừ khi cũng stream. **Lưu trữ**: hôm nay tốn ít hơn; ELT giữ ba bản: raw, silver và gold.

Câu chốt: ETL đưa con số lên dashboard trong vài giây; ELT giữ mọi thứ ở dạng thô và chuyển logic sang SQL, nên sau này đổi ý vẫn được. Nói rõ: phương án này **chưa được hiện thực**. Bản ELT thật sẽ thêm một landing zone cho bronze cạnh vùng dữ liệu sạch hiện tại, chỉ giữ job Spark để nạp, và chuyển làm sạch, khử trùng, tổng hợp sang Spark SQL hoặc dbt trên bảng Delta hoặc Iceberg. Thực tế hay gặp nhất là lai: KPI thời gian thực chạy kiểu ETL như hôm nay, còn raw thì vẫn được đổ xuống kho cho mọi nhu cầu khác.

**Ý chính cần nhấn:**

- Hôm nay: ETL, nhanh (vài giây), raw chỉ giữ 7 ngày.
- ELT: giữ toàn bộ raw, logic là SQL, chậm hơn (vài phút), tốn chỗ hơn.
- Chưa xây; thực tế thường lai: stream KPI kiểu ETL + đổ raw xuống kho.

**Chuyển tiếp:** Quay lại hệ thống đã xây: nó có thật sự chạy đúng không?

<a id="slide-39"></a>

### Slide 39 · Did it work? Run e2e1 — Có chạy đúng không? Lần chạy e2e1

*≈ 1,5 phút*

**Lời nói:**

Tám dòng kiểm tra, tất cả của lần chạy e2e1, 500 sự kiện mỗi giây trên máy phát triển. **Giao nhận**: 63.706 sự kiện gửi vào Kafka, 0 lỗi. **Làm sạch**: 1.240 trùng, 302 lỗi, 179 muộn, còn 61.985 dòng sạch, khớp chính xác.

**Độ chính xác**: 3.462 đơn hợp lệ so với 3.465 trong đáp án đúng; khoảng chênh chính là các sự kiện muộn bị watermark loại. **Độ trễ**: từ `sent_at` đến commit PostgreSQL, p50 7,6 giây, p95 11,6 giây. Con số này cần đo lại trên chính máy dùng để demo.

**Nhất quán**: `make reconcile` so sánh `sales_minute`, các tổng, top 10 theo số lượng, top 10 theo doanh thu và số sự kiện giữa PostgreSQL và một lần Spark batch trên HDFS: khớp 5/5. **Phục hồi**: khởi động lại trên cùng checkpoint và phát lại toàn bộ: tổng không đổi.

**Mua cùng nhau**: FP-Growth trên các giỏ placed tìm ra đủ 7 cặp cài sẵn, lift từ 7,7 đến 14,6; tham số minSupport 0,005, minConfidence 0,05, giỏ là các sản phẩm khác nhau trong một đơn placed có ít nhất 2 sản phẩm. **File nhỏ**: `make compact` gộp 100 file Parquet thành 1.

**Ý chính cần nhấn:**

- Mọi con số trên dashboard truy về được Kafka và đối chiếu được với đáp án đúng của bộ sinh.
- Chênh 3 đơn (3.462 vs 3.465) là do sự kiện muộn bị loại, có giải thích.
- Reconcile 5/5, replay không đổi tổng, 7/7 cặp được tìm thấy.

**Thao tác:**

- Tùy chọn: mở dashboard http://localhost:26501, tab Kỹ thuật, chỉ độ trễ p50/p95 và số "Đến muộn bị loại"; hoặc nhắc lệnh `make reconcile RUN_ID=<run>`.

**Chuyển tiếp:** Chạy đúng trên máy demo rồi. Nếu đưa lên production thật thì phải đổi gì?

<a id="slide-40"></a>

### Slide 40 · What production would change — Lên production sẽ thay đổi gì

*≈ 1,5 phút*

**Lời nói:**

Bảng so sánh demo với production. **Serialization**: JSON để đọc trên màn hình, lên production là Avro hoặc Protobuf với Schema Registry. **Kafka**: 1 broker, Confluent 7.5, tức Kafka 3.5 với ZooKeeper; production là ít nhất 3 broker chạy Kafka 4.x (KRaft), replication factor 3. **Xử lý**: Spark 3.5.6 standalone, 2 worker; production là Spark 4.x trên Kubernetes hoặc YARN.

**Lưu trữ**: Parquet thường trên HDFS với 1 DataNode; production là bảng Iceberg hoặc Delta trên object storage. **Phục vụ**: PostgreSQL 16 sau dashboard; production là warehouse hoặc kho OLAP. **Nguồn**: bộ sinh tổng hợp có seed; production là clickstream thật, CDC từ database đơn hàng, webhook thanh toán.

"Show, don't tell": bốn thứ mình có thể cho xem ngay: Spark UI (cổng 4040, máy host 26040); file offset trong checkpoint trên HDFS; khởi động lại và phát lại mà tổng không đổi; và `make reconcile` khớp 5/5.

Vài lưu ý: code trên các slide là bản rút gọn từ project, không đầy đủ. Đảm bảo exactly-once của Structured Streaming chỉ đúng khi nguồn phát lại được và sink idempotent hoặc có transaction. Connector Kafka phải khớp phiên bản Spark và Scala, ở đây là `spark-sql-kafka-0-10_2.12-3.5.6`. Và trước buổi seminar nên kiểm lại trang release: tính đến cuối 2026, Kafka 4.4 và Spark 4.3.0 được ghi nhận là dòng mới nhất.

**Ý chính cần nhấn:**

- Demo cố ý đơn giản: 1 broker, 1 DataNode, JSON, standalone.
- Production: Avro/Protobuf + Registry, Kafka 4.x KRaft ≥ 3 broker, Spark 4.x trên K8s/YARN, Iceberg/Delta trên object storage.
- Exactly-once cần nguồn replay được + sink idempotent/transactional.

**Thao tác:**

- Spark UI: http://localhost:26040 (cổng 4040 trong container), tab Structured Streaming.
- Checkpoint: HDFS NameNode UI http://localhost:26870, mục duyệt file system, mở `/checkpoints/ecommerce/<run_id>/clean/offsets/` và đọc file batch mới nhất.
- Restart: `make restart-stream RUN_ID=<run>` rồi `make reconcile RUN_ID=<run>`. Phát lại toàn bộ (`make replay`) tốn thời gian; nếu thiếu giờ thì chỉ nêu kết quả đã kiểm của e2e1.

**Chuyển tiếp:** Hết phần nội dung. Mình dừng lại ở một câu hỏi dành cho mọi người.

---

<a id="sec-close"></a>

## Kết thúc

<a id="slide-41"></a>

### Slide 41 · Questions? — Hỏi đáp

*≈ 1 phút*

**Lời nói:**

Câu hỏi mình muốn để lại: **câu hỏi bán hàng nào mà team của bạn muốn có câu trả lời trong vài giây, thay vì sáng hôm sau?**

Ba điều mang về. **Thu thập mà không gắn chặt**: producer và Kafka tách nguồn khỏi xử lý, hấp thụ đợt tăng vọt như khuyến mãi, và cho phát lại. **Giữ dữ liệu thô**: bronze cho phép chạy lại xử lý; sink idempotent làm việc chạy lại an toàn. **Tinh chế hướng tới giá trị**: Spark làm sạch, khử trùng, tổng hợp; dashboard, báo cáo và luật mua cùng nhau đưa kết quả vào sử dụng.

Cảm ơn mọi người đã nghe. Giờ mình mở phần hỏi đáp.

**Ý chính cần nhấn:**

- Collect without coupling; keep the raw data; refine toward value.
- Câu hỏi khép lại: điều gì cần biết trong vài giây thay vì sáng hôm sau.

**Thao tác:**

- Để slide này trên màn hình suốt phần hỏi đáp. Câu hỏi hay gặp và đáp án: xem Phụ lục A.

**Chuyển tiếp:** Mở hỏi đáp (dùng Phụ lục A).

---

<a id="phu-luc-a"></a>

## Phụ lục A · Câu hỏi thường gặp

### A1. Offset "0 – n" nghĩa là gì?

Offset trong mỗi partition bắt đầu từ 0 và tăng dần 1, 2, 3… Khi nói "end offset là n" (Kafka gọi là log end offset), n là **vị trí sẽ được ghi tiếp theo**, chưa có bản ghi nào ở đó. Bản ghi cuối cùng nằm ở **n − 1**.

Vì vậy khoảng offset được hiểu là **nửa mở [start, end)**: lấy start, không lấy end, và số bản ghi = end − start. Ví dụ thật: checkpoint cuối của e2e1 ghi offset kế tiếp của partition 0 là 42.255, tức partition 0 có các bản ghi từ 0 đến 42.254. Các khoảng mà Spark lập kế hoạch trong `offsets/N` cũng theo quy ước này.

Cẩn thận khi đọc Control Center: README ghi rằng khối Kafka hiển thị khoảng offset **bao gồm cả hai đầu** kèm số bản ghi, tức dạng "start – (end − 1)". Còn nếu retention đã xóa segment cũ thì offset đầu tiên còn lại sẽ lớn hơn 0.

### A2. Mỗi partition có cố định n ô không?

Không. Partition là một **log chỉ ghi thêm (append-only)**, được chia thành nhiều file nối tiếp gọi là segment. Nó dài ra bao nhiêu chỉ bị giới hạn bởi dung lượng đĩa và retention: ở project này là 7 ngày (`log.retention.hours` 168), còn `log.retention.bytes` là −1, tức không giới hạn theo dung lượng.

Khi hết hạn, Kafka xóa nguyên segment cũ ở đầu log; offset đầu tiên còn lại tăng lên, nhưng **offset không bao giờ được dùng lại**: bản ghi mới luôn nhận số kế tiếp.

Khác hẳn ring buffer: ring buffer có số ô cố định, ghi đè ô cũ nhất và chỉ số quay vòng. Kafka không quay vòng và không ghi đè. Các "ô trống phía sau" trên Control Center chỉ là hình minh họa chỗ sẽ ghi tiếp, không phải ô được cấp sẵn.

### A3. Spark ở đây là micro-batch hay streaming?

Cả hai, ở hai tầng khác nhau: **streaming là mô hình lập trình**, còn **micro-batch là cách thực thi**. Ta viết một query trên luồng không giới hạn; Spark chạy nó thành từng mẻ nhỏ.

Cụ thể: trigger 5 giây (`processingTime`), mỗi mẻ tối đa 50.000 offset (`maxOffsetsPerTrigger`). Độ trễ đo được ở 500 sự kiện/giây, từ `sent_at` đến commit PostgreSQL: p50 7,6 s, p95 11,6 s.

Nếu cần xử lý từng sự kiện: continuous mode của Spark (experimental), Real-time Mode của Spark 4.1, hoặc engine khác như Flink, Kafka Streams.

### A4. Spark đọc Kafka như thế nào?

Spark **kéo (pull)**; Kafka không đẩy sang Spark. Ở mỗi trigger, driver hỏi Kafka offset mới nhất của từng partition, lập kế hoạch một khoảng offset cho mỗi partition (bắt đầu từ vị trí trong checkpoint, tổng không quá 50.000), rồi **ghi kế hoạch vào `offsets/N` trong checkpoint trên HDFS trước**.

Sau đó mỗi partition Kafka thành một task trên executor, kéo đúng khoảng của mình từ broker. Khi `foreachBatch` ghi xong, Spark mới ghi `commits/N`. Nếu chết giữa chừng, batch đã có `offsets/N` mà chưa có `commits/N` sẽ chạy lại với đúng khoảng đó.

Không có commit offset vào consumer group: Spark dùng group id tự sinh, nên `kafka-consumer-groups --list` rỗng và Kafka UI không thấy lag. **Checkpoint là nguồn sự thật**; Control Center đọc vị trí từ checkpoint qua WebHDFS. `startingOffsets=earliest` chỉ có tác dụng với checkpoint mới; `failOnDataLoss=false` bỏ qua offset đã bị retention xóa thay vì làm job chết. Mỗi query (clean, invalid) có checkpoint riêng.

### A5. Mỗi batch được ghi ra sao?

Thứ tự: kiểm tra `pipeline_batches` (batch đã commit thì bỏ qua) → **ghi Parquet lên HDFS trước** (executor ghi song song) → **một transaction PostgreSQL**: `COPY` vào bảng tạm, chèn `order_lines` / `payments` / `session_events`, cộng `sales_minute`, ghi `pipeline_batches`, `COMMIT`.

Ba lớp chống đếm đôi: (1) `pipeline_batches` theo `(run_id, query_name, batch_id)`; (2) khóa chính `(run_id, event_id)` với `ON CONFLICT DO NOTHING`; (3) `sales_minute` chỉ cộng từ các dòng đơn `placed` **vừa được chèn mới** (mệnh đề `RETURNING`).

Điểm yếu đã biết: nếu job chết sau khi ghi Parquet mà trước khi commit PostgreSQL, lần chạy lại sẽ ghi Parquet lần nữa, nên **HDFS có thể có bản trùng**. Vì thế mọi job batch đọc HDFS qua `read_clean_events`, hàm này luôn dedup theo `event_id`; và `make reconcile` kiểm hai bên khớp. Query invalid ghi quarantine trên HDFS và đếm theo lý do vào `invalid_counts`.

### A6. Sao dùng HDFS mà không dùng object storage?

Lý do chính: **đề bài yêu cầu HDFS**. Nếu được chọn tự do, lake mới ngày nay thường dùng storage tương thích S3.

HDFS được: rename nguyên tử nên commit file và checkpoint streaming rẻ; độ trễ mỗi thao tác thấp, append rẻ; chạy on-premise không cần cloud, Spark đọc được block cục bộ.

HDFS mất: NameNode giữ mọi metadata trong RAM, nhiều file nhỏ là vấn đề; tính toán và lưu trữ gắn chặt; tự vận hành NameNode HA, DataNode, ổ đĩa; hệ sinh thái Hadoop cổ điển. Object storage ngược lại: mở rộng gần như vô hạn, trả theo GB, S3 API là chuẩn của Iceberg, Delta, Trino; nhưng không có rename nguyên tử (cần S3A committer) và mỗi lệnh là một HTTP request.

Muốn chuyển: đường dẫn `s3a://`, thư viện hadoop-aws, S3A committer, kho tự host như SeaweedFS hoặc Garage. Không chọn MinIO Community Edition vì đã ngừng bảo trì.

### A7. Sao dùng Spark mà không dùng MapReduce?

MapReduce ghi dữ liệu trung gian xuống đĩa sau mỗi bước, và job nhiều bước là một chuỗi job rời, mỗi job đọc lại HDFS. Spark giữ dữ liệu trung gian trong bộ nhớ, lập kế hoạch cả job thành một DAG được Catalyst tối ưu, và cache được dữ liệu cho thuật toán lặp như FP-Growth.

Spark có DataFrame, SQL, Python; MapReduce là hàm map/reduce bằng Java. Quan trọng nhất cho project: MapReduce **không stream được**. Một engine Spark chạy cả streaming 5 giây, Spark SQL và FP-Growth; với MapReduce sẽ cần ba công cụ.

MapReduce vẫn hợp với job batch rất lớn, đơn giản và cần ít RAM. Đừng trích con số "nhanh hơn 100 lần": mức tăng tốc tùy workload.

### A8. Driver, cluster manager và executor là gì?

Hình dung một bếp nhà hàng. **Driver** là bếp trưởng: chạy chương trình (`main()`), chia job thành stage và task, phân việc và theo dõi. **Cluster manager** là quản lý nhà hàng: quyết định cấp cho bếp trưởng bao nhiêu đầu bếp và bếp nấu. **Executor** là các đầu bếp: chạy task, giữ dữ liệu cache.

Trong project: driver chạy trong container `spark-master` qua `spark-submit`; cluster manager là Spark standalone master; cụm có 2 worker × 3 lõi (3 GB mỗi worker), tổng 6 lõi. Job streaming lấy 2 lõi (`STREAM_CORES=2` trong Makefile) và giữ chúng cho đến khi dừng; job batch mặc định lấy 4 lõi (`BATCH_CORES=4`). Vì vậy đừng để nhiều job streaming chạy cùng lúc.

### A9. HDFS lưu dữ liệu như thế nào?

**NameNode** giữ metadata: cây thư mục, file nào gồm những block nào, block nằm ở DataNode nào. **DataNode** giữ chính các block. File được cắt thành block lớn, điển hình 128 MB.

Mặc định mỗi block có 3 bản sao trên các DataNode khác nhau. Project này chỉ có 1 DataNode và đặt `dfs.replication` = 1, nên không có bản sao thật.

HDFS theo mô hình **ghi một lần, đọc nhiều lần**: file đã ghi xong thì không sửa giữa chừng, chỉ append hoặc ghi file mới. Đó là lý do Spark luôn ghi file Parquet mới cho mỗi batch.

**Vấn đề file nhỏ**: mỗi file và mỗi block là một đối tượng trong RAM của NameNode. Streaming 5 giây sinh rất nhiều file Parquet nhỏ, nên project có `make compact` để gộp lại; lần chạy e2e1 gộp 100 file thành 1.

### A10. HDFS có phải là một phần của Hadoop không?

Có. Apache Hadoop gồm bốn module chính: **Hadoop Common** (thư viện dùng chung), **HDFS** (lưu trữ phân tán), **YARN** (quản lý tài nguyên cụm) và **MapReduce** (mô hình xử lý batch).

Project này **chỉ dùng HDFS** (Hadoop 3.2.1, 1 NameNode + 1 DataNode). Spark chạy ở chế độ **standalone**, với cluster manager riêng của Spark, không chạy trên YARN; và không có job MapReduce nào.

### A11. Hệ thống này là ETL hay ELT?

Gần với **ETL** hơn. Spark biến đổi (làm sạch, chuẩn hóa, nối danh mục, khử trùng, tổng hợp) **trước khi** nạp vào HDFS và PostgreSQL. Dữ liệu thô chỉ còn trong Kafka trong 7 ngày, cộng `raw_value` trong vùng cách ly.

Muốn thành ELT thì phải thêm một landing zone cho bronze (JSON thô nguyên trạng) và chuyển phần làm sạch, khử trùng, tổng hợp sang Spark SQL hoặc dbt trên bảng Delta/Iceberg; xem slide 38. Phương án hay gặp là lai: KPI thời gian thực chạy kiểu ETL, raw vẫn được đổ xuống kho.

---

<a id="phu-luc-b"></a>

## Phụ lục B · Checklist trước buổi thuyết trình

- [ ] Lần đầu trên máy demo: `make build` (build image Spark 3.5.6, bộ sinh, dashboard; mất vài phút).
- [ ] `make up`: khởi động mọi dịch vụ và chờ sẵn sàng. Rồi `make control` để build và chạy Control Center.
- [ ] Mở dashboard: http://localhost:26501.
- [ ] Mở Control Center: http://127.0.0.1:26500.
- [ ] Trong Control Center, tạo một lần chạy mới có tiền tố `cc-`, rồi bấm **"▶ Chạy thử nhanh"** ở thanh trên cùng (bật streaming nếu chưa chạy, gửi 500 sự kiện ở 50/giây). Kiểm tra dữ liệu đã chảy: "Trong Kafka" tăng, dashboard hiện số khi chọn đúng lần chạy.
- [ ] Mở Spark UI: master http://localhost:26080, ứng dụng http://localhost:26040 (tab Structured Streaming). Tùy chọn: Kafka UI http://localhost:26088, HDFS NameNode http://localhost:26870 (để mở thư mục checkpoint ở slide 40).
- [ ] Kiểm lại phiên bản theo ghi chú của slide Production: trang release của Kafka và Spark (cuối 2026 ghi nhận Kafka 4.4 và Spark 4.3.0 là mới nhất). Nếu đã khác, sửa lời nói ở slide 3, 14, 26, 40.
- [ ] Nếu muốn nói về độ trễ bằng số của máy demo: chạy `make bench-stream` trước buổi, vì p50 7,6 s / p95 11,6 s là số đo trên máy phát triển.
- [ ] Không để nhiều job streaming chạy cùng lúc (mỗi job giữ 2 trong 6 lõi): `make stop-stream RUN_ID=<run>` cho các lần chạy cũ.
- [ ] Mở deck, thử phím: mũi tên trái/phải (hoặc PageUp/PageDown) chuyển slide, phím N bật/tắt notes; thử lật một flip card và bấm qua stepper ở slide 34.
- [ ] Control Center mount `docker.sock`: chỉ chạy trên máy demo, không mở cổng 26500 ra ngoài.
