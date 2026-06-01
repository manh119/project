import json
import random
import time
from datetime import datetime
from faker import Faker
from confluent_kafka import SerializingProducer

fake = Faker()

# Tối ưu CPU: Tạo sẵn một danh sách username cố định để đỡ phải gọi fake.simple_profile() 1 triệu lần
STATIC_USERNAMES = [fake.user_name() for _ in range(1000)]

# Chuẩn bị sẵn mảng tĩnh để hàm random.choice chạy ở tốc độ C native nhanh nhất
PRODUCTS = ['product1', 'product2', 'product3', 'product4', 'product5', 'product6']
NAMES = ['laptop', 'mobile', 'tablet', 'watch', 'headphone', 'speaker']
CATEGORIES = ['electronic', 'fashion', 'grocery', 'home', 'beauty', 'sports']
BRANDS = ['apple', 'samsung', 'oneplus', 'mi', 'boat', 'sony']
CURRENCIES = ['USD', 'GBP']
PAYMENTS = ['credit_card', 'debit_card', 'online_transfer']

def generate_sales_transactions():
    # Thay vì dùng user = fake.simple_profile() cực kỳ tốn CPU, ta bốc ngẫu nhiên từ pool có sẵn
    customer_id = random.choice(STATIC_USERNAMES)
    price = round(random.uniform(10, 1000), 2)
    quantity = random.randint(1, 10)

    return {
        "transactionId": fake.uuid4(),
        "productId": random.choice(PRODUCTS),
        "productName": random.choice(NAMES),
        'productCategory': random.choice(CATEGORIES),
        'productPrice': price,
        'productQuantity': quantity,
        'productBrand': random.choice(BRANDS),
        'currency': random.choice(CURRENCIES),
        'customerId': customer_id,
        'transactionDate': datetime.utcnow().strftime('%Y-%m-%dT%H:%M:%S.%f%z'),
        "paymentMethod": random.choice(PAYMENTS),
        'totalAmount': price * quantity  # Tính luôn totalAmount tại đây cho sạch code
    }

def delivery_report(err, msg):
    if err is not None:
        print(f'Message delivery failed: {err}')
    # Tắt print khi chạy thật để tránh nghẽn I/O màn hình Console
    # else:
    #     print(f"Message delivered to {msg.topic} [{msg.partition()}]")

def main():
    topic = 'financial_transactions'

    producer = SerializingProducer({
        'bootstrap.servers': 'localhost:9092',
        'batch.num.messages': 5000,            # Gom lô lớn để tối ưu network
        'queue.buffering.max.messages': 150000, # Tăng hàng đợi chứa được 1.5 lô lớn
        'linger.ms': 20,                       # Chờ tối đa 20ms để đóng gói gói tin
        'compression.type': 'lz4',             # Nén cực nhanh, giảm băng thông
        'acks': 1,                             # Chỉ cần Leader xác nhận
        'max.in.flight.requests.per.connection': 5
    })

    print("Bắt đầu sinh và gửi 1 triệu bản ghi...")
    start_time = time.time()

    total_records = 1000000

    for i in range(1, total_records + 1):
        try:
            transaction = generate_sales_transactions()

            producer.produce(
                topic,
                key=transaction['transactionId'],
                value=json.dumps(transaction),
                on_delivery=delivery_report
            )

            # Tối ưu hóa: Cứ 2000 bản ghi mới kích hoạt poll() giải phóng event queue một lần
            if i % 2000 == 0:
                producer.poll(0)

        except BufferError:
            print("Bộ đệm đầy! Đang đợi Broker tiêu thụ bớt...")
            producer.poll(1)  # Đợi 1 giây để hàng đợi trống bớt rồi tiếp tục
        except Exception as e:
            print(f"Lỗi: {e}")

    # CỰC KỲ QUAN TRỌNG: Đẩy toàn bộ dữ liệu còn sót lại trong bộ đệm đi nốt trước khi tắt app
    print("Đang flush nốt các bản ghi cuối cùng...")
    producer.flush()

    end_time = time.time()
    print(f"Hoàn thành! Tổng thời gian chạy: {end_time - start_time:.2f} giây.")

if __name__ == "__main__":
    main()